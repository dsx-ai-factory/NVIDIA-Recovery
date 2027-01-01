# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

import asyncio
import math
import time
from datetime import datetime, timedelta
from typing import Any

from watcher.lib.plugins.log_query.batcher import LogQueryBatcher
from watcher.lib.utils.constants import (
    LOG_QUERY_POLLER_CHUNK_SIZE_SECS,
    LOG_QUERY_POLLER_INITIAL_BACKOFF_SECS,
    LOG_QUERY_POLLER_ITERATION_BUDGET_SECS,
    LOG_QUERY_POLLER_MAX_BACKOFF_SECS,
)
from watcher.lib.utils.logging import logger
from watcher.lib.utils.metrics import (
    LOG_QUERY_POLLER_BACKLOG,
    LOG_QUERY_POLLER_CHUNK_DURATION,
    LOG_QUERY_POLLER_CHUNKS_PROCESSED,
    LOG_QUERY_POLLER_CURSOR_TIMESTAMP,
    LOG_QUERY_POLLER_ITERATION_BUDGET_EXCEEDED,
    LOG_QUERY_POLLER_ITERATIONS,
    LOG_QUERY_POLLER_QUERY_ITERATIONS,
    LOG_QUERY_POLLER_RETRY_COUNT,
)


class LogQueryPoller:
    """
    Dedicated async poller for the selected log-query backend with internal backoff and chunking.

    Features:
    - Independent asyncio task per workflow query so a slow or backed-off
      workflow never delays or pins faster siblings behind a shared barrier
    - Queries the selected backend in bounded time chunks to prevent large catch-up windows
    - Cooperative per-iteration wall-clock budget checked between chunks so
      in-flight chunk work is never cancelled and discarded mid-chunk
    - Internal exponential backoff on failures
    - Only advances cursor on successful chunk fetch + publish
    - Comprehensive metrics tracking
    """

    def __init__(
        self,
        log_query_batcher: LogQueryBatcher,
        workflow_callback: Any,
        query_configs: list[dict[str, Any]],
        poll_interval_secs: int = 15,
        chunk_size_secs: int = LOG_QUERY_POLLER_CHUNK_SIZE_SECS,
        iteration_budget_secs: int = LOG_QUERY_POLLER_ITERATION_BUDGET_SECS,
    ):
        """
        Initialize LogQueryPoller.

        Args:
            log_query_batcher (LogQueryBatcher): log-query batcher instance
            workflow_callback (Callable): Async function to call with query results
            query_configs (List[Dict[str, Any]]): List of query configurations from workflow
            poll_interval_secs (int): Target interval between poll iterations per workflow
            chunk_size_secs (int): Maximum time window per query chunk
            iteration_budget_secs (int): Cooperative per-query wall-clock budget
                checked after each chunk completes. When elapsed time meets or
                exceeds this budget, the current pass logs ``[LOG_QUERY_DEGRADED]``,
                increments ``LOG_QUERY_POLLER_ITERATION_BUDGET_EXCEEDED``, and yields
                to the next iteration without cancelling any in-flight chunk.
        """
        if not query_configs:
            raise ValueError("LogQueryPoller requires at least one query config")
        if (
            isinstance(chunk_size_secs, bool)
            or not isinstance(chunk_size_secs, (int, float))
            or not math.isfinite(chunk_size_secs)
            or chunk_size_secs <= 0
        ):
            raise ValueError("LogQueryPoller chunk_size_secs must be a finite positive number")
        try:
            chunk_delta = timedelta(seconds=chunk_size_secs)
        except OverflowError as err:
            raise ValueError("LogQueryPoller chunk_size_secs is out of range") from err
        if chunk_delta <= timedelta(0):
            raise ValueError("LogQueryPoller chunk_size_secs must be at least 1 microsecond")

        self.log_query_batcher = log_query_batcher
        self.workflow_callback = workflow_callback
        self.query_configs = query_configs
        self.poll_interval_secs = poll_interval_secs
        self.chunk_size_secs = chunk_size_secs
        self.iteration_budget_secs = iteration_budget_secs

        # Per-query state (each unique workflow is owned by a single poll task)
        self.query_backoff: dict[str, float] = {}
        self.query_last_failure: dict[str, float] = {}

        # Cache labeled metrics to avoid .labels() overhead on every call
        self._backlog_metrics = {}
        self._cursor_metrics = {}
        self._retry_metrics = {}
        self._chunk_duration_metrics = {}
        self._chunks_processed_metrics = {}
        self._budget_exceeded_metrics = {}
        self._query_iterations_metrics = {}

        # Validate unique, non-empty workflow names and initialize per-query state/metrics
        seen_names: set[str] = set()
        for config in query_configs:
            raw_name = config.get("name")
            if not isinstance(raw_name, str) or not raw_name or raw_name != raw_name.strip():
                raise ValueError(
                    f"LogQueryPoller query config must define a non-empty 'name' without surrounding whitespace: {config!r}"
                )
            query_id = raw_name
            if query_id in seen_names:
                raise ValueError(f"Duplicate LogQueryPoller query config name: {query_id!r}")
            seen_names.add(query_id)

            self.query_backoff[query_id] = 0.0
            self.query_last_failure[query_id] = float("-inf")

            # Pre-create labeled metric instances
            self._backlog_metrics[query_id] = LOG_QUERY_POLLER_BACKLOG.labels(query=query_id)
            self._cursor_metrics[query_id] = LOG_QUERY_POLLER_CURSOR_TIMESTAMP.labels(query=query_id)
            self._retry_metrics[query_id] = LOG_QUERY_POLLER_RETRY_COUNT.labels(query=query_id)
            self._chunk_duration_metrics[query_id] = LOG_QUERY_POLLER_CHUNK_DURATION.labels(query=query_id)
            self._chunks_processed_metrics[query_id] = LOG_QUERY_POLLER_CHUNKS_PROCESSED.labels(query=query_id)
            self._budget_exceeded_metrics[query_id] = LOG_QUERY_POLLER_ITERATION_BUDGET_EXCEEDED.labels(query=query_id)
            self._query_iterations_metrics[query_id] = LOG_QUERY_POLLER_QUERY_ITERATIONS.labels(query=query_id)

        self._query_pass_counts: dict[str, int] = {name: 0 for name in seen_names}
        self._completed_sweeps = 0
        self._running = False
        self._stopped = False
        self._backend_closed = False
        self._tasks: list[asyncio.Task] = []
        self._stop_task: asyncio.Task | None = None

    async def start(self) -> None:
        """
        Start one independent polling task per configured workflow.

        This is idempotent while running - calling start() multiple times has no
        effect if already running. Once ``stop()`` has been called, the owned
        log-query batcher is closed and subsequent ``start()`` calls raise
        ``RuntimeError``.
        """
        if self._stop_task is not None:
            await asyncio.shield(self._stop_task)
        if self._stopped:
            raise RuntimeError("LogQueryPoller cannot be restarted after stop()")
        if self._running:
            logger.warning("[LogQueryPoller] Already running")
            return

        self._running = True
        self._tasks = [
            asyncio.create_task(self._poll_query_loop(config), name=f"log-query-poller-{config['name']}")
            for config in self.query_configs
        ]
        logger.info("[LogQueryPoller] Started %d independent poll task(s)", len(self._tasks))

    async def stop(self) -> None:
        """
        Stop all per-workflow polling tasks and close the owned backend gracefully.

        Cancels every background polling task, awaits completion, and closes the
        log-query batcher. Concurrent callers await the same in-progress shutdown
        drain; subsequent calls after shutdown completes are no-ops.
        """
        if self._stop_task is not None:
            await asyncio.shield(self._stop_task)
            return
        if self._stopped and self._backend_closed:
            return

        self._running = False
        self._stopped = True
        tasks = self._tasks
        self._tasks = []
        for task in tasks:
            task.cancel()

        async def _drain() -> None:
            try:
                if tasks:
                    results = await asyncio.gather(*tasks, return_exceptions=True)
                    for result in results:
                        if isinstance(result, Exception):
                            logger.warning(
                                f"[LogQueryPoller] Poller task failed during shutdown: {result}",
                                exc_info=(type(result), result, result.__traceback__),
                                extra={"error": str(result)},
                            )
                await self.log_query_batcher.close()
                self._backend_closed = True
            finally:
                self._stop_task = None

        self._stop_task = asyncio.create_task(_drain(), name="log-query-poller-stop")
        await asyncio.shield(self._stop_task)
        logger.info("[LogQueryPoller] Stopped")

    def _record_query_pass(self, query_id: str) -> None:
        """Record one completed pass for ``query_id`` and advance full-sweep count as the minimum advances."""
        self._query_iterations_metrics[query_id].inc()
        self._query_pass_counts[query_id] += 1
        completed_sweeps = min(self._query_pass_counts.values())
        if completed_sweeps > self._completed_sweeps:
            LOG_QUERY_POLLER_ITERATIONS.inc(completed_sweeps - self._completed_sweeps)
            self._completed_sweeps = completed_sweeps

    async def _poll_query_loop(self, config: dict[str, Any]) -> None:
        """
        Independent polling loop for a single workflow configuration.

        Runs on its own ``poll_interval_secs`` cadence without synchronizing with
        sibling workflows, so a slow or failing workflow cannot stall faster ones.

        Correctness invariants preserved by this design:
        - Cursor advancement is strictly monotonic per query — each workflow has
          a unique name and a single owning task, so chunks within a query remain
          strictly sequential.
        - Each query writes a disjoint kvstore namespace (see workflow.py),
          so concurrent queries do not race on shared state.
        - ``EventBusPublisher.publish_message`` is synchronous, so publish calls
          execute without interleaving channel state on the single event loop.

        Metrics updated:
        - LOG_QUERY_POLLER_QUERY_ITERATIONS: Incremented after each query pass
        - LOG_QUERY_POLLER_ITERATIONS: Incremented by advances in the minimum pass count
          across all configured workflows (preserves legacy sweep semantics without blocking)
        """
        query_id = config["name"]
        while self._running:
            try:
                iteration_start = time.monotonic()
                await self._process_query_config(config)
                iteration_duration = time.monotonic() - iteration_start

                self._record_query_pass(query_id)

                sleep_time = max(0.0, self.poll_interval_secs - iteration_duration)
                if sleep_time > 0:
                    await asyncio.sleep(sleep_time)
                else:
                    logger.debug(
                        "[LogQueryPoller] Query %s iteration took %.2fs, poll interval set to %ds",
                        query_id,
                        iteration_duration,
                        self.poll_interval_secs,
                    )
                    # Yield once so sibling tasks and shutdown cancellations are always scheduled
                    # even if the pass returned synchronously (e.g. during backoff with interval=0).
                    await asyncio.sleep(0)
            except asyncio.CancelledError:
                logger.info("[LogQueryPoller] Poll loop cancelled for query %s", query_id)
                break
            except Exception as e:
                logger.exception(
                    "[LogQueryPoller] Unexpected error in poll loop for query %s",
                    query_id,
                    extra={"query_id": query_id, "error": str(e)},
                )
                backoff_secs = self._record_query_failure(query_id)
                self._record_query_pass(query_id)
                await asyncio.sleep(backoff_secs)

    def _current_poll_end_time(self) -> datetime:
        """Return the current upper bound for polling, shifted by ``query_delay`` if configured."""
        current_time = self.log_query_batcher._query_now()
        query_delay = self.log_query_batcher.query_delay
        if query_delay:
            current_time = current_time - timedelta(seconds=query_delay)
        return current_time

    def _commit_chunk_cursor(self, query_id: str, cursor_query: str, chunk_end: datetime) -> None:
        """Advance the persisted cursor, clear backoff, and refresh cursor/backlog gauges."""
        self.log_query_batcher._store_query_last_execution_time(
            query=cursor_query,
            query_id=query_id,
            end_time=chunk_end,
        )
        self.query_backoff[query_id] = 0.0
        self._cursor_metrics[query_id].set(chunk_end.timestamp())
        self._backlog_metrics[query_id].set(max(0.0, (self._current_poll_end_time() - chunk_end).total_seconds()))

    def _record_query_failure(self, query_id: str) -> float:
        """Advance exponential backoff, increment retry count, and return the new backoff delay."""
        current_backoff = self.query_backoff.get(query_id, 0.0)
        if current_backoff == 0.0:
            new_backoff = float(LOG_QUERY_POLLER_INITIAL_BACKOFF_SECS)
        else:
            new_backoff = float(min(current_backoff * 2, LOG_QUERY_POLLER_MAX_BACKOFF_SECS))

        self.query_backoff[query_id] = new_backoff
        self.query_last_failure[query_id] = time.monotonic()
        self._retry_metrics[query_id].inc()
        logger.warning("[LogQueryPoller] Query %s entering backoff for %.1fs", query_id, new_backoff)
        return new_backoff

    def _report_budget_exceeded(self, query_id: str, elapsed: float, chunks_done: int, chunk_start: datetime) -> None:
        """Log cooperative budget exhaustion and increment the budget-exceeded counter."""
        remaining_backlog = max(0.0, (self._current_poll_end_time() - chunk_start).total_seconds())
        logger.warning(
            "[LogQueryPoller] [LOG_QUERY_DEGRADED] Query %s exceeded iteration budget "
            "(%.2fs >= %ds; chunks=%d, remaining_backlog=%.1fs)",
            query_id,
            elapsed,
            self.iteration_budget_secs,
            chunks_done,
            remaining_backlog,
        )
        self._budget_exceeded_metrics[query_id].inc()

    async def _process_query_config(self, config: dict[str, Any]) -> None:
        """
        Process a single query configuration with backoff enforcement.

        Each unique workflow is owned by a single ``_poll_query_loop`` task, so
        chunks for a given ``query_id`` are already serialized without a lock.

        Args:
            config: Query configuration dictionary from workflow
        """
        query_id = config["name"]

        # Check if we need to backoff
        backoff_delay = self.query_backoff.get(query_id, 0.0)
        if backoff_delay > 0:
            last_failure = self.query_last_failure.get(query_id, float("-inf"))
            time_since_failure = time.monotonic() - last_failure
            if time_since_failure < backoff_delay:
                logger.debug(
                    "[LogQueryPoller] Query %s in backoff, waiting %.1fs more",
                    query_id,
                    backoff_delay - time_since_failure,
                )
                return

        await self._process_query_chunks(config, query_id)

    async def _process_query_chunks(self, config: dict[str, Any], query_id: str) -> None:
        """
        Process a single provider-native query in bounded time chunks with automatic backoff.

        This method handles the core polling logic for a query by:
        1. Computing the time range to query (from cursor to now, with optional query_delay)
        2. Splitting large time ranges into bounded chunks (default 60s per chunk)
        3. Processing each chunk sequentially via the workflow callback
        4. Advancing the cursor and updating backlog/cursor metrics after each committed chunk
        5. Checking ``iteration_budget_secs`` cooperatively between chunks (never cancelling
           an in-flight chunk mid-flight) so completed work is preserved and degraded performance
           still fires ``LOG_QUERY_POLLER_ITERATION_BUDGET_EXCEEDED``
        6. Applying exponential backoff on failures

        Time Range Computation:
        - Start time: Retrieved from cursor (the shared exclusive end bound,
                      or legacy Loki's historical end + 1μs)
                      OR max_lookback seconds ago if no cursor exists
        - End time: Current time minus query_delay (if configured)
        - Query delay ensures data is fully ingested before querying

        Chunking Strategy:
        - Large time ranges are split into chunks of chunk_size_secs (default 60s)
        - Each chunk is processed independently via _process_single_chunk()
        - Cursor advances after each successful chunk, preventing data loss on partial failures
        - If a chunk fails, processing stops and the cursor remains at the last success point

        Backoff Behavior (Per Query):
        - Backoff is enforced per query, not globally - one failing query doesn't block others
        - On success: Backoff timer for this query is reset to 0, allowing immediate next execution
        - On failure: Exponential backoff applied to this query only (2s, 4s, 8s ... max 300s)
        - Backoff delay is checked in _process_query_config() before processing this query

        Metrics Updated:
        - LOG_QUERY_POLLER_BACKLOG: Time delta between cursor and current time
        - LOG_QUERY_POLLER_CURSOR_TIMESTAMP: Current cursor position timestamp
        - LOG_QUERY_POLLER_RETRY_COUNT: Incremented on chunk failures
        - LOG_QUERY_POLLER_ITERATION_BUDGET_EXCEEDED: Incremented when a pass exceeds iteration_budget_secs

        Args:
            config: Query configuration dictionary containing query definition and metadata
            query_id: Unique identifier for this query (from config['name'])

        """
        end_time = self._current_poll_end_time()

        # Get cursor
        cursor_query = self.log_query_batcher.cursor_query_identity(config, query_id)
        last_execution_time = self.log_query_batcher._get_query_last_execution_time(
            query=cursor_query, query_id=query_id
        )

        if last_execution_time is not None:
            start_time = self.log_query_batcher._start_after_cursor(last_execution_time)
        else:
            start_time = end_time - timedelta(seconds=self.log_query_batcher.max_lookback)

        # Calculate backlog and update metric
        backlog_seconds = max(0.0, (end_time - start_time).total_seconds())
        self._backlog_metrics[query_id].set(backlog_seconds)

        # Update cursor timestamp metric
        self._cursor_metrics[query_id].set(start_time.timestamp())

        logger.debug(
            "[LogQueryPoller] Query %s: backlog=%.1fs, start=%s, end=%s",
            query_id,
            backlog_seconds,
            start_time,
            end_time,
        )

        # Process in chunks; check iteration_budget_secs cooperatively after each chunk
        # so an in-flight chunk is never cancelled mid-flight and partial work is never discarded.
        # Schedule a one-shot timer at iteration_budget_secs so health monitors observe an overrun
        # immediately while a slow chunk is still running, without cancelling the chunk.
        iteration_start = time.monotonic()
        chunks_done = 0
        attempted = False
        budget_reported = False
        chunk_start = start_time

        def _report_budget_once() -> None:
            nonlocal budget_reported
            if budget_reported:
                return
            budget_reported = True
            self._report_budget_exceeded(query_id, time.monotonic() - iteration_start, chunks_done, chunk_start)

        budget_timer: asyncio.TimerHandle | None = None
        if chunk_start < end_time:
            budget_timer = asyncio.get_running_loop().call_later(
                max(0.0, self.iteration_budget_secs), _report_budget_once
            )

        try:
            while chunk_start < end_time:
                attempted = True
                chunk_end = min(chunk_start + timedelta(seconds=self.chunk_size_secs), end_time)

                try:
                    await self._process_single_chunk(config, query_id, chunk_start, chunk_end)
                except Exception as e:
                    logger.exception(
                        "[LogQueryPoller] Query %s chunk failed (start=%s, end=%s)",
                        query_id,
                        chunk_start,
                        chunk_end,
                        extra={"query_id": query_id, "error": str(e)},
                    )
                    self._record_query_failure(query_id)

                    # Stop processing chunks for this query this iteration
                    break
                else:
                    # Commit cursor ONLY after the chunk's workflow callback (incl. publish)
                    # returned without raising. _commit_chunk_cursor is sync, so no await sits
                    # between the awaited call above and this commit — a shutdown CancelledError
                    # injected into _process_single_chunk raises CancelledError (BaseException),
                    # bypasses `except Exception:`, and never reaches this line. Likewise any
                    # post-fetch publish failure raised through _process_single_chunk skips the
                    # commit, so the next iteration resumes from the last published chunk_end.
                    # Cursor key mirrors the read at the top of this method (query=cursor_query,
                    # query_id=query_id) so reads and writes hit the same kvstore slot;
                    # LogQueryBatcher.batch_query skips its own write for explicit windows.
                    self._commit_chunk_cursor(query_id, cursor_query, chunk_end)
                    chunks_done += 1
                    chunk_start = chunk_end

                    if budget_reported or time.monotonic() - iteration_start >= self.iteration_budget_secs:
                        break
        finally:
            if budget_timer is not None:
                budget_timer.cancel()

        if attempted and not budget_reported and time.monotonic() - iteration_start >= self.iteration_budget_secs:
            _report_budget_once()

    async def _process_single_chunk(
        self, config: dict[str, Any], query_id: str, start_time: datetime, end_time: datetime
    ) -> None:
        """
        Process a single time chunk for a query.

        Executes the workflow callback for a bounded time range and tracks metrics.
        The callback is expected to:
        1. Query the selected backend for the specified time range via log_query_batcher.batch_query()
        2. Process the results through the workflow engine (including publish)

        Cursor advancement is intentionally NOT handled here or in batch_query for
        bounded-window calls — _process_query_chunks commits the cursor on the success
        path *after* this method returns, so a cancellation/timeout/publish failure
        thrown out of the callback cannot leave the cursor ahead of published data.

        Timing and Metrics:
        - Measures chunk processing duration (query + workflow execution)
        - Records chunk latency histogram for performance monitoring
        - Increments chunks processed counter on success

        Args:
            config: Query configuration dictionary
            query_id: Unique identifier for this query
            start_time: Start of the time window to query
            end_time: End of the time window to query

        Metrics updated:
        - LOG_QUERY_POLLER_CHUNK_DURATION: Processing duration for this chunk
        - LOG_QUERY_POLLER_CHUNKS_PROCESSED: Incremented on successful completion
        """
        chunk_start_time = time.time()

        # This calls the workflow callback with the query results
        # The callback should handle calling log_query_batcher.batch_query internally
        await self.workflow_callback(config, start_time, end_time)

        chunk_duration = time.time() - chunk_start_time

        self._chunk_duration_metrics[query_id].observe(chunk_duration)
        self._chunks_processed_metrics[query_id].inc()

        logger.debug(
            "[LogQueryPoller] Processed chunk for query %s in %.2fs (start=%s, end=%s)",
            query_id,
            chunk_duration,
            start_time,
            end_time,
        )
