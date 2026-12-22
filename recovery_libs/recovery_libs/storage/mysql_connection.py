# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0


import hashlib
import logging
import os
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from io import StringIO
from time import monotonic
from typing import Any

from alembic import command
from alembic.config import Config
from sqlalchemy import Connection, create_engine, inspect, text
from sqlalchemy.orm import sessionmaker

from recovery_libs.storage.base import RecoveryStorageException

logger = logging.getLogger(__name__)

# Older replicas use only the server lock. Keep this lock for upgrades while those replicas can still start.
LEGACY_SCHEMA_UPGRADE_LOCK_NAME = "heimdall_mysql_schema_upgrade_lock"
# Allow time for Job Manager to start before the first liveness probe.
SCHEMA_UPGRADE_LOCK_TIMEOUT_SECS = 60
VERSION_TABLE = "alembic_version"
MANAGED_TABLES = frozenset(
    {
        "advice",
        "dag_dependency",
        "global_events",
        "job_events",
        "job_execution_errors",
        "job_execution_records",
        "key_value_cache",
        "node_events",
        "recovery_milestones",
        "recovery_sequences",
    }
)
FRESH_DATABASE_REQUIRED = (
    "The database contains an unsupported or unversioned shared-storage schema. "
    "Provision a fresh empty database/schema; automatic migration, restamping, and data conversion are not supported."
)


class MySQLConnection:
    """
    A class to manage connections to the MySQL database, to be shared by multiple MySQL storage classes.

    Args:
        host (str): MySQL server hostname.
        port (int): MySQL server port.
        username (str): MySQL username.
        password (str): MySQL password.
        database_name (str): MySQL database name.
        echo (bool): Enable SQLAlchemy echo mode for debugging, default is False.
        alembic_directory (Optional[str]): Path to the Alembic directory where the alembic.ini config file and revision
            files exist. If not provided, the default Alembic directory in the same folder as this file will be used.
        ssl_enabled (bool): Whether to verify the server certificate over TLS using ssl_ca. Default is False.
        ssl_ca (Optional[str]): Path to a PEM CA bundle to verify the server certificate. Only used when
            ssl_enabled is True.
        write_pool_enabled (bool): Whether write_session/write_engine use a separate connection
            pool with READ COMMITTED set once per physical connection. Default is True. When
            False, write_session/write_engine alias session/engine instead, and callers needing
            READ COMMITTED must apply it themselves per-transaction (more per-call overhead, but
            still deadlock-safe) -- an escape hatch for environments where a second pool's extra
            connections aren't affordable against MySQL's max_connections.
        write_pool_size (int): pool_size for the write-specific engine, when write_pool_enabled
            is True. Default is SQLAlchemy's default of 5.
        write_max_overflow (int): max_overflow for the write-specific engine, when
            write_pool_enabled is True. Default is SQLAlchemy's default of 10.
    """

    def __init__(
        self,
        host: str,
        port: int,
        username: str,
        password: str,
        database_name: str,
        echo: bool = False,
        alembic_directory: str | None = None,
        ssl_enabled: bool = False,
        ssl_ca: str | None = None,
        write_pool_enabled: bool = True,
        write_pool_size: int = 5,
        write_max_overflow: int = 10,
    ):
        super().__init__()
        self.url = f"mysql+pymysql://{username}:{password}@{host}:{port}/{database_name}"
        self.write_pool_enabled = write_pool_enabled
        base_init_command = (
            "SET SESSION time_zone='+00:00', sql_mode=CONCAT_WS(',', @@SESSION.sql_mode, 'STRICT_TRANS_TABLES')"
        )
        connect_args: dict[str, Any] = {
            # We use UTC for all MySQL timestamps, so we need to set the session time zone to UTC
            # in case it is not already set to UTC, which may be true for some ACM MySQL deployments.
            # Retain server-selected modes while requiring invalid or out-of-range values to fail
            # instead of being coerced into durable data.
            "init_command": base_init_command
        }
        if ssl_enabled:
            if not ssl_ca:
                raise ValueError("ssl_ca must be set when ssl_enabled is True.")
            if not os.path.isfile(ssl_ca):
                raise ValueError(f"ssl_enabled is True but ssl_ca CA bundle does not exist at path: {ssl_ca}")
            # VERIFY_CA, not VERIFY_IDENTITY: check the cert chains to ssl_ca, not its hostname/SAN.
            connect_args["ssl"] = {"ca": ssl_ca, "check_hostname": False}
        self.engine = create_engine(
            url=self.url,
            echo=echo,
            connect_args=connect_args,
        )
        self.session = sessionmaker(bind=self.engine)
        if write_pool_enabled:
            # A separate engine, not just a different isolation_level on the shared one: that
            # would apply READ COMMITTED to every query on every connection in the pool, not
            # just the write path that needs it.
            write_connect_args = {
                "init_command": base_init_command + ", transaction_isolation='READ-COMMITTED'",
            }
            if ssl_enabled:
                write_connect_args["ssl"] = connect_args["ssl"]
            self.write_engine = create_engine(
                url=self.url,
                echo=echo,
                connect_args=write_connect_args,
                pool_size=write_pool_size,
                max_overflow=write_max_overflow,
            )
            self.write_session = sessionmaker(bind=self.write_engine)
        else:
            self.write_engine = self.engine
            self.write_session = self.session
        if alembic_directory:
            self.alembic_directory = alembic_directory
        else:
            self.alembic_directory = os.path.join(os.path.dirname(__file__), "alembic")

    def bootstrap(self, schema_upgrade: bool = True) -> bool:
        """Check the schema revision. Apply migrations only if the caller permits upgrades.

        Args:
            schema_upgrade (bool): If True, Alembic upgrades the schema when necessary.
                If False, this method only checks the revision. The default is True.

        Raises:
            TimeoutError: The replica did not acquire a lock within the time limit.
            RecoveryStorageException: A lock operation, schema check, or upgrade failed.
        """
        logger.info("Checking if database schema is up-to-date using Alembic.")
        logger.info(f"Alembic directory is set to be: {self.alembic_directory}.")

        # Alembic prints the revisions to stdout. Use a buffer to read the output.
        output_buffer = StringIO()
        alembic_cfg = Config(file_=os.path.join(self.alembic_directory, "alembic.ini"), stdout=output_buffer)

        alembic_cfg.set_main_option("sqlalchemy.url", self.url)
        alembic_cfg.set_main_option("script_location", self.alembic_directory)

        alembic_cfg.attributes["configure_logger"] = False

        with (
            self.engine.connect() as conn,
            self._locked_revisions(conn, alembic_cfg, output_buffer, schema_upgrade) as (
                current_revision,
                head_revision,
            ),
        ):
            # Alembic adds "(head)" to the latest revision. Check whether the output contains the current revision.
            if current_revision and current_revision in head_revision:
                logger.info(
                    f"Database schema is already up-to-date at revision {current_revision}, no upgrade is needed."
                )
            elif not schema_upgrade:
                logger.error(
                    "Schema upgrade is disabled but current revision %s differs from head %s, aborting.",
                    current_revision,
                    head_revision,
                )
                return False
            else:
                command.history(config=alembic_cfg)
                logger.debug("Database schema history: %s", output_buffer.getvalue().splitlines())
                logger.info("Upgrading the database schema to the latest revision.")
                command.upgrade(alembic_cfg, "head")
                conn.commit()
                logger.info("Database schema upgrade is completed.")

        return self.ready()

    def _database_revisions(
        self, conn: Connection, alembic_cfg: Config, output_buffer: StringIO, *, validate_unversioned: bool = True
    ) -> tuple[str, str]:
        """Check the Alembic revisions without changing the database."""
        table_names = set(inspect(conn).get_table_names())
        managed_tables = sorted(MANAGED_TABLES.intersection(table_names))
        has_version_table = VERSION_TABLE in table_names

        if validate_unversioned and not has_version_table and managed_tables:
            raise RecoveryStorageException(
                f"{FRESH_DATABASE_REQUIRED} Found managed tables without {VERSION_TABLE}: {', '.join(managed_tables)}."
            )

        try:
            current_revision = ""
            if has_version_table:
                command.current(alembic_cfg)
                current_revision = output_buffer.getvalue().rstrip("\n")
                output_buffer.truncate(0)
                output_buffer.seek(0)

            command.heads(alembic_cfg)
            head_revision = output_buffer.getvalue().rstrip("\n")
            output_buffer.truncate(0)
            output_buffer.seek(0)
        except Exception as exc:
            raise RecoveryStorageException(f"{FRESH_DATABASE_REQUIRED} Alembic reported: {exc}") from exc

        if validate_unversioned and has_version_table and not current_revision and managed_tables:
            raise RecoveryStorageException(f"{FRESH_DATABASE_REQUIRED} The {VERSION_TABLE} table has no revision.")

        logger.info(f"Current database schema revision is: {current_revision or '<none>'}")
        logger.info(f"Latest database schema revision is: {head_revision}")
        return current_revision, head_revision

    @staticmethod
    def _database_lock_name(conn: Connection) -> str:
        """Return the lock name for the database that this session uses."""
        # MySQL uses one set of lock names per server. Each name can contain up to 64 characters.
        # If the server ignores case, use the same lock for all forms of the database name.
        database = conn.execute(text("SELECT IF(@@lower_case_table_names, LOWER(DATABASE()), DATABASE())")).scalar_one()
        if not database:
            raise RecoveryStorageException("No MySQL database selected for schema upgrade.")
        return "heimdall:schema:" + hashlib.sha256(database.encode()).hexdigest()[:48]

    @contextmanager
    def _bootstrap_locks(self) -> Iterator[ExitStack]:
        """Report lock and migration errors to Job Manager. Preserve the original timeout."""
        try:
            with ExitStack() as locks:
                yield locks
        except (TimeoutError, RecoveryStorageException):
            raise
        except Exception as exc:
            logger.exception("MySQL schema bootstrap failed")
            raise RecoveryStorageException(f"MySQL schema bootstrap failed: {exc}") from exc

    @contextmanager
    def _locked_revisions(
        self, conn: Connection, config: Config, output: StringIO, schema_upgrade: bool
    ) -> Iterator[tuple[str, str]]:
        """Hold the database lock during the revision check and until the replica commits any upgrade."""
        config.attributes["connection"] = conn
        with self._bootstrap_locks() as locks:
            name = self._database_lock_name(conn)
            start = monotonic()
            locks.enter_context(self._schema_upgrade_lock(conn, name, SCHEMA_UPGRADE_LOCK_TIMEOUT_SECS))
            try:
                # A commit keeps the named lock. The next read uses a new snapshot under REPEATABLE READ.
                conn.commit()
                # An older replica can create tables before it records the first revision.
                # For upgrades, acquire the server lock before rejecting a schema with no revision.
                current, head = self._database_revisions(conn, config, output, validate_unversioned=not schema_upgrade)
                if schema_upgrade and not (current and current in head):
                    # Release the metadata locks first. An older replica may need them to change the schema.
                    conn.commit()
                    # Before MySQL 5.7.5, a second GET_LOCK call on the same session releases the first lock.
                    legacy_conn = conn
                    if (conn.dialect.server_version_info or ()) < (5, 7, 5):
                        legacy_conn = locks.enter_context(self.engine.connect())
                    remaining = max(0, int(SCHEMA_UPGRADE_LOCK_TIMEOUT_SECS - (monotonic() - start)))
                    locks.enter_context(
                        self._schema_upgrade_lock(legacy_conn, LEGACY_SCHEMA_UPGRADE_LOCK_NAME, remaining)
                    )
                    # Check the revision again. An older replica can complete the upgrade during the wait.
                    conn.commit()
                    current, head = self._database_revisions(conn, config, output)
                yield current, head
            except Exception:
                # Complete the rollback before another replica can acquire either lock.
                conn.rollback()
                raise

    @contextmanager
    def _schema_upgrade_lock(self, connection: Connection, name: str, timeout: int) -> Iterator[None]:
        """Use the same MySQL session to acquire and release the named lock."""
        logger.info("Waiting up to %s seconds for the schema upgrade lock %s.", timeout, name)
        result = connection.scalar(text("SELECT GET_LOCK(:name, :timeout)"), {"name": name, "timeout": timeout})
        if result == 0:
            # Job Manager checks the schema again after a storage error. Use TimeoutError to prevent a second wait.
            raise TimeoutError(
                f"Timed out waiting for the schema upgrade lock {name} (shared budget of "
                f"{SCHEMA_UPGRADE_LOCK_TIMEOUT_SECS} seconds)."
            )
        if result != 1:
            raise RecoveryStorageException(f"Failed to acquire the schema upgrade lock {name}.")

        completed = False
        try:
            logger.info("Acquired the schema upgrade lock %s.", name)
            yield
            completed = True
        finally:
            try:
                # If the session holds both locks, a failure to release the server lock can invalidate the session.
                if not connection.invalidated:
                    connection.scalar(text("SELECT RELEASE_LOCK(:name)"), {"name": name})
            except Exception:
                # Discard the session. It can still hold the lock when the pool reuses it.
                connection.invalidate()
                if completed:
                    raise
                # Keep the original error. If a timeout occurred, Job Manager must not wait again.
                logger.exception("Failed to release lock %s while handling a bootstrap error", name)

    def ready(self) -> bool:
        """
        Check if the MySQL connection is ready by pinging the database.
        """
        try:
            with self.engine.connect() as conn:
                conn.execute(text("SELECT 1"))
                logger.debug("MySQL connection health check passed.")
            return True
        except Exception as e:
            logger.exception("MySQL connection health check failed", extra={"error": str(e)})
            return False
