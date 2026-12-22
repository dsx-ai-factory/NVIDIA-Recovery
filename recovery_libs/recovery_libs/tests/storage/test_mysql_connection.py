# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0


from unittest.mock import MagicMock, patch

import pytest
from recovery_libs.storage.base import RecoveryStorageException
from recovery_libs.storage.mysql_connection import LEGACY_SCHEMA_UPGRADE_LOCK_NAME, MySQLConnection


@pytest.fixture
def connection():
    engine_patcher = patch("recovery_libs.storage.mysql_connection.create_engine")
    sessionmaker_patcher = patch("recovery_libs.storage.mysql_connection.sessionmaker")
    try:
        engine_patcher.start()
        sessionmaker_patcher.start()
        yield MySQLConnection(host="localhost", port=3306, username="test", password="test", database_name="test_db")
    finally:
        engine_patcher.stop()
        sessionmaker_patcher.stop()


@pytest.fixture(autouse=True)
def inspector(mocker):
    inspector_mock = MagicMock()
    inspector_mock.get_table_names.return_value = ["alembic_version"]
    mocker.patch("recovery_libs.storage.mysql_connection.inspect", return_value=inspector_mock)
    return inspector_mock


def test_init_creates_independent_write_pool_with_configured_size():
    """Constructs a lazy connection pool; doesn't require a network connection."""
    connection = MySQLConnection(
        host="localhost",
        port=3306,
        username="test",
        password="test",
        database_name="test_db",
        write_pool_size=7,
        write_max_overflow=3,
    )

    assert connection.engine is not connection.write_engine
    assert connection.session is not connection.write_session
    assert connection.write_engine.pool.size() == 7


def test_init_with_write_pool_disabled_reuses_default_engine():
    """Avoid extra connections from being opened when write pool is disabled."""
    connection = MySQLConnection(
        host="localhost",
        port=3306,
        username="test",
        password="test",
        database_name="test_db",
        write_pool_enabled=False,
    )

    assert connection.write_engine is connection.engine
    assert connection.write_session is connection.session
    assert connection.write_pool_enabled is False


@patch("recovery_libs.storage.mysql_connection.create_engine")
@patch("recovery_libs.storage.mysql_connection.sessionmaker")
def test_init_without_ssl_omits_ssl_connect_arg(mock_sessionmaker, mock_engine):
    """Test that connect_args has no 'ssl' key when ssl_enabled is False (the default)."""
    MySQLConnection(host="localhost", port=3306, username="test", password="test", database_name="test_db")

    connect_args = mock_engine.call_args.kwargs["connect_args"]
    assert "ssl" not in connect_args


@patch("recovery_libs.storage.mysql_connection.create_engine")
@patch("recovery_libs.storage.mysql_connection.sessionmaker")
def test_init_requires_strict_session_mode(mock_sessionmaker, mock_engine):
    MySQLConnection(host="localhost", port=3306, username="test", password="test", database_name="test_db")

    init_command = mock_engine.call_args.kwargs["connect_args"]["init_command"]
    assert "time_zone='+00:00'" in init_command
    assert "@@SESSION.sql_mode" in init_command
    assert "STRICT_TRANS_TABLES" in init_command


@patch("recovery_libs.storage.mysql_connection.os.path.isfile", return_value=True)
@patch("recovery_libs.storage.mysql_connection.create_engine")
@patch("recovery_libs.storage.mysql_connection.sessionmaker")
def test_init_with_ssl_enabled_sets_ssl_connect_arg(mock_sessionmaker, mock_engine, mock_isfile):
    """Test that connect_args carries the CA path when ssl_enabled is True and the file exists."""
    MySQLConnection(
        host="localhost",
        port=3306,
        username="test",
        password="test",
        database_name="test_db",
        ssl_enabled=True,
        ssl_ca="/etc/mysql-ca/ca.pem",
    )

    connect_args = mock_engine.call_args.kwargs["connect_args"]
    assert connect_args["ssl"] == {"ca": "/etc/mysql-ca/ca.pem", "check_hostname": False}
    mock_isfile.assert_called_once_with("/etc/mysql-ca/ca.pem")


def test_init_with_ssl_enabled_missing_ca_path_raises():
    """Test that ssl_enabled without ssl_ca fails fast instead of connecting without verification."""
    with pytest.raises(ValueError, match="ssl_ca must be set"):
        MySQLConnection(
            host="localhost", port=3306, username="test", password="test", database_name="test_db", ssl_enabled=True
        )


@patch("recovery_libs.storage.mysql_connection.os.path.isfile", return_value=False)
def test_init_with_ssl_enabled_missing_ca_file_raises(mock_isfile):
    """Test that ssl_enabled with a non-existent CA file fails fast at startup."""
    with pytest.raises(ValueError, match="does not exist"):
        MySQLConnection(
            host="localhost",
            port=3306,
            username="test",
            password="test",
            database_name="test_db",
            ssl_enabled=True,
            ssl_ca="/etc/mysql-ca/ca.pem",
        )


def test_ready_success(connection):
    """Test ready() returns True when database connection succeeds"""
    mock_conn = MagicMock()
    connection.engine.connect.return_value.__enter__.return_value = mock_conn

    result = connection.ready()
    assert result is True
    mock_conn.execute.assert_called_once()


def test_ready_failure(connection):
    """Test ready() returns False when database connection fails"""
    connection.engine.connect.side_effect = Exception("Connection failed")

    result = connection.ready()
    assert result is False


@pytest.fixture
def db_session(connection):
    """Use a mock session for startup. Simulate the readiness check separately."""
    session = connection.engine.connect.return_value.__enter__.return_value
    session.execute.return_value.scalar_one.return_value = "test_db"
    session.dialect.server_version_info = (8, 0, 46)
    session.invalidated = False
    session.scalar.return_value = 1
    connection.ready = MagicMock(return_value=True)
    return session


@pytest.fixture
def alembic():
    """Use the Alembic configuration. Simulate only the migration commands."""
    with patch("recovery_libs.storage.mysql_connection.command") as commands:
        commands.heads.side_effect = lambda cfg: cfg.print_stdout("latest (head)")
        yield commands


@pytest.mark.parametrize(
    ("current", "schema_upgrade", "ready", "upgrade"),
    [
        (None, True, True, True),
        (None, False, False, False),
        ("older", True, True, True),
        ("older", False, False, False),
        ("latest (head)", True, True, False),
        ("latest (head)", False, True, False),
    ],
)
def test_bootstrap_revision(connection, db_session, inspector, alembic, current, schema_upgrade, ready, upgrade):
    """The replica must hold the database lock for each check. Only an upgrade can change the schema."""
    if current is None:
        inspector.get_table_names.return_value = []
    else:
        alembic.current.side_effect = lambda cfg: cfg.print_stdout(current)
    calls = MagicMock()
    calls.attach_mock(db_session, "db")
    calls.attach_mock(inspector, "inspector")
    calls.attach_mock(alembic, "alembic")

    assert connection.bootstrap(schema_upgrade=schema_upgrade) is ready

    acquire, *compatibility, release = db_session.scalar.call_args_list
    assert "GET_LOCK(" in str(acquire.args[0])
    assert "RELEASE_LOCK(" in str(release.args[0])
    assert acquire.args[1]["name"] == release.args[1]["name"]
    assert len(acquire.args[1]["name"]) <= 64
    assert acquire.args[1]["name"] != LEGACY_SCHEMA_UPGRADE_LOCK_NAME
    operations = [call[0] for call in calls.mock_calls]
    start, *inner, end = [i for i, name in enumerate(operations) if name == "db.scalar"]
    assert start < operations.index("inspector.get_table_names") < end
    cfg = alembic.heads.call_args.args[0]
    assert cfg.attributes["connection"] is db_session
    if current is None:
        alembic.current.assert_not_called()
    else:
        alembic.current.assert_called_with(cfg)
        assert start < operations.index("alembic.current") < end
    if upgrade:
        assert [call.args[1]["name"] for call in compatibility] == [LEGACY_SCHEMA_UPGRADE_LOCK_NAME] * 2
        start, end = inner
        assert start < operations.index("inspector.get_table_names", start) < operations.index("alembic.upgrade")
        alembic.upgrade.assert_called_once_with(cfg, "head")
        assert "db.commit" in operations[operations.index("alembic.upgrade") + 1 : end]
    else:
        assert not compatibility
        alembic.upgrade.assert_not_called()


@pytest.mark.parametrize(("result", "error"), [(0, TimeoutError), (None, RecoveryStorageException)])
def test_lock_acquisition_failure(connection, db_session, inspector, alembic, result, error):
    """If the lock request fails, the replica must stop before the schema check. It must not release the lock."""
    db_session.scalar.return_value = result
    with pytest.raises(error, match="lock"):
        connection.bootstrap()
    db_session.scalar.assert_called_once()
    assert db_session.scalar.call_args.args[1]["timeout"] == 60
    inspector.get_table_names.assert_not_called()
    assert not alembic.mock_calls
    connection.ready.assert_not_called()


@pytest.mark.parametrize("version_state", ["missing", "empty", "unknown"])
def test_rejects_unsupported_schema(connection, db_session, inspector, alembic, version_state):
    """If the replica rejects the schema, it must preserve the data and release the lock."""
    tables = ["job_execution_records"]
    if version_state != "missing":
        tables.append("alembic_version")
    inspector.get_table_names.return_value = tables
    if version_state == "unknown":
        alembic.current.side_effect = RuntimeError("Unknown revision")

    with pytest.raises(RecoveryStorageException, match="fresh empty database/schema"):
        connection.bootstrap()

    alembic.upgrade.assert_not_called()
    db_session.rollback.assert_called_once()
    assert "RELEASE_LOCK(" in str(db_session.scalar.call_args.args[0])
    connection.ready.assert_not_called()


def test_failed_upgrade_releases_lock(connection, db_session, alembic):
    """If the upgrade fails, the replica must request a rollback and release the lock."""
    alembic.current.side_effect = lambda cfg: cfg.print_stdout("older")
    alembic.upgrade.side_effect = RuntimeError("migration failed")

    with pytest.raises(RecoveryStorageException, match="migration failed"):
        connection.bootstrap()

    db_session.rollback.assert_called_once()
    assert "RELEASE_LOCK(" in str(db_session.scalar.call_args.args[0])
    connection.ready.assert_not_called()


def test_lock_acquisition_exception(connection, db_session, alembic):
    """If the driver cannot acquire the first lock, Job Manager must receive a storage error."""
    failure = RuntimeError("acquisition failed")
    db_session.scalar.side_effect = failure

    with pytest.raises(RecoveryStorageException) as caught:
        connection.bootstrap()

    assert caught.value.__cause__ is failure
    db_session.scalar.assert_called_once()
    assert not alembic.mock_calls
    connection.ready.assert_not_called()


@pytest.mark.parametrize("legacy", [False, True], ids=["database", "legacy"])
def test_failed_release_invalidates_session(connection, db_session, alembic, legacy):
    """If either lock release fails, the replica must discard the session and report a storage error."""
    failure = RuntimeError("release failed")
    alembic.current.side_effect = lambda cfg: cfg.print_stdout("older" if legacy else "latest (head)")
    db_session.invalidate.side_effect = lambda: setattr(db_session, "invalidated", True)
    db_session.scalar.side_effect = [1, 1, failure] if legacy else [1, failure]

    with pytest.raises(RecoveryStorageException) as caught:
        connection.bootstrap(schema_upgrade=legacy)

    assert caught.value.__cause__ is failure
    db_session.invalidate.assert_called_once()
    assert db_session.scalar.call_count == (3 if legacy else 2)
    connection.ready.assert_not_called()


def test_legacy_timeout_survives_release_error(connection, db_session, alembic):
    """If a lock release fails after a timeout, the replica must still report the timeout."""
    alembic.current.side_effect = lambda cfg: cfg.print_stdout("older")
    db_session.scalar.side_effect = [1, 0, RuntimeError("release failed")]

    with pytest.raises(TimeoutError):
        connection.bootstrap()

    db_session.invalidate.assert_called_once()
    alembic.upgrade.assert_not_called()
    connection.ready.assert_not_called()


def test_missing_database_fails_before_acquisition(connection, db_session, alembic):
    """If the session has no database, the replica must stop before it requests a lock."""
    db_session.execute.return_value.scalar_one.return_value = None
    with pytest.raises(RecoveryStorageException, match="database"):
        connection.bootstrap()
    db_session.scalar.assert_not_called()
    assert not alembic.mock_calls


@pytest.mark.parametrize("start", ["older", ""])
def test_legacy_migrator_finished_while_waiting(connection, db_session, inspector, alembic, start):
    """An older replica can finish the upgrade during the wait. The next replica must skip the upgrade."""
    inspector.get_table_names.return_value = ["alembic_version", "job_execution_records"]
    revisions = iter([start, "latest (head)"])
    alembic.current.side_effect = lambda cfg: cfg.print_stdout(next(revisions))
    assert connection.bootstrap()
    alembic.upgrade.assert_not_called()


def test_legacy_lock_uses_remaining_budget(connection, db_session, alembic):
    """Both waits share one time limit. A timeout on the server lock must free the database lock."""
    alembic.current.side_effect = lambda cfg: cfg.print_stdout("older")
    db_session.scalar.side_effect = [1, 0, 1]
    with (
        patch("recovery_libs.storage.mysql_connection.monotonic", side_effect=[10, 55]),
        pytest.raises(TimeoutError),
    ):
        connection.bootstrap()
    acquire, legacy, release = db_session.scalar.call_args_list
    assert legacy.args[1] == {"name": "heimdall_mysql_schema_upgrade_lock", "timeout": 15}
    assert "RELEASE_LOCK(" in str(release.args[0])
    assert release.args[1]["name"] == acquire.args[1]["name"]
    alembic.upgrade.assert_not_called()
    connection.ready.assert_not_called()
