import io
import json
from unittest.mock import MagicMock, patch

import pytest
from snowflake.connector.errors import (
    DatabaseError,
    OperationalError,
    ProgrammingError,
)

from src.orchestra_dbt.config import OrchestraDbtSettings
from src.orchestra_dbt.models import StateApiModel
from src.orchestra_dbt.state_backends.factory import (
    resolve_state_backend_config,
    resolved_state_backend,
)
from src.orchestra_dbt.state_backends.snowflake_stage import (
    SnowflakeStageStateBackend,
)
from src.orchestra_dbt.state_errors import StateLoadError, StateSaveError
from src.orchestra_dbt.state_types import (
    StateBackendKind,
    parse_snowflake_stage_uri,
)

STAGE = "MY_DB.MY_SCHEMA.DBT_STATE"
KEY = "orchestra/state.json"
URI = f"snowflake://@{STAGE}/{KEY}"
CONNECT = "snowflake.connector.connect"

SAMPLE = {
    "state": {
        "a.b.c": {
            "last_updated": "2024-01-01T00:00:00Z",
            "checksum": "abc",
            "sources": {},
        }
    }
}


def _backend() -> SnowflakeStageStateBackend:
    return SnowflakeStageStateBackend(STAGE, KEY)


def _sf_error(cls, errno: int, msg: str = "boom"):
    return cls(msg=msg, errno=errno)


def _conn_with_file(payload: bytes | None, listed: list[str] | None = None):
    """Mock connection whose stage holds `payload` at KEY (or nothing)."""
    conn = MagicMock()
    cursor = conn.cursor.return_value
    if listed is None:
        listed = [f"dbt_state/{KEY}"] if payload is not None else []
    cursor.fetchall.return_value = [(name, 10, "md5", "date") for name in listed]
    cursor.download_stream.return_value = io.BytesIO(payload or b"")
    return conn, cursor


@pytest.mark.parametrize(
    "uri, stage, key",
    [
        (URI, STAGE, KEY),
        ("SNOWFLAKE://@db.sch.stg/state.json", "db.sch.stg", "state.json"),
        ("snowflake://@d.s.st//a/b-c_d.json", "d.s.st", "a/b-c_d.json"),
    ],
)
def test_parse_ok(uri: str, stage: str, key: str) -> None:
    assert parse_snowflake_stage_uri(uri) == (stage, key)


@pytest.mark.parametrize(
    "uri",
    [
        "snowflake://MY_DB.MY_SCHEMA.TBL",  # table URI, no @
        "snowflake://@DB.SCHEMA.STAGE",  # no path
        "snowflake://@DB.SCHEMA.STAGE/",  # empty path
        "snowflake://@DB.SCHEMA.STAGE/dir/",  # no file name
        "snowflake://@SCHEMA.STAGE/state.json",  # not fully qualified
        "snowflake://@A.B.C.D/state.json",
        'snowflake://@DB."S".STAGE/state.json',  # quoted identifier
        "snowflake://@DB.SCHEMA.STAGE/a/../b.json",
        "snowflake://@DB.SCHEMA.STAGE/a b.json",
        "snowflake://@DB.SCHEMA.STAGE/x'; DROP.json",
        "s3://bucket/key",
        "",
    ],
)
def test_parse_invalid(uri: str) -> None:
    with pytest.raises(ValueError):
        parse_snowflake_stage_uri(uri)


def test_uri_routes_to_backend(monkeypatch, tmp_path) -> None:
    monkeypatch.delenv("ORCHESTRA_API_KEY", raising=False)
    monkeypatch.setenv("ORCHESTRA_STATE_FILE", URI)
    settings = OrchestraDbtSettings(pyproject_dir=tmp_path)
    cfg = resolve_state_backend_config(settings)
    assert cfg.kind == StateBackendKind.SNOWFLAKE_STAGE
    assert cfg.snowflake_stage == STAGE
    assert cfg.snowflake_stage_key == KEY
    assert isinstance(resolved_state_backend(settings), SnowflakeStageStateBackend)


def test_connect_uses_default_config() -> None:
    conn, _ = _conn_with_file(None)
    with patch(CONNECT, return_value=conn) as connect:
        _backend().load()
    connect.assert_called_once_with()
    conn.close.assert_called_once()


def test_load_returns_state() -> None:
    conn, cursor = _conn_with_file(json.dumps(SAMPLE).encode())
    with patch(CONNECT, return_value=conn):
        state = _backend().load()
    assert state.state["a.b.c"].checksum == "abc"
    cursor.execute.assert_called_once_with(f"LIST @{STAGE}/{KEY}")
    cursor.download_stream.assert_called_once_with(f"@{STAGE}/{KEY}", decompress=False)


def test_load_missing_file_is_empty_state() -> None:
    conn, cursor = _conn_with_file(None)
    with patch(CONNECT, return_value=conn):
        state = _backend().load()
    assert state.state == {}
    cursor.download_stream.assert_not_called()


def test_load_ignores_prefix_matches() -> None:
    # LIST is a prefix match: `state.json.bak` must not count as the state file.
    conn, cursor = _conn_with_file(b"{}", listed=[f"dbt_state/{KEY}.bak"])
    with patch(CONNECT, return_value=conn):
        assert _backend().load().state == {}
    cursor.download_stream.assert_not_called()


def test_load_missing_stage_raises() -> None:
    conn, cursor = _conn_with_file(None)
    cursor.execute.side_effect = _sf_error(ProgrammingError, 2003)
    with (
        patch(CONNECT, return_value=conn),
        pytest.raises(StateLoadError, match="does not exist"),
    ):
        _backend().load()
    conn.close.assert_called_once()


def test_load_permission_error() -> None:
    conn, cursor = _conn_with_file(None)
    cursor.execute.side_effect = _sf_error(ProgrammingError, 3001)
    with (
        patch(CONNECT, return_value=conn),
        pytest.raises(StateLoadError, match="READ on the stage"),
    ):
        _backend().load()


def test_load_credential_error_on_connect() -> None:
    with (
        patch(CONNECT, side_effect=_sf_error(DatabaseError, 250001)),
        pytest.raises(StateLoadError, match="connections.toml"),
    ):
        _backend().load()


def test_load_client_setup_error_wrapped() -> None:
    with (
        patch(CONNECT, side_effect=Exception("no default connection configured")),
        pytest.raises(StateLoadError, match="no default connection"),
    ):
        _backend().load()


def test_load_other_snowflake_error_wrapped() -> None:
    conn, cursor = _conn_with_file(b"{}")
    cursor.download_stream.side_effect = _sf_error(OperationalError, 253006)
    with (
        patch(CONNECT, return_value=conn),
        pytest.raises(StateLoadError, match="Failed to load state"),
    ):
        _backend().load()


@pytest.mark.parametrize(
    "payload, match",
    [(b"not json", "not valid JSON"), (b'{"state": 3}', "failed validation")],
)
def test_load_bad_content(payload: bytes, match: str) -> None:
    conn, _ = _conn_with_file(payload)
    with (
        patch(CONNECT, return_value=conn),
        pytest.raises(StateLoadError, match=match) as exc,
    ):
        _backend().load()
    assert URI in str(exc.value)


def test_save_puts_to_directory_with_expected_file_name() -> None:
    conn, cursor = _conn_with_file(None)
    state = StateApiModel.model_validate(SAMPLE)
    with patch(CONNECT, return_value=conn):
        _backend().save(state)
    args, kwargs = cursor.execute.call_args
    assert args[0] == (
        f"PUT file:///state.json @{STAGE}/orchestra/ OVERWRITE=TRUE AUTO_COMPRESS=FALSE"
    )
    assert json.loads(kwargs["file_stream"].getvalue()) == json.loads(
        state.model_dump_json(exclude_none=True)
    )
    conn.close.assert_called_once()


def test_save_at_stage_root() -> None:
    conn, cursor = _conn_with_file(None)
    with patch(CONNECT, return_value=conn):
        SnowflakeStageStateBackend(STAGE, "state.json").save(StateApiModel(state={}))
    assert cursor.execute.call_args.args[0] == (
        f"PUT file:///state.json @{STAGE} OVERWRITE=TRUE AUTO_COMPRESS=FALSE"
    )


def test_round_trip() -> None:
    stored: dict[str, bytes] = {}
    conn = MagicMock()
    cursor = conn.cursor.return_value

    def execute(sql: str, file_stream=None):
        if file_stream is not None:
            stored[KEY] = file_stream.getvalue()
        return cursor

    cursor.execute.side_effect = execute
    cursor.fetchall.side_effect = lambda: (
        [(f"dbt_state/{KEY}", 1, "m", "d")] if KEY in stored else []
    )
    cursor.download_stream.side_effect = lambda *_a, **_k: io.BytesIO(stored[KEY])

    backend = _backend()
    with patch(CONNECT, return_value=conn):
        assert backend.load().state == {}
        backend.save(StateApiModel.model_validate(SAMPLE))
        assert backend.load().state["a.b.c"].checksum == "abc"


def test_save_missing_stage() -> None:
    conn, cursor = _conn_with_file(None)
    cursor.execute.side_effect = _sf_error(ProgrammingError, 2003)
    with (
        patch(CONNECT, return_value=conn),
        pytest.raises(StateSaveError, match="does not exist"),
    ):
        _backend().save(StateApiModel(state={}))


def test_save_permission_error() -> None:
    conn, cursor = _conn_with_file(None)
    cursor.execute.side_effect = _sf_error(ProgrammingError, 3001)
    with (
        patch(CONNECT, return_value=conn),
        pytest.raises(StateSaveError, match="WRITE on the stage"),
    ):
        _backend().save(StateApiModel(state={}))


def test_save_credential_error_on_connect() -> None:
    with (
        patch(CONNECT, side_effect=_sf_error(DatabaseError, 250001)),
        pytest.raises(StateSaveError, match="connections.toml"),
    ):
        _backend().save(StateApiModel(state={}))


def test_save_client_setup_error_wrapped() -> None:
    with (
        patch(CONNECT, side_effect=ValueError("bad config")),
        pytest.raises(StateSaveError, match="bad config"),
    ):
        _backend().save(StateApiModel(state={}))


def test_save_generic_error_wrapped() -> None:
    conn, cursor = _conn_with_file(None)
    cursor.execute.side_effect = RuntimeError("network down")
    with (
        patch(CONNECT, return_value=conn),
        pytest.raises(StateSaveError, match="network down"),
    ):
        _backend().save(StateApiModel(state={}))
    conn.close.assert_called_once()
