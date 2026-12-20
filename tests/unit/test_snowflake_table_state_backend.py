import json
from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

import pytest
from snowflake.connector.errors import DatabaseError, ProgrammingError

from src.orchestra_dbt.config import OrchestraDbtSettings
from src.orchestra_dbt.models import StateApiModel, StateItem
from src.orchestra_dbt.state_backends.factory import (
    resolve_state_backend_config,
    resolved_state_backend,
)
from src.orchestra_dbt.state_backends.snowflake_table import (
    SnowflakeTableStateBackend,
    quote_identifier,
)
from src.orchestra_dbt.state_errors import StateLoadError, StateSaveError
from src.orchestra_dbt.state_types import (
    StateBackendKind,
    parse_snowflake_table_uri,
)

MOD = "src.orchestra_dbt.state_backends.snowflake_table"


def _item() -> StateItem:
    return StateItem(
        last_updated=datetime(2026, 1, 1, tzinfo=UTC),
        checksum="abc",
        sources={},
    )


def _backend() -> SnowflakeTableStateBackend:
    return SnowflakeTableStateBackend("db", "sch", "tbl")


def _conn(cursor: MagicMock) -> MagicMock:
    conn = MagicMock()
    conn.__enter__.return_value = conn
    conn.cursor.return_value = cursor
    return conn


def _err(errno: int) -> ProgrammingError:
    return ProgrammingError(msg="boom", errno=errno)


def test_parse_uri_ok() -> None:
    assert parse_snowflake_table_uri("snowflake://DB.SCH.TBL") == ("DB", "SCH", "TBL")
    assert parse_snowflake_table_uri("SNOWFLAKE://a.b.c") == ("a", "b", "c")


@pytest.mark.parametrize(
    "uri",
    [
        "snowflake://DB.SCH",
        "snowflake://a.b.c.d",
        "snowflake://@DB.S.STAGE/x.json",
        "s3://b/k",
        "snowflake://..",
        "",
    ],
)
def test_parse_uri_invalid(uri: str) -> None:
    with pytest.raises(ValueError):
        parse_snowflake_table_uri(uri)


def test_routes_to_backend(tmp_path, monkeypatch) -> None:
    monkeypatch.delenv("ORCHESTRA_API_KEY", raising=False)
    monkeypatch.setenv("ORCHESTRA_STATE_FILE", "snowflake://DB.SCH.TBL")
    settings = OrchestraDbtSettings(pyproject_dir=tmp_path)
    cfg = resolve_state_backend_config(settings)
    assert cfg.kind == StateBackendKind.SNOWFLAKE_TABLE
    assert (cfg.snowflake_database, cfg.snowflake_schema, cfg.snowflake_table) == (
        "DB",
        "SCH",
        "TBL",
    )
    backend = resolved_state_backend(settings)
    assert isinstance(backend, SnowflakeTableStateBackend)
    assert backend.upserts is True


def test_quote_identifier() -> None:
    assert quote_identifier("my_db$1") == '"MY_DB$1"'
    for bad in ['a"b', "a b", "1a", "", "a;drop", "a-b"]:
        with pytest.raises(ValueError):
            quote_identifier(bad)


def test_load_rows() -> None:
    cur = MagicMock()
    cur.fetchall.return_value = [
        ("a", _item().model_dump_json()),
        ("b", json.loads(_item().model_dump_json())),
    ]
    with patch(f"{MOD}.connect", return_value=_conn(cur)) as c:
        state = _backend().load()
    c.assert_called_once_with()
    assert set(state.state) == {"a", "b"}
    assert state.state["a"].checksum == "abc"
    assert '"DB"."SCH"."TBL"' in cur.execute.call_args[0][0]


def test_load_missing_table_is_empty() -> None:
    cur = MagicMock()
    cur.execute.side_effect = [_err(2003), None]
    cur.fetchone.return_value = (1,)
    with patch(f"{MOD}.connect", return_value=_conn(cur)):
        assert _backend().load() == StateApiModel(state={})
    assert cur.execute.call_args[0][1] == ("SCH",)


def test_load_missing_schema_raises() -> None:
    cur = MagicMock()
    cur.execute.side_effect = [_err(2003), None]
    cur.fetchone.return_value = None
    with (
        patch(f"{MOD}.connect", return_value=_conn(cur)),
        pytest.raises(StateLoadError, match="Schema db.sch"),
    ):
        _backend().load()


def test_load_missing_database_raises() -> None:
    cur = MagicMock()
    cur.execute.side_effect = [_err(2003), _err(2003)]
    with (
        patch(f"{MOD}.connect", return_value=_conn(cur)),
        pytest.raises(StateLoadError, match="Database 'db'"),
    ):
        _backend().load()


def test_load_permission_error() -> None:
    cur = MagicMock()
    cur.execute.side_effect = _err(3001)
    with (
        patch(f"{MOD}.connect", return_value=_conn(cur)),
        pytest.raises(StateLoadError, match="SELECT on the table"),
    ):
        _backend().load()


def test_load_invalid_item() -> None:
    cur = MagicMock()
    cur.fetchall.return_value = [("a", "{not json")]
    with (
        patch(f"{MOD}.connect", return_value=_conn(cur)),
        pytest.raises(StateLoadError, match="snowflake://db.sch.tbl"),
    ):
        _backend().load()


def test_load_connect_error_wrapped() -> None:
    with (
        patch(f"{MOD}.connect", side_effect=DatabaseError("bad creds")),
        pytest.raises(StateLoadError, match="connections.toml"),
    ):
        _backend().load()


def test_invalid_identifier_wrapped() -> None:
    with pytest.raises(StateLoadError, match="Invalid Snowflake"):
        SnowflakeTableStateBackend("db", 'x"; drop', "t").load()
    with pytest.raises(StateSaveError, match="Invalid Snowflake"):
        SnowflakeTableStateBackend("db", "s", "t t").save(
            StateApiModel(state={"a": _item()})
        )


def test_save_binds_values_in_one_merge() -> None:
    cur = MagicMock()
    state = StateApiModel(state={"a": _item(), "b'; DROP TABLE x;--": _item()})
    with patch(f"{MOD}.connect", return_value=_conn(cur)):
        _backend().save(state)
    calls = cur.execute.call_args_list
    assert "CREATE TABLE IF NOT EXISTS" in calls[0][0][0]
    assert "VARIANT" in calls[0][0][0]
    sql, params = calls[1][0]
    assert sql.count("MERGE INTO") == 1
    assert "PARSE_JSON(column2)" in sql
    assert "DELETE" not in sql
    assert "DROP TABLE" not in sql
    assert params[0] == "a"
    assert params[2] == "b'; DROP TABLE x;--"
    assert json.loads(params[1])["checksum"] == "abc"
    assert len(calls) == 2


def test_save_round_trip() -> None:
    cur = MagicMock()
    state = StateApiModel(state={"a": _item()})
    with patch(f"{MOD}.connect", return_value=_conn(cur)):
        _backend().save(state)
    payload = cur.execute.call_args_list[1][0][1][1]
    cur.fetchall.return_value = [("a", payload)]
    with patch(f"{MOD}.connect", return_value=_conn(cur)):
        assert _backend().load() == state


def test_save_empty_is_noop() -> None:
    with patch(f"{MOD}.connect") as c:
        _backend().save(StateApiModel(state={}))
    c.assert_not_called()


def test_save_permission_error() -> None:
    cur = MagicMock()
    cur.execute.side_effect = _err(3001)
    with (
        patch(f"{MOD}.connect", return_value=_conn(cur)),
        pytest.raises(StateSaveError, match="CREATE TABLE"),
    ):
        _backend().save(StateApiModel(state={"a": _item()}))


def test_save_missing_schema() -> None:
    cur = MagicMock()
    cur.execute.side_effect = _err(2003)
    with (
        patch(f"{MOD}.connect", return_value=_conn(cur)),
        pytest.raises(StateSaveError, match="does not exist"),
    ):
        _backend().save(StateApiModel(state={"a": _item()}))


def test_save_connect_and_generic_errors_wrapped() -> None:
    state = StateApiModel(state={"a": _item()})
    with (
        patch(f"{MOD}.connect", side_effect=Exception("no config")),
        pytest.raises(StateSaveError, match="connections.toml"),
    ):
        _backend().save(state)
    cur = MagicMock()
    cur.execute.side_effect = RuntimeError("x")
    with (
        patch(f"{MOD}.connect", return_value=_conn(cur)),
        pytest.raises(StateSaveError, match="Failed to save"),
    ):
        _backend().save(state)


def test_save_state_sends_only_updates() -> None:
    from src.orchestra_dbt import state as state_mod

    backend = MagicMock()
    backend.upserts = True
    full = StateApiModel(state={"a": _item(), "b": _item()})
    with patch.object(state_mod, "resolved_state_backend", return_value=backend):
        state_mod.save_state(full, {"a"}, MagicMock())
    backend.load.assert_not_called()
    assert set(backend.save.call_args[0][0].state) == {"a"}
