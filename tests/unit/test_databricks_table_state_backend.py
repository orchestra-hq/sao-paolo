import json
from typing import Any
from unittest.mock import MagicMock

import pytest
from databricks.sdk.errors import NotFound, PermissionDenied, Unauthenticated
from databricks.sdk.service.sql import (
    ResultData,
    ServiceError,
    ServiceErrorCode,
    StatementResponse,
    StatementState,
    StatementStatus,
)

from src.orchestra_dbt.config import OrchestraDbtSettings
from src.orchestra_dbt.models import StateApiModel, StateItem
from src.orchestra_dbt.state import save_state
from src.orchestra_dbt.state_backends import databricks_table as mod
from src.orchestra_dbt.state_backends.databricks_table import (
    DatabricksTableStateBackend,
)
from src.orchestra_dbt.state_backends.factory import (
    resolve_state_backend_config,
    resolved_state_backend,
)
from src.orchestra_dbt.state_errors import StateLoadError, StateSaveError
from src.orchestra_dbt.state_types import StateBackendKind, parse_databricks_uri

URI = "databricks://main.dbt.orchestra_state"


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DATABRICKS_WAREHOUSE_ID", "wh123")
    monkeypatch.setattr(mod.time, "sleep", lambda _s: None)


def _resp(
    state: StatementState = StatementState.SUCCEEDED,
    rows: list[list[Any]] | None = None,
    error: str | None = None,
    next_chunk: int | None = None,
) -> StatementResponse:
    return StatementResponse(
        statement_id="stmt-1",
        status=StatementStatus(
            state=state,
            error=ServiceError(error_code=ServiceErrorCode.BAD_REQUEST, message=error)
            if error
            else None,
        ),
        result=ResultData(data_array=rows or [], next_chunk_index=next_chunk),
    )


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    c = MagicMock()
    monkeypatch.setattr(mod, "WorkspaceClient", lambda: c)
    return c


def _item(d: str = "2024-01-01T00:00:00Z") -> dict[str, Any]:
    return StateItem.model_validate_json(_item_json(d)).model_dump(mode="json")


def _item_json(d: str) -> str:
    return json.dumps({"last_updated": d, "checksum": "abc", "sources": {}})


def _backend() -> DatabricksTableStateBackend:
    return DatabricksTableStateBackend("main", "dbt", "orchestra_state")


# ---- URI parsing / routing ----


def test_parse_ok() -> None:
    assert parse_databricks_uri(URI) == ("main", "dbt", "orchestra_state")
    assert parse_databricks_uri("DATABRICKS://my-cat.s.t") == ("my-cat", "s", "t")


@pytest.mark.parametrize(
    "uri",
    [
        "databricks://",
        "databricks://a.b",
        "databricks://a.b.c.d",
        "databricks://a..c",
        "databricks://a.b.c`; DROP TABLE x",
        "databricks://a.b.c d",
        "databricks://a.b./c",
        "s3://a.b.c",
    ],
)
def test_parse_invalid(uri: str) -> None:
    with pytest.raises(ValueError):
        parse_databricks_uri(uri)


def test_uri_routes_to_databricks_backend(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("ORCHESTRA_API_KEY", raising=False)
    monkeypatch.setenv("ORCHESTRA_STATE_FILE", URI)

    cfg = resolve_state_backend_config(OrchestraDbtSettings())

    assert cfg.kind == StateBackendKind.DATABRICKS_TABLE
    assert (cfg.databricks_catalog, cfg.databricks_schema, cfg.databricks_table) == (
        "main",
        "dbt",
        "orchestra_state",
    )
    assert isinstance(
        resolved_state_backend(OrchestraDbtSettings()), DatabricksTableStateBackend
    )


def test_upserts_flag() -> None:
    assert _backend().upserts is True


def test_save_state_sends_only_updates(monkeypatch: pytest.MonkeyPatch) -> None:
    backend = MagicMock()
    backend.upserts = True
    monkeypatch.setattr(
        "src.orchestra_dbt.state.resolved_state_backend", lambda _s: backend
    )
    item = StateItem.model_validate(_item())
    state = StateApiModel(state={"a": item, "b": item})

    save_state(state, {"a"}, OrchestraDbtSettings())

    backend.load.assert_not_called()
    saved = backend.save.call_args.args[0]
    assert list(saved.state) == ["a"]


# ---- load ----


def test_load_returns_state(client: MagicMock) -> None:
    client.statement_execution.execute_statement.return_value = _resp(
        rows=[["a", _item_json("2024-01-01T00:00:00Z")]]
    )
    state = _backend().load()
    assert list(state.state) == ["a"]
    call = client.statement_execution.execute_statement.call_args
    assert call.kwargs["warehouse_id"] == "wh123"
    assert "`main`.`dbt`.`orchestra_state`" in call.kwargs["statement"]


def test_load_polls_until_done_and_reads_chunks(client: MagicMock) -> None:
    api = client.statement_execution
    api.execute_statement.return_value = _resp(StatementState.PENDING)
    api.get_statement.side_effect = [
        _resp(StatementState.RUNNING),
        _resp(rows=[["a", _item_json("2024-01-01T00:00:00Z")]], next_chunk=1),
    ]
    api.get_statement_result_chunk_n.return_value = ResultData(
        data_array=[["b", _item_json("2024-01-02T00:00:00Z")]]
    )
    state = _backend().load()
    assert set(state.state) == {"a", "b"}
    assert api.get_statement.call_count == 2


def test_load_missing_table_is_empty_state(client: MagicMock) -> None:
    client.statement_execution.execute_statement.return_value = _resp(
        StatementState.FAILED, error="[TABLE_OR_VIEW_NOT_FOUND] table not found"
    )
    assert _backend().load().state == {}
    client.schemas.get.assert_called_once_with(full_name="main.dbt")


def test_load_missing_schema_raises(client: MagicMock) -> None:
    client.statement_execution.execute_statement.return_value = _resp(
        StatementState.FAILED, error="[TABLE_OR_VIEW_NOT_FOUND] not found"
    )
    client.schemas.get.side_effect = NotFound("nope")
    with pytest.raises(StateLoadError, match="schema 'main.dbt' does not exist"):
        _backend().load()


def test_load_failed_statement(client: MagicMock) -> None:
    client.statement_execution.execute_statement.return_value = _resp(
        StatementState.FAILED, error="boom"
    )
    with pytest.raises(StateLoadError, match="boom"):
        _backend().load()


def test_load_sql_permission_denied(client: MagicMock) -> None:
    client.statement_execution.execute_statement.return_value = _resp(
        StatementState.FAILED, error="[INSUFFICIENT_PERMISSIONS] no SELECT"
    )
    with pytest.raises(StateLoadError, match="Permission denied.*SELECT"):
        _backend().load()


def test_load_invalid_json_row(client: MagicMock) -> None:
    client.statement_execution.execute_statement.return_value = _resp(
        rows=[["a", "{not json"]]
    )
    with pytest.raises(StateLoadError, match=URI):
        _backend().load()


def test_load_validation_error(client: MagicMock) -> None:
    client.statement_execution.execute_statement.return_value = _resp(
        rows=[["a", json.dumps({"last_updated": "nope"})]]
    )
    with pytest.raises(StateLoadError, match="failed validation"):
        _backend().load()


def test_load_timeout_cancels(
    client: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(mod, "_STATEMENT_TIMEOUT_SECONDS", -1.0)
    client.statement_execution.execute_statement.return_value = _resp(
        StatementState.RUNNING
    )
    with pytest.raises(StateLoadError, match="did not finish"):
        _backend().load()
    client.statement_execution.cancel_execution.assert_called_once_with("stmt-1")


# ---- error mapping / setup ----


@pytest.mark.parametrize("method", ["load", "save"])
def test_missing_warehouse_env(
    method: str, monkeypatch: pytest.MonkeyPatch, client: MagicMock
) -> None:
    monkeypatch.delenv("DATABRICKS_WAREHOUSE_ID")
    err = StateLoadError if method == "load" else StateSaveError
    with pytest.raises(err, match="DATABRICKS_WAREHOUSE_ID"):
        _call(method)


def _call(method: str) -> None:
    b = _backend()
    if method == "load":
        b.load()
    else:
        b.save(StateApiModel(state={"a": StateItem.model_validate(_item())}))


@pytest.mark.parametrize("method", ["load", "save"])
def test_client_setup_error_wrapped(
    method: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    def boom() -> None:
        raise ValueError("default auth: cannot configure")

    monkeypatch.setattr(mod, "WorkspaceClient", boom)
    err = StateLoadError if method == "load" else StateSaveError
    with pytest.raises(err, match="databricks auth login"):
        _call(method)


@pytest.mark.parametrize("method", ["load", "save"])
def test_unauthenticated_and_permission_messages(
    method: str, client: MagicMock
) -> None:
    err = StateLoadError if method == "load" else StateSaveError
    api = client.statement_execution
    api.execute_statement.side_effect = Unauthenticated("bad token")
    with pytest.raises(err, match="databricks auth login"):
        _call(method)
    api.execute_statement.side_effect = PermissionDenied("nope")
    with pytest.raises(err, match="Permission denied.*CAN USE"):
        _call(method)
    api.execute_statement.side_effect = NotFound("no warehouse")
    with pytest.raises(err, match="DATABRICKS_WAREHOUSE_ID names an existing"):
        _call(method)
    api.execute_statement.side_effect = RuntimeError("weird")
    with pytest.raises(err, match="weird"):
        _call(method)


# ---- save ----


def test_save_creates_table_then_one_parameterised_merge(client: MagicMock) -> None:
    api = client.statement_execution
    api.execute_statement.return_value = _resp()
    evil = "x'); DROP TABLE t; --"
    item = StateItem.model_validate(_item())
    _backend().save(StateApiModel(state={"a": item, evil: item}))

    calls = api.execute_statement.call_args_list
    assert len(calls) == 2
    assert calls[0].kwargs["statement"].startswith("CREATE TABLE IF NOT EXISTS")
    merge = calls[1].kwargs
    assert merge["statement"].startswith("MERGE INTO `main`.`dbt`.`orchestra_state`")
    assert "DELETE" not in merge["statement"]
    assert evil not in merge["statement"]
    (param,) = merge["parameters"]
    assert param.name == "rows"
    assert {r["id"] for r in json.loads(param.value)} == {"a", evil}


def test_save_empty_state_skips_merge(client: MagicMock) -> None:
    api = client.statement_execution
    api.execute_statement.return_value = _resp()
    _backend().save(StateApiModel(state={}))
    assert api.execute_statement.call_count == 1


def test_save_failed_statement(client: MagicMock) -> None:
    client.statement_execution.execute_statement.return_value = _resp(
        StatementState.FAILED, error="[INSUFFICIENT_PERMISSIONS] CREATE TABLE"
    )
    with pytest.raises(StateSaveError, match="Permission denied.*MODIFY"):
        _call("save")


def test_round_trip(client: MagicMock) -> None:
    """Rows sent to MERGE are exactly what a later SELECT returns."""
    api = client.statement_execution
    api.execute_statement.return_value = _resp()
    items = {
        "a": StateItem.model_validate(_item("2024-01-01T00:00:00Z")),
        "b": StateItem.model_validate(_item("2024-02-02T00:00:00Z")),
    }
    _backend().save(StateApiModel(state=items))
    merge_param = api.execute_statement.call_args_list[1].kwargs["parameters"][0]
    stored = [[r["id"], r["item"]] for r in json.loads(merge_param.value)]

    api.execute_statement.return_value = _resp(rows=stored)
    loaded = _backend().load()

    assert loaded.state == items
