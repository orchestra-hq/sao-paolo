import json
import os
import time
from typing import Any

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound, PermissionDenied, Unauthenticated
from databricks.sdk.service.sql import (
    ExecuteStatementRequestOnWaitTimeout,
    StatementParameterListItem,
    StatementState,
)
from pydantic import ValidationError

from ..logger import log_info
from ..models import StateApiModel
from ..state_errors import StateLoadError, StateSaveError
from .logging import log_state_loaded, log_state_saved

WAREHOUSE_ENV_VAR = "DATABRICKS_WAREHOUSE_ID"

# How long to wait for one statement (including a cold warehouse start).
_STATEMENT_TIMEOUT_SECONDS = 600.0
_POLL_INTERVAL_SECONDS = 1.0

_LOGIN_HINT = (
    "Run `databricks auth login`, or set DATABRICKS_HOST and DATABRICKS_TOKEN "
    "(or another Databricks unified-auth method)."
)

_NOT_FOUND_MARKERS = (
    "TABLE_OR_VIEW_NOT_FOUND",
    "SCHEMA_NOT_FOUND",
    "CATALOG_NOT_FOUND",
    "NO_SUCH_CATALOG_EXCEPTION",
)
_PERMISSION_MARKERS = (
    "INSUFFICIENT_PERMISSIONS",
    "PERMISSION_DENIED",
    "PERMISSION_DENIED_EXCEPTION",
)

_CREATE_TABLE_SQL = (
    "CREATE TABLE IF NOT EXISTS {table} ("
    "asset_external_id STRING NOT NULL, "
    "item STRING, "
    "updated_at TIMESTAMP)"
)
_SELECT_SQL = "SELECT asset_external_id, item FROM {table}"
# One MERGE per save. All rows travel in a single bound parameter (a JSON array of
# {id, item} objects) because the Statement Execution API allows few parameters.
_MERGE_SQL = (
    "MERGE INTO {table} AS t USING ("
    "SELECT r.id AS asset_external_id, r.item AS item FROM ("
    "SELECT explode(from_json(:rows, 'ARRAY<STRUCT<id: STRING, item: STRING>>')) AS r"
    ")) AS s ON t.asset_external_id = s.asset_external_id "
    "WHEN MATCHED THEN UPDATE SET t.item = s.item, t.updated_at = current_timestamp() "
    "WHEN NOT MATCHED THEN INSERT (asset_external_id, item, updated_at) "
    "VALUES (s.asset_external_id, s.item, current_timestamp())"
)


class _StatementError(Exception):
    """A statement ended FAILED / CANCELED / CLOSED, or timed out."""

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message

    def _has(self, markers: tuple[str, ...]) -> bool:
        upper = self.message.upper()
        return any(marker in upper for marker in markers)

    @property
    def is_not_found(self) -> bool:
        return self._has(_NOT_FOUND_MARKERS)

    @property
    def is_permission_denied(self) -> bool:
        return self._has(_PERMISSION_MARKERS)


def _quote(identifier: str) -> str:
    # Identifiers are validated in `parse_databricks_uri`; backticks are also
    # doubled here so quoting never depends on that.
    return "`" + identifier.replace("`", "``") + "`"


def _execute(
    client: WorkspaceClient,
    warehouse_id: str,
    statement: str,
    parameters: dict[str, str] | None = None,
) -> list[list[Any]]:
    """Run one statement and return all its rows (empty for DDL/DML)."""
    api = client.statement_execution
    response = api.execute_statement(
        statement=statement,
        warehouse_id=warehouse_id,
        parameters=[
            StatementParameterListItem(name=name, value=value, type="STRING")
            for name, value in (parameters or {}).items()
        ]
        or None,
        wait_timeout="30s",
        on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CONTINUE,
    )
    statement_id = response.statement_id
    deadline = time.monotonic() + _STATEMENT_TIMEOUT_SECONDS
    while response.status is not None and response.status.state in (
        StatementState.PENDING,
        StatementState.RUNNING,
    ):
        if statement_id is None or time.monotonic() > deadline:
            if statement_id is not None:
                try:
                    api.cancel_execution(statement_id)
                except Exception as cancel_err:
                    log_info(f"Could not cancel Databricks statement: {cancel_err}")
            raise _StatementError(
                f"Statement did not finish within {_STATEMENT_TIMEOUT_SECONDS:.0f}s "
                f"(is the SQL warehouse starting up or overloaded?)"
            )
        time.sleep(_POLL_INTERVAL_SECONDS)
        response = api.get_statement(statement_id)

    status = response.status
    if status is None or status.state != StatementState.SUCCEEDED:
        state = status.state.value if status and status.state else "UNKNOWN"
        detail = ""
        if status and status.error:
            code = status.error.error_code.value if status.error.error_code else ""
            detail = f"{code}: {status.error.message or ''}".strip(": ")
        raise _StatementError(f"Statement ended in state {state}. {detail}".strip())

    rows: list[list[Any]] = []
    result = response.result
    while result is not None:
        rows.extend(result.data_array or [])
        if result.next_chunk_index is None or statement_id is None:
            break
        result = api.get_statement_result_chunk_n(statement_id, result.next_chunk_index)
    return rows


class DatabricksTableStateBackend:
    # `save_state` sends upserting backends only this run's updates, so the MERGE
    # touches only rows this run changed and can't revert a concurrent run's writes.
    upserts = True

    def __init__(self, catalog: str, schema: str, table: str) -> None:
        self._catalog = catalog
        self._schema = schema
        self._table = table
        self._sql_table = ".".join(_quote(part) for part in (catalog, schema, table))
        self._uri = f"databricks://{catalog}.{schema}.{table}"

    def _warehouse_id(self, error_cls: type[Exception]) -> str:
        warehouse_id = os.environ.get(WAREHOUSE_ENV_VAR, "").strip()
        if not warehouse_id:
            raise error_cls(
                f"{WAREHOUSE_ENV_VAR} is not set. The Databricks state backend runs "
                f"SQL on a SQL warehouse; set {WAREHOUSE_ENV_VAR} to its ID "
                f"(see the warehouse's Connection details) for {self._uri}."
            )
        return warehouse_id

    def _client(self, error_cls: type[Exception]) -> WorkspaceClient:
        try:
            return WorkspaceClient()
        except Exception as e:
            raise error_cls(
                f"Failed to initialize Databricks client for {self._uri}. "
                f"{_LOGIN_HINT} Details: {e}"
            ) from e

    def _map_error(
        self, exc: Exception, error_cls: type[Exception], action: str, grants: str
    ) -> Exception:
        uri = self._uri
        # Unauthenticated / PermissionDenied / NotFound are siblings, not subclasses
        # of each other, so order doesn't matter between them.
        if isinstance(exc, Unauthenticated):
            return error_cls(
                f"Databricks credentials not found or invalid while {action} {uri}. "
                f"{_LOGIN_HINT} Details: {exc}"
            )
        if isinstance(exc, PermissionDenied) or (
            isinstance(exc, _StatementError) and exc.is_permission_denied
        ):
            return error_cls(
                f"Permission denied while {action} {uri}. {grants} Details: {exc}"
            )
        if isinstance(exc, NotFound):
            return error_cls(
                f"Databricks resource not found while {action} {uri}. Check that "
                f"{WAREHOUSE_ENV_VAR} names an existing SQL warehouse you can use. "
                f"Details: {exc}"
            )
        return error_cls(f"Failed while {action} {uri}: {exc}")

    def _parent_exists(self, client: WorkspaceClient) -> bool:
        try:
            client.schemas.get(full_name=f"{self._catalog}.{self._schema}")
        except NotFound:
            return False
        return True

    def load(self) -> StateApiModel:
        uri = self._uri
        warehouse_id = self._warehouse_id(StateLoadError)
        client = self._client(StateLoadError)
        grants = (
            "Grant USE CATALOG, USE SCHEMA and SELECT on the table, and CAN USE "
            "on the SQL warehouse."
        )

        try:
            rows = _execute(
                client, warehouse_id, _SELECT_SQL.format(table=self._sql_table)
            )
        except _StatementError as e:
            if not e.is_not_found:
                raise self._map_error(e, StateLoadError, "reading", grants) from e
            # A missing table is a first run; a missing schema or catalog is a
            # config error. Both can surface as the same "not found", so check
            # the parent before deciding.
            try:
                parent_exists = self._parent_exists(client)
            except Exception as parent_err:
                raise self._map_error(
                    parent_err, StateLoadError, "checking the schema of", grants
                ) from parent_err
            if not parent_exists:
                raise StateLoadError(
                    f"Databricks schema '{self._catalog}.{self._schema}' does not "
                    f"exist (needed for {uri}): {e}"
                ) from e
            log_info(f"No state table at {uri}; starting with empty state.")
            return StateApiModel(state={})
        except Exception as e:
            raise self._map_error(e, StateLoadError, "reading", grants) from e

        items: dict[str, Any] = {}
        for row in rows:
            try:
                asset_external_id, raw_item = row[0], row[1]
                items[asset_external_id] = json.loads(raw_item)
            except (IndexError, TypeError, json.JSONDecodeError) as e:
                raise StateLoadError(
                    f"State table {uri} has a row that is not valid JSON: {e}"
                ) from e

        try:
            state = StateApiModel.model_validate({"state": items})
        except (ValidationError, ValueError) as e:
            raise StateLoadError(f"State table {uri} failed validation: {e}") from e

        log_state_loaded("databricks_table", state)
        return state

    def save(self, state: StateApiModel) -> None:
        warehouse_id = self._warehouse_id(StateSaveError)
        client = self._client(StateSaveError)
        grants = (
            "Grant USE CATALOG and USE SCHEMA, CREATE TABLE on the schema (first "
            "run), SELECT and MODIFY on the table, and CAN USE on the SQL warehouse."
        )

        rows = json.dumps(
            [
                {
                    "id": asset_external_id,
                    "item": item.model_dump_json(exclude_none=True),
                }
                for asset_external_id, item in state.state.items()
            ]
        )
        try:
            _execute(
                client,
                warehouse_id,
                _CREATE_TABLE_SQL.format(table=self._sql_table),
            )
            if state.state:
                _execute(
                    client,
                    warehouse_id,
                    _MERGE_SQL.format(table=self._sql_table),
                    {"rows": rows},
                )
        except Exception as e:
            raise self._map_error(e, StateSaveError, "writing", grants) from e

        log_state_saved("databricks_table")
