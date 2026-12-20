import json
import re
from typing import Any

from pydantic import ValidationError
from snowflake.connector import connect
from snowflake.connector.errors import Error as SnowflakeError
from snowflake.connector.errors import ProgrammingError

from ..logger import log_info
from ..models import StateApiModel, StateItem
from ..state_errors import StateLoadError, StateSaveError
from .logging import log_state_loaded, log_state_saved

# Snowflake unquoted identifiers: a letter or underscore, then letters, digits,
# underscores or `$`. They resolve case-insensitively (stored upper case), so we
# upper-case and double-quote them to get the same object with no injection risk.
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")
_MAX_IDENTIFIER_LENGTH = 255

# "Object does not exist or not authorized" (Snowflake cannot tell them apart).
_ERRNO_OBJECT_NOT_FOUND = 2003
# "Insufficient privileges to operate on ..."
_ERRNO_INSUFFICIENT_PRIVILEGES = 3001

_LOGIN_HINT = (
    "Snowflake connection failed. Configure a default connection in "
    "~/.snowflake/connections.toml (or point SNOWFLAKE_DEFAULT_CONNECTION_NAME at a "
    "named connection) and check the credentials work, e.g. `snow connection test`."
)


def quote_identifier(name: str) -> str:
    if not name or len(name) > _MAX_IDENTIFIER_LENGTH or not _IDENTIFIER.match(name):
        msg = (
            f"Invalid Snowflake identifier {name!r}: use letters, digits, '_' and '$', "
            "starting with a letter or '_'."
        )
        raise ValueError(msg)
    return '"' + name.upper() + '"'


class SnowflakeTableStateBackend:
    upserts = True

    def __init__(self, database: str, schema: str, table: str) -> None:
        self._database = database
        self._schema = schema
        self._table = table
        self._uri = f"snowflake://{database}.{schema}.{table}"

    def _quote_names(self) -> None:
        self._db_sql = quote_identifier(self._database)
        self._schema_sql = quote_identifier(self._schema)
        self._table_sql = (
            f"{self._db_sql}.{self._schema_sql}.{quote_identifier(self._table)}"
        )

    def _connect(self) -> Any:
        # No arguments: the connector resolves connections.toml and
        # SNOWFLAKE_DEFAULT_CONNECTION_NAME itself.
        return connect()

    def _schema_exists(self, cur: Any) -> bool:
        cur.execute(
            f"SELECT 1 FROM {self._db_sql}.INFORMATION_SCHEMA.SCHEMATA "
            "WHERE SCHEMA_NAME = %s",
            (self._schema.upper(),),
        )
        return cur.fetchone() is not None

    def load(self) -> StateApiModel:
        uri = self._uri
        try:
            self._quote_names()
        except ValueError as e:
            raise StateLoadError(f"Invalid Snowflake state location {uri}: {e}") from e
        try:
            conn = self._connect()
        except Exception as e:
            raise StateLoadError(f"{_LOGIN_HINT} Details: {e}") from e

        try:
            with conn:
                cur = conn.cursor()
                try:
                    cur.execute(
                        f"SELECT asset_external_id, item FROM {self._table_sql}"
                    )
                    rows = cur.fetchall()
                except ProgrammingError as e:
                    if e.errno == _ERRNO_INSUFFICIENT_PRIVILEGES:
                        raise StateLoadError(
                            f"Permission denied reading {uri}. Grant USAGE on the "
                            f"database and schema and SELECT on the table: {e}"
                        ) from e
                    if e.errno != _ERRNO_OBJECT_NOT_FOUND:
                        raise StateLoadError(
                            f"Failed to load state from {uri}: {e}"
                        ) from e
                    # Missing table (first run) and missing schema/database give
                    # the same error, so check the parent before deciding.
                    try:
                        schema_ok = self._schema_exists(cur)
                    except SnowflakeError as parent_err:
                        raise StateLoadError(
                            f"Database {self._database!r} for {uri} does not exist "
                            f"or is not accessible: {parent_err}"
                        ) from parent_err
                    if not schema_ok:
                        raise StateLoadError(
                            f"Schema {self._database}.{self._schema} for {uri} does "
                            f"not exist or is not accessible: {e}"
                        ) from e
                    log_info(f"No state table at {uri}; starting with empty state.")
                    return StateApiModel(state={})
        except StateLoadError:
            raise
        except Exception as e:
            raise StateLoadError(f"Failed to load state from {uri}: {e}") from e

        items: dict[str, StateItem] = {}
        for asset_external_id, raw in rows:
            try:
                data = json.loads(raw) if isinstance(raw, (str, bytes)) else raw
                items[asset_external_id] = StateItem.model_validate(data)
            except (ValueError, ValidationError) as e:
                raise StateLoadError(
                    f"Row {asset_external_id!r} in {uri} is not a valid state item: {e}"
                ) from e

        state = StateApiModel(state=items)
        log_state_loaded("snowflake_table", state)
        return state

    def save(self, state: StateApiModel) -> None:
        uri = self._uri
        if not state.state:
            return
        try:
            self._quote_names()
        except ValueError as e:
            raise StateSaveError(f"Invalid Snowflake state location {uri}: {e}") from e

        try:
            conn = self._connect()
        except Exception as e:
            raise StateSaveError(f"{_LOGIN_HINT} Details: {e}") from e

        params: list[str] = []
        for asset_external_id, item in state.state.items():
            params.append(asset_external_id)
            params.append(item.model_dump_json(exclude_none=True))
        values = ", ".join(["(%s, %s)"] * len(state.state))
        merge_sql = (
            f"MERGE INTO {self._table_sql} AS t USING ("
            "SELECT column1 AS asset_external_id, PARSE_JSON(column2) AS item "
            f"FROM VALUES {values}) AS s "
            "ON t.asset_external_id = s.asset_external_id "
            "WHEN MATCHED THEN UPDATE SET item = s.item, "
            "updated_at = CURRENT_TIMESTAMP() "
            "WHEN NOT MATCHED THEN INSERT (asset_external_id, item, updated_at) "
            "VALUES (s.asset_external_id, s.item, CURRENT_TIMESTAMP())"
        )
        create_sql = (
            f"CREATE TABLE IF NOT EXISTS {self._table_sql} ("
            "asset_external_id STRING NOT NULL UNIQUE, "
            "item VARIANT, "
            "updated_at TIMESTAMP_TZ)"
        )

        try:
            with conn:
                cur = conn.cursor()
                cur.execute(create_sql)
                cur.execute(merge_sql, params)
        except ProgrammingError as e:
            if e.errno == _ERRNO_INSUFFICIENT_PRIVILEGES:
                raise StateSaveError(
                    f"Permission denied writing {uri}. Grant USAGE on the database "
                    f"and schema, CREATE TABLE on the schema (first run), and "
                    f"SELECT, INSERT, UPDATE on the table: {e}"
                ) from e
            if e.errno == _ERRNO_OBJECT_NOT_FOUND:
                raise StateSaveError(
                    f"Database or schema for {uri} does not exist or is not "
                    f"accessible. Create it first: {e}"
                ) from e
            raise StateSaveError(f"Failed to save state to {uri}: {e}") from e
        except Exception as e:
            raise StateSaveError(f"Failed to save state to {uri}: {e}") from e

        log_state_saved("snowflake_table")
