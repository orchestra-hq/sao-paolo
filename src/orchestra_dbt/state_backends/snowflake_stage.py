import io
import json
from typing import Any

import snowflake.connector
from pydantic import ValidationError
from snowflake.connector.errors import Error as SnowflakeError

from ..logger import log_info
from ..models import StateApiModel
from ..state_errors import StateLoadError, StateSaveError
from .logging import log_state_loaded, log_state_saved

# Snowflake error numbers (snowflake.connector._internal.errorcode is private, so
# the few we branch on are spelled out here).
_ER_FAILED_TO_CONNECT = 250001
_ER_OBJECT_NOT_FOUND_OR_UNAUTHORIZED = 2003
_ER_INSUFFICIENT_PRIVILEGES = 3001

_LOGIN_HINT = (
    "Snowflake credentials not found or invalid. Configure a default connection "
    "(`~/.snowflake/connections.toml`, or `SNOWFLAKE_DEFAULT_CONNECTION_NAME` to pick "
    "another one, or `SNOWFLAKE_*` connection variables)"
)


def _errno(e: Exception) -> int | None:
    errno = getattr(e, "errno", None)
    return errno if isinstance(errno, int) else None


class SnowflakeStageStateBackend:
    """State as one file on a Snowflake internal stage.

    `stage` is the fully qualified stage name without the `@` (`DB.SCHEMA.STAGE`),
    `key` the path of the file within the stage (`path/state.json`).
    """

    def __init__(self, stage: str, key: str) -> None:
        self._stage = stage
        self._key = key
        directory, _, self._file_name = key.rpartition("/")
        self._directory = directory

    @property
    def _uri(self) -> str:
        return f"snowflake://@{self._stage}/{self._key}"

    @property
    def _stage_ref(self) -> str:
        return f"@{self._stage}"

    def _connect(self) -> Any:
        # Default config resolution (connections.toml, SNOWFLAKE_DEFAULT_CONNECTION_NAME).
        # Callers wrap this so any setup error becomes StateLoadError/StateSaveError.
        return snowflake.connector.connect()

    def _file_exists(self, cursor: Any) -> bool:
        # LIST matches by prefix (`state.json` also lists `state.json.bak`), and
        # returns names as `<stage name>/<path>`, so compare the path exactly.
        # It raises for a missing stage but returns no rows for a missing file,
        # which is the distinction we need (see rule 2 of the backend guide).
        cursor.execute(f"LIST {self._stage_ref}/{self._key}")
        for row in cursor.fetchall():
            _, _, path = str(row[0]).partition("/")
            if path == self._key:
                return True
        return False

    def load(self) -> StateApiModel:
        uri = self._uri

        try:
            conn = self._connect()
        except SnowflakeError as e:
            if _errno(e) == _ER_FAILED_TO_CONNECT:
                raise StateLoadError(f"{_LOGIN_HINT}. Details: {e}") from e
            raise StateLoadError(
                f"Failed to connect to Snowflake for {uri}: {e}"
            ) from e
        except Exception as e:
            raise StateLoadError(
                f"Failed to initialize Snowflake client for {uri}: {e}"
            ) from e

        try:
            try:
                cursor = conn.cursor()
                if not self._file_exists(cursor):
                    log_info(f"No state file at {uri}; starting with empty state.")
                    return StateApiModel(state={})
                with cursor.download_stream(
                    f"{self._stage_ref}/{self._key}", decompress=False
                ) as stream:
                    raw = stream.read().decode("utf-8")
            except SnowflakeError as e:
                errno = _errno(e)
                if errno == _ER_OBJECT_NOT_FOUND_OR_UNAUTHORIZED:
                    raise StateLoadError(
                        f"Snowflake stage '@{self._stage}' does not exist, or the role "
                        f"has no access to it (create it first, and grant USAGE on its "
                        f"database and schema and READ on the stage): {e}"
                    ) from e
                if errno == _ER_INSUFFICIENT_PRIVILEGES:
                    raise StateLoadError(
                        f"Permission denied reading {uri}. Ensure the role has USAGE on "
                        f"the database and schema and READ on the stage: {e}"
                    ) from e
                if errno == _ER_FAILED_TO_CONNECT:
                    raise StateLoadError(f"{_LOGIN_HINT}. Details: {e}") from e
                raise StateLoadError(f"Failed to load state from {uri}: {e}") from e
            except Exception as e:
                raise StateLoadError(f"Failed to load state from {uri}: {e}") from e
        finally:
            _close(conn)

        try:
            data = json.loads(raw)
        except json.JSONDecodeError as e:
            raise StateLoadError(f"State file at {uri} is not valid JSON: {e}") from e

        try:
            state = StateApiModel.model_validate(data)
        except (ValidationError, ValueError) as e:
            raise StateLoadError(f"State file at {uri} failed validation: {e}") from e

        log_state_loaded("snowflake_stage", state)
        return state

    def save(self, state: StateApiModel) -> None:
        uri = self._uri

        try:
            conn = self._connect()
        except SnowflakeError as e:
            if _errno(e) == _ER_FAILED_TO_CONNECT:
                raise StateSaveError(f"{_LOGIN_HINT}. Details: {e}") from e
            raise StateSaveError(
                f"Failed to connect to Snowflake for {uri}: {e}"
            ) from e
        except Exception as e:
            raise StateSaveError(
                f"Failed to initialize Snowflake client for {uri}: {e}"
            ) from e

        payload = state.model_dump_json(exclude_none=True).encode("utf-8")
        # PUT's target is a directory; the object name is taken from the source
        # file's basename (only the basename of a `file_stream` source is used).
        # Naming the source after the URI's file name puts the object exactly at
        # `key`. The stage is addressed without a trailing slash when the file is
        # at the stage root.
        target = (
            f"{self._stage_ref}/{self._directory}/"
            if self._directory
            else self._stage_ref
        )
        put = (
            f"PUT file:///{self._file_name} {target} OVERWRITE=TRUE AUTO_COMPRESS=FALSE"
        )
        try:
            try:
                conn.cursor().execute(put, file_stream=io.BytesIO(payload))
            except SnowflakeError as e:
                errno = _errno(e)
                if errno == _ER_OBJECT_NOT_FOUND_OR_UNAUTHORIZED:
                    raise StateSaveError(
                        f"Snowflake stage '@{self._stage}' does not exist, or the role "
                        f"has no access to it (create it first, and grant USAGE on its "
                        f"database and schema and WRITE on the stage): {e}"
                    ) from e
                if errno == _ER_INSUFFICIENT_PRIVILEGES:
                    raise StateSaveError(
                        f"Permission denied writing {uri}. Ensure the role has USAGE on "
                        f"the database and schema and WRITE on the stage: {e}"
                    ) from e
                if errno == _ER_FAILED_TO_CONNECT:
                    raise StateSaveError(f"{_LOGIN_HINT}. Details: {e}") from e
                raise StateSaveError(f"Failed to save state to {uri}: {e}") from e
            except Exception as e:
                raise StateSaveError(f"Failed to save state to {uri}: {e}") from e
        finally:
            _close(conn)

        log_state_saved("snowflake_stage")


def _close(conn: Any) -> None:
    try:
        conn.close()
    except Exception as e:
        log_info(f"Ignoring error while closing Snowflake connection: {e}")
