import io
import json

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound, PermissionDenied, Unauthenticated
from pydantic import ValidationError

from ..logger import log_info
from ..models import StateApiModel
from ..state_errors import StateLoadError, StateSaveError
from .logging import log_state_loaded, log_state_saved

_LOGIN_HINT = (
    "Configure Databricks authentication (e.g. set DATABRICKS_HOST and "
    "DATABRICKS_TOKEN, or run `databricks auth login`)."
)


class DatabricksVolumeStateBackend:
    def __init__(self, path: str) -> None:
        # Absolute Files API path: /Volumes/<catalog>/<schema>/<volume>/<file path>
        self._path = path

    @property
    def _uri(self) -> str:
        return f"dbfs:{self._path}"

    @property
    def _volume_full_name(self) -> str:
        catalog, schema, volume = self._path.split("/")[2:5]
        return f"{catalog}.{schema}.{volume}"

    def load(self) -> StateApiModel:
        uri = self._uri

        try:
            client = WorkspaceClient()
        except Exception as e:
            raise StateLoadError(
                f"Failed to initialize Databricks client for {uri}. "
                f"{_LOGIN_HINT} Details: {e}"
            ) from e

        try:
            response = client.files.download(self._path)
            if response.contents is None:
                raise ValueError("Databricks returned an empty response body")
            try:
                raw = response.contents.read().decode("utf-8")
            finally:
                response.contents.close()
        except NotFound:
            # Missing file (first run) and missing volume both return 404, so
            # check the volume before treating this as an empty-state case.
            try:
                client.volumes.read(self._volume_full_name)
            except NotFound as volume_err:
                raise StateLoadError(
                    f"Databricks volume '{self._volume_full_name}' does not exist "
                    f"(from {uri}): {volume_err}"
                ) from volume_err
            except Unauthenticated as e:
                raise StateLoadError(
                    f"Databricks credentials not found or invalid while reading "
                    f"{uri}. {_LOGIN_HINT} Details: {e}"
                ) from e
            except PermissionDenied as e:
                raise StateLoadError(
                    f"Permission denied reading {uri}. Ensure the identity has "
                    f"USE CATALOG, USE SCHEMA and READ VOLUME on "
                    f"'{self._volume_full_name}': {e}"
                ) from e
            except Exception as e:
                raise StateLoadError(f"Failed to load state from {uri}: {e}") from e
            log_info(f"No state file at {uri}; starting with empty state.")
            return StateApiModel(state={})
        except Unauthenticated as e:
            raise StateLoadError(
                f"Databricks credentials not found or invalid while reading {uri}. "
                f"{_LOGIN_HINT} Details: {e}"
            ) from e
        except PermissionDenied as e:
            raise StateLoadError(
                f"Permission denied reading {uri}. Ensure the identity has "
                f"USE CATALOG, USE SCHEMA and READ VOLUME on "
                f"'{self._volume_full_name}': {e}"
            ) from e
        except Exception as e:
            raise StateLoadError(f"Failed to load state from {uri}: {e}") from e

        try:
            data = json.loads(raw)
        except json.JSONDecodeError as e:
            raise StateLoadError(f"State file at {uri} is not valid JSON: {e}") from e

        try:
            state = StateApiModel.model_validate(data)
        except (ValidationError, ValueError) as e:
            raise StateLoadError(f"State file at {uri} failed validation: {e}") from e

        log_state_loaded("databricks_volume", state)
        return state

    def save(self, state: StateApiModel) -> None:
        uri = self._uri

        try:
            client = WorkspaceClient()
        except Exception as e:
            raise StateSaveError(
                f"Failed to initialize Databricks client for {uri}. "
                f"{_LOGIN_HINT} Details: {e}"
            ) from e

        payload = state.model_dump_json(exclude_none=True).encode("utf-8")
        try:
            client.files.upload(self._path, io.BytesIO(payload), overwrite=True)
        except Unauthenticated as e:
            raise StateSaveError(
                f"Databricks credentials not found or invalid while writing {uri}. "
                f"{_LOGIN_HINT} Details: {e}"
            ) from e
        except PermissionDenied as e:
            raise StateSaveError(
                f"Permission denied writing {uri}. Ensure the identity has "
                f"USE CATALOG, USE SCHEMA and WRITE VOLUME on "
                f"'{self._volume_full_name}': {e}"
            ) from e
        except NotFound as e:
            raise StateSaveError(
                f"Databricks volume '{self._volume_full_name}' does not exist "
                f"(from {uri}): {e}"
            ) from e
        except Exception as e:
            raise StateSaveError(f"Failed to save state to {uri}: {e}") from e

        log_state_saved("databricks_volume")
