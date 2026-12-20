import json
import random
import time
from typing import Any

from google.api_core.exceptions import Forbidden, NotFound, Unauthorized
from google.auth.exceptions import DefaultCredentialsError, RefreshError
from google.cloud import bigquery
from pydantic import ValidationError

from ..logger import log_info
from ..models import StateApiModel
from ..state_errors import StateLoadError, StateSaveError
from .logging import log_state_loaded, log_state_saved

_SERIALIZE_ERROR = "could not serialize access"
_MAX_ATTEMPTS = 5
_BASE_DELAY_SECONDS = 1.0

_CREDENTIALS_HELP = (
    "BigQuery credentials not found or invalid. Configure Application Default "
    "Credentials (e.g. `gcloud auth application-default login` or set "
    "GOOGLE_APPLICATION_CREDENTIALS)."
)

_CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS {table} (
  asset_external_id STRING NOT NULL,
  item JSON NOT NULL,
  updated_at TIMESTAMP NOT NULL
)
"""

_SELECT_SQL = "SELECT asset_external_id, item FROM {table}"

_MERGE_SQL = """
MERGE {table} AS t
USING (
  SELECT r.asset_external_id AS asset_external_id, PARSE_JSON(r.item) AS item
  FROM UNNEST(@rows) AS r
) AS s
ON t.asset_external_id = s.asset_external_id
WHEN MATCHED THEN
  UPDATE SET item = s.item, updated_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN
  INSERT (asset_external_id, item, updated_at)
  VALUES (s.asset_external_id, s.item, CURRENT_TIMESTAMP())
"""


class BigQueryTableStateBackend:
    # save_state sends upserting backends only this run's updates; the MERGE then
    # touches only those rows, so it can't revert a concurrent run's writes.
    upserts = True

    def __init__(self, project: str, dataset: str, table: str) -> None:
        self._project = project
        self._dataset = dataset
        self._table = table

    @property
    def _uri(self) -> str:
        return f"bigquery://{self._project}.{self._dataset}.{self._table}"

    @property
    def _quoted_table(self) -> str:
        # Parts are validated by parse_bigquery_uri to contain no backticks.
        return f"`{self._project}.{self._dataset}.{self._table}`"

    def _dataset_location(self, client: bigquery.Client) -> str | None:
        # Jobs must run where the dataset lives, or BigQuery reports the table
        # as missing. Also doubles as the "dataset exists" check.
        return client.get_dataset(f"{self._project}.{self._dataset}").location

    def load(self) -> StateApiModel:
        uri = self._uri
        try:
            client = bigquery.Client(project=self._project)
        except DefaultCredentialsError as e:
            raise StateLoadError(f"{_CREDENTIALS_HELP} Details: {e}") from e
        except Exception as e:
            raise StateLoadError(
                f"Failed to initialize BigQuery client for {uri}: {e}"
            ) from e

        try:
            location = self._dataset_location(client)
        except NotFound as e:
            raise StateLoadError(
                f"BigQuery dataset '{self._project}.{self._dataset}' does not "
                f"exist: {e}"
            ) from e
        except RefreshError as e:
            raise StateLoadError(f"{_CREDENTIALS_HELP} Details: {e}") from e
        except (Forbidden, Unauthorized) as e:
            raise StateLoadError(_permission_message("reading", uri, e)) from e
        except Exception as e:
            raise StateLoadError(f"Failed to load state from {uri}: {e}") from e

        try:
            job = client.query(
                _SELECT_SQL.format(table=self._quoted_table), location=location
            )
            rows = [(row["asset_external_id"], row["item"]) for row in job.result()]
        except NotFound:
            log_info(f"No state table at {uri}; starting with empty state.")
            return StateApiModel(state={})
        except RefreshError as e:
            raise StateLoadError(f"{_CREDENTIALS_HELP} Details: {e}") from e
        except (Forbidden, Unauthorized) as e:
            raise StateLoadError(_permission_message("reading", uri, e)) from e
        except Exception as e:
            raise StateLoadError(f"Failed to load state from {uri}: {e}") from e

        try:
            items = {
                asset_id: json.loads(item) if isinstance(item, str) else item
                for asset_id, item in rows
            }
        except json.JSONDecodeError as e:
            raise StateLoadError(
                f"State table {uri} holds an item that is not valid JSON: {e}"
            ) from e

        try:
            state = StateApiModel.model_validate({"state": items})
        except (ValidationError, ValueError) as e:
            raise StateLoadError(f"State table {uri} failed validation: {e}") from e

        log_state_loaded("bigquery", state)
        return state

    def save(self, state: StateApiModel) -> None:
        uri = self._uri
        try:
            client = bigquery.Client(project=self._project)
        except DefaultCredentialsError as e:
            raise StateSaveError(f"{_CREDENTIALS_HELP} Details: {e}") from e
        except Exception as e:
            raise StateSaveError(
                f"Failed to initialize BigQuery client for {uri}: {e}"
            ) from e

        table = self._quoted_table
        try:
            location = self._dataset_location(client)
            client.query(
                _CREATE_TABLE_SQL.format(table=table), location=location
            ).result()
            if state.state:
                self._merge(client, state, location)
        except NotFound as e:
            raise StateSaveError(
                f"BigQuery dataset '{self._project}.{self._dataset}' does not "
                f"exist: {e}"
            ) from e
        except RefreshError as e:
            raise StateSaveError(f"{_CREDENTIALS_HELP} Details: {e}") from e
        except (Forbidden, Unauthorized) as e:
            raise StateSaveError(_permission_message("writing", uri, e)) from e
        except Exception as e:
            raise StateSaveError(f"Failed to save state to {uri}: {e}") from e

        log_state_saved("bigquery")

    def _merge(
        self, client: bigquery.Client, state: StateApiModel, location: str | None
    ) -> None:
        rows = [
            bigquery.StructQueryParameter(
                None,
                bigquery.ScalarQueryParameter("asset_external_id", "STRING", asset_id),
                bigquery.ScalarQueryParameter(
                    "item", "STRING", item.model_dump_json(exclude_none=True)
                ),
            )
            for asset_id, item in state.state.items()
        ]
        job_config = bigquery.QueryJobConfig(
            query_parameters=[bigquery.ArrayQueryParameter("rows", "STRUCT", rows)]
        )
        sql = _MERGE_SQL.format(table=self._quoted_table)
        for attempt in range(1, _MAX_ATTEMPTS + 1):
            try:
                client.query(sql, job_config=job_config, location=location).result()
                return
            except Exception as e:
                if _SERIALIZE_ERROR not in str(e).lower() or attempt == _MAX_ATTEMPTS:
                    raise
                delay = _BASE_DELAY_SECONDS * 2 ** (attempt - 1)
                time.sleep(delay + random.uniform(0, delay / 2))


def _permission_message(action: str, uri: str, err: Any) -> str:
    roles = (
        "roles/bigquery.dataViewer on the dataset and roles/bigquery.jobUser "
        "on the project"
        if action == "reading"
        else "roles/bigquery.dataEditor on the dataset and roles/bigquery.jobUser "
        "on the project"
    )
    return f"Permission denied {action} {uri}. Ensure the identity has {roles}: {err}"
