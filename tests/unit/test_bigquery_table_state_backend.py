import json
from datetime import UTC, datetime
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from google.api_core.exceptions import BadRequest, Forbidden, NotFound
from google.auth.exceptions import DefaultCredentialsError, RefreshError

from src.orchestra_dbt.config import OrchestraDbtSettings
from src.orchestra_dbt.models import StateApiModel, StateItem
from src.orchestra_dbt.state import save_state
from src.orchestra_dbt.state_backends import bigquery_table
from src.orchestra_dbt.state_backends.bigquery_table import (
    BigQueryTableStateBackend,
)
from src.orchestra_dbt.state_backends.factory import (
    resolve_state_backend_config,
    resolved_state_backend,
)
from src.orchestra_dbt.state_errors import StateLoadError, StateSaveError
from src.orchestra_dbt.state_types import StateBackendKind, parse_bigquery_uri

URI = "bigquery://my-proj.my_ds.dbt_state"


def _item(checksum: str = "abc") -> StateItem:
    return StateItem(
        last_updated=datetime(2025, 1, 1, tzinfo=UTC),
        checksum=checksum,
        sources={"src": datetime(2025, 1, 1, tzinfo=UTC)},
    )


def _backend() -> BigQueryTableStateBackend:
    return BigQueryTableStateBackend("my-proj", "my_ds", "dbt_state")


class FakeBigQuery:
    """In-memory stand-in for bigquery.Client covering the SQL this backend runs."""

    def __init__(self, *, dataset_exists: bool = True, table_exists: bool = True):
        self.dataset_exists = dataset_exists
        self.table_exists = table_exists
        self.rows: dict[str, str] = {}
        self.queries: list[tuple[str, Any, Any]] = []
        self.merge_errors: list[Exception] = []
        self.location = "EU"

    def get_dataset(self, ref: str) -> MagicMock:
        if not self.dataset_exists:
            raise NotFound("dataset gone")
        return MagicMock(location=self.location)

    def query(self, sql: str, job_config=None, location=None) -> MagicMock:
        self.queries.append((sql, job_config, location))
        job = MagicMock()
        if sql.lstrip().startswith("CREATE TABLE"):
            self.table_exists = True
        elif sql.lstrip().startswith("MERGE"):
            if self.merge_errors:
                job.result.side_effect = self.merge_errors.pop(0)
                return job
            for param in job_config.query_parameters[0].values:  # pyright: ignore[reportOptionalMemberAccess]
                p = param.struct_values
                self.rows[p["asset_external_id"]] = p["item"]
        elif sql.lstrip().startswith("SELECT"):
            if not self.table_exists:
                job.result.side_effect = NotFound("table gone")
            else:
                job.result.return_value = [
                    {"asset_external_id": k, "item": v} for k, v in self.rows.items()
                ]
        return job


@pytest.fixture
def fake():
    client = FakeBigQuery()
    with patch.object(bigquery_table.bigquery, "Client", return_value=client):
        yield client


@pytest.fixture(autouse=True)
def no_sleep():
    with patch.object(bigquery_table.time, "sleep") as sleep:
        yield sleep


def test_parse_uri_ok() -> None:
    assert parse_bigquery_uri("BigQuery://my-proj.ds.t") == ("my-proj", "ds", "t")


@pytest.mark.parametrize(
    "uri",
    [
        "gs://a.b.c",
        "bigquery://",
        "bigquery://proj.ds",
        "bigquery://p.d.t.x",
        "bigquery://p..t",
        "bigquery://p.d.t`; DROP",
        "bigquery://p.d-s.t",
        "",
    ],
)
def test_parse_uri_invalid(uri: str) -> None:
    with pytest.raises(ValueError):
        parse_bigquery_uri(uri)


def test_uri_routes_to_bigquery_backend(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("ORCHESTRA_API_KEY", raising=False)
    monkeypatch.setenv("ORCHESTRA_STATE_FILE", URI)

    cfg = resolve_state_backend_config(OrchestraDbtSettings())

    assert cfg.kind == StateBackendKind.BIGQUERY
    assert (cfg.bigquery_project, cfg.bigquery_dataset, cfg.bigquery_table) == (
        "my-proj",
        "my_ds",
        "dbt_state",
    )
    backend = resolved_state_backend(OrchestraDbtSettings())
    assert isinstance(backend, BigQueryTableStateBackend)
    assert backend.upserts is True


def test_load_missing_table_is_empty_state(fake: FakeBigQuery) -> None:
    fake.table_exists = False
    assert _backend().load().state == {}


def test_load_missing_dataset_raises(fake: FakeBigQuery) -> None:
    fake.dataset_exists = False
    with pytest.raises(StateLoadError, match="dataset 'my-proj.my_ds' does not exist"):
        _backend().load()


def test_round_trip_and_second_save_updates_row(fake: FakeBigQuery) -> None:
    backend = _backend()
    backend.save(StateApiModel(state={"a": _item("1"), "b": _item("2")}))
    backend.save(StateApiModel(state={"a": _item("3")}))

    state = backend.load().state

    assert {k: v.checksum for k, v in state.items()} == {"a": "3", "b": "2"}
    assert state["a"].sources == _item().sources


def test_save_creates_table_then_one_merge_in_dataset_location(
    fake: FakeBigQuery,
) -> None:
    fake.table_exists = False
    _backend().save(StateApiModel(state={"a": _item(), "b": _item()}))

    kinds = [q[0].lstrip().split()[0] for q in fake.queries]
    assert kinds == ["CREATE", "MERGE"]
    assert all(q[2] == "EU" for q in fake.queries)
    assert "`my-proj.my_ds.dbt_state`" in fake.queries[1][0]
    assert "DELETE" not in fake.queries[1][0]


def test_values_are_bound_as_parameters(fake: FakeBigQuery) -> None:
    evil = "x'); DROP TABLE t; --"
    _backend().save(StateApiModel(state={evil: _item()}))

    merge_sql, config, _ = fake.queries[-1]
    assert evil not in merge_sql
    assert "@rows" in merge_sql
    assert config.query_parameters[0].array_type == "STRUCT"
    assert json.loads(fake.rows[evil])["checksum"] == "abc"


def test_empty_save_creates_table_without_merge(fake: FakeBigQuery) -> None:
    _backend().save(StateApiModel(state={}))
    assert [q[0].lstrip().split()[0] for q in fake.queries] == ["CREATE"]


def test_merge_retries_serialization_errors(
    fake: FakeBigQuery, no_sleep: MagicMock
) -> None:
    err = BadRequest("Could not serialize access to table due to concurrent update")
    fake.merge_errors = [err, err]

    _backend().save(StateApiModel(state={"a": _item()}))

    assert "a" in fake.rows
    assert no_sleep.call_count == 2


def test_merge_gives_up_after_max_attempts(fake: FakeBigQuery) -> None:
    err = BadRequest("Could not serialize access to table")
    fake.merge_errors = [err] * 10

    with pytest.raises(StateSaveError, match="serialize access"):
        _backend().save(StateApiModel(state={"a": _item()}))

    assert len(fake.merge_errors) == 10 - bigquery_table._MAX_ATTEMPTS


def test_merge_does_not_retry_other_errors(fake: FakeBigQuery) -> None:
    fake.merge_errors = [BadRequest("syntax error")]
    with pytest.raises(StateSaveError):
        _backend().save(StateApiModel(state={"a": _item()}))
    assert fake.merge_errors == []


def test_save_missing_dataset_raises(fake: FakeBigQuery) -> None:
    fake.dataset_exists = False
    with pytest.raises(StateSaveError, match="does not exist"):
        _backend().save(StateApiModel(state={"a": _item()}))


@pytest.mark.parametrize(
    "method, error",
    [("load", StateLoadError), ("save", StateSaveError)],
)
def test_credentials_not_found(method: str, error: type[Exception]) -> None:
    with (
        patch.object(
            bigquery_table.bigquery,
            "Client",
            side_effect=DefaultCredentialsError("no creds"),
        ),
        pytest.raises(error, match="gcloud auth application-default login"),
    ):
        args = (StateApiModel(state={}),) if method == "save" else ()
        getattr(_backend(), method)(*args)


@pytest.mark.parametrize(
    "method, error",
    [("load", StateLoadError), ("save", StateSaveError)],
)
def test_client_setup_error_is_wrapped(method: str, error: type[Exception]) -> None:
    with (
        patch.object(
            bigquery_table.bigquery, "Client", side_effect=ValueError("bad config")
        ),
        pytest.raises(error, match="initialize BigQuery client"),
    ):
        args = (StateApiModel(state={}),) if method == "save" else ()
        getattr(_backend(), method)(*args)


def test_expired_credentials_on_load(fake: FakeBigQuery) -> None:
    fake.get_dataset = MagicMock(side_effect=RefreshError("expired"))  # type: ignore[method-assign]
    with pytest.raises(StateLoadError, match="gcloud auth application-default login"):
        _backend().load()


def test_load_permission_denied(fake: FakeBigQuery) -> None:
    fake.get_dataset = MagicMock(side_effect=Forbidden("no"))  # type: ignore[method-assign]
    with pytest.raises(StateLoadError, match="bigquery.dataViewer"):
        _backend().load()


def test_save_permission_denied(fake: FakeBigQuery) -> None:
    fake.merge_errors = [Forbidden("no")]
    with pytest.raises(StateSaveError, match="bigquery.dataEditor"):
        _backend().save(StateApiModel(state={"a": _item()}))


def test_load_invalid_item_raises(fake: FakeBigQuery) -> None:
    fake.rows["a"] = "not json"
    with pytest.raises(StateLoadError, match=URI):
        _backend().load()
    fake.rows["a"] = json.dumps({"checksum": "x"})
    with pytest.raises(StateLoadError, match="failed validation"):
        _backend().load()


def test_load_accepts_already_parsed_json(fake: FakeBigQuery) -> None:
    fake.rows["a"] = json.loads(_item().model_dump_json())  # type: ignore[assignment]
    assert _backend().load().state["a"].checksum == "abc"


def test_save_state_sends_only_updates_to_upserting_backend(
    monkeypatch: pytest.MonkeyPatch, fake: FakeBigQuery, tmp_path
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("ORCHESTRA_API_KEY", raising=False)
    monkeypatch.setenv("ORCHESTRA_STATE_FILE", URI)
    fake.rows["other"] = _item("keep").model_dump_json()
    state = StateApiModel(state={"a": _item("new"), "b": _item("untouched")})

    save_state(state, {"a"}, OrchestraDbtSettings())

    assert set(fake.rows) == {"other", "a"}
    # No load/merge-onto round trip: just CREATE + one MERGE.
    assert [q[0].lstrip().split()[0] for q in fake.queries] == ["CREATE", "MERGE"]
