from datetime import UTC, datetime
from hashlib import sha256
from unittest.mock import MagicMock, patch

import boto3
import httpx
import pytest
from cloud_storage_mocker import Mount
from cloud_storage_mocker import patch as gcs_patch
from moto import mock_aws
from pytest_httpx import HTTPXMock

import src.orchestra_dbt.dag as dag_module
import src.orchestra_dbt.state as state_module
from src.orchestra_dbt.config import OrchestraDbtSettings
from src.orchestra_dbt.dag import construct_dag
from src.orchestra_dbt.models import (
    Edge,
    Freshness,
    FreshnessConfig,
    MaterialisationNode,
    ParsedDag,
    SourceFreshness,
    SourceNode,
    StateApiModel,
    StateItem,
)
from src.orchestra_dbt.state import (
    StateLoadError,
    StateSaveError,
    _load_run_results,
    load_state,
    migrate_stored_checksums,
    save_state,
    update_state,
)

_SETTINGS = OrchestraDbtSettings(orchestra_env="dev")


@pytest.fixture(autouse=True)
def no_retry_waits(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr("time.sleep", lambda _seconds: None)


class TestLoadState:
    @pytest.mark.parametrize(
        "integration_account_id, expected_state_len",
        [(None, 3), ("a", 1), ("b", 1)],
    )
    def test_load_state_success(
        self,
        httpx_mock: HTTPXMock,
        integration_account_id: str | None,
        expected_state_len: int,
    ):
        httpx_mock.add_response(
            url="https://dev.getorchestra.io/api/engine/public/state/DBT_CORE",
            match_headers={
                "Accept": "application/json",
                "Authorization": "Bearer test-api-key",
            },
            json={
                "state": {
                    "a.model.test": {
                        "checksum": "123",
                        "last_updated": "2024-01-01T12:00:00Z",
                        "sources": {
                            "source.test": "2024-01-01T11:00:00Z",
                        },
                    },
                    "b.model.test": {
                        "checksum": "123",
                        "last_updated": "2024-01-01T12:00:00Z",
                        "sources": {
                            "source.test": "2024-01-01T11:00:00Z",
                        },
                    },
                    "model.test": {
                        "checksum": "123",
                        "last_updated": "2024-01-01T12:00:00Z",
                        "sources": {
                            "source.test": "2024-01-01T11:00:00Z",
                        },
                    },
                }
            },
        )

        loaded_state = load_state(
            OrchestraDbtSettings(
                orchestra_env="dev",
                local_run=False,
                integration_account_id=integration_account_id,
            )
        )
        assert len(loaded_state.state) == expected_state_len
        assert next(iter(loaded_state.state.values())) == StateItem(
            last_updated=datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC),
            checksum="123",
            sources={
                "source.test": datetime(2024, 1, 1, 11, 0, 0, tzinfo=UTC),
            },
        )

    def test_load_state_http_error(self, httpx_mock: HTTPXMock):
        httpx_mock.add_response(
            url="https://dev.getorchestra.io/api/engine/public/state/DBT_CORE",
            match_headers={
                "Accept": "application/json",
                "Authorization": "Bearer test-api-key",
            },
            status_code=400,
        )
        with pytest.raises(StateLoadError):
            load_state(_SETTINGS)

    def test_load_state_validation_error(self, httpx_mock: HTTPXMock):
        httpx_mock.add_response(
            url="https://dev.getorchestra.io/api/engine/public/state/DBT_CORE",
            match_headers={
                "Accept": "application/json",
                "Authorization": "Bearer test-api-key",
            },
            json={"invalid": "data"},
        )
        with pytest.raises(StateLoadError):
            load_state(_SETTINGS)

    def test_load_state_request_error(self, httpx_mock: HTTPXMock):
        httpx_mock.add_exception(
            httpx.ConnectError("Connection failed"),
            method="GET",
            url="https://dev.getorchestra.io/api/engine/public/state/DBT_CORE",
            match_headers={
                "Accept": "application/json",
                "Authorization": "Bearer test-api-key",
            },
        )
        with pytest.raises(StateLoadError):
            load_state(_SETTINGS)


_ONE_NODE_STATE = StateApiModel(
    state={
        "model.test": StateItem(
            last_updated=datetime(2024, 1, 1, 14, 0, 0, tzinfo=UTC),
            checksum="123",
            sources={},
        )
    }
)


class TestSaveState:
    def test_save_state_success(self, httpx_mock: HTTPXMock):
        httpx_mock.add_response(
            method="PATCH",
            url="https://dev.getorchestra.io/api/engine/public/state/DBT_CORE",
            match_headers={
                "Authorization": "Bearer test-api-key",
                "Content-Type": "application/json",
            },
            match_json={
                "state": {
                    "model.test": {
                        "last_updated": "2024-01-01T14:00:00Z",
                        "checksum": "123",
                        "sources": {
                            "source.test": "2024-01-01T11:00:00Z",
                        },
                    },
                    "model.new": {
                        "last_updated": "2024-01-01T14:00:00Z",
                        "checksum": "456",
                        "sources": {
                            "source.test": "2024-01-01T11:00:00Z",
                        },
                    },
                }
            },
        )
        assert (
            save_state(
                state=StateApiModel(
                    state={
                        "model.test": StateItem(
                            last_updated=datetime(2024, 1, 1, 14, 0, 0, tzinfo=UTC),
                            checksum="123",
                            sources={
                                "source.test": datetime(
                                    2024, 1, 1, 11, 0, 0, tzinfo=UTC
                                ),
                            },
                        ),
                        "model.new": StateItem(
                            last_updated=datetime(2024, 1, 1, 14, 0, 0, tzinfo=UTC),
                            checksum="456",
                            sources={
                                "source.test": datetime(
                                    2024, 1, 1, 11, 0, 0, tzinfo=UTC
                                ),
                            },
                        ),
                        "model.not_run": StateItem(
                            last_updated=datetime(2024, 1, 1, 9, 0, 0, tzinfo=UTC),
                            checksum="789",
                            sources={},
                        ),
                    }
                ),
                updated_asset_external_ids={"model.test", "model.new"},
                settings=_SETTINGS,
            )
            is None
        )
        assert [request.method for request in httpx_mock.get_requests()] == ["PATCH"]

    def test_save_state_http_error(self, httpx_mock: HTTPXMock):
        httpx_mock.add_response(
            method="PATCH",
            url="https://dev.getorchestra.io/api/engine/public/state/DBT_CORE",
            match_headers={
                "Content-Type": "application/json",
                "Authorization": "Bearer test-api-key",
            },
            status_code=500,
            is_reusable=True,
        )
        assert (
            save_state(
                state=_ONE_NODE_STATE,
                updated_asset_external_ids={"model.test"},
                settings=_SETTINGS,
            )
            is None
        )

    def test_save_state_timeout(self, httpx_mock: HTTPXMock):
        httpx_mock.add_exception(
            httpx.TimeoutException("Request timed out"),
            method="PATCH",
            url="https://dev.getorchestra.io/api/engine/public/state/DBT_CORE",
            match_headers={
                "Content-Type": "application/json",
                "Authorization": "Bearer test-api-key",
            },
            is_reusable=True,
        )
        assert (
            save_state(
                state=_ONE_NODE_STATE,
                updated_asset_external_ids={"model.test"},
                settings=_SETTINGS,
            )
            is None
        )

    def test_save_state_without_updates_makes_no_request(self, httpx_mock: HTTPXMock):
        save_state(
            state=_ONE_NODE_STATE, updated_asset_external_ids=set(), settings=_SETTINGS
        )
        assert httpx_mock.get_requests() == []


class TestUpdateState:
    @pytest.fixture(autouse=True)
    def clear_lru_cache_run_results(self):
        yield
        _load_run_results.cache_clear()

    @patch("src.orchestra_dbt.state.load_json")
    def test_update_state_with_model_and_run_results(self, mock_load_json, tmp_path):
        """Test updating state with a model node that has successful run results."""
        mock_load_json.return_value = {
            "results": [
                {
                    "unique_id": "model.test_project.model_a",
                    "status": "success",
                    "timing": [
                        {"name": "compile", "started_at": "2024-01-01T10:00:00Z"},
                        {"name": "execute", "completed_at": "2024-01-01T12:00:00Z"},
                    ],
                }
            ]
        }

        state = StateApiModel(state={})
        parsed_dag = ParsedDag(
            nodes={
                "model.test_project.model_a": MaterialisationNode(
                    asset_external_id="model.test_project.model_a",
                    checksum="abc123",
                    freshness=Freshness.CLEAN,
                    dbt_path="models/model_a.sql",
                    file_path="models/model_a.sql",
                    reason="Node not seen before",
                    sources={},
                    freshness_config=FreshnessConfig(),
                )
            },
            edges=[],
        )
        source_freshness = SourceFreshness(sources={})

        update_state(state, parsed_dag, source_freshness, tmp_path)

        assert "model.test_project.model_a" in state.state
        assert state.state["model.test_project.model_a"].checksum == "abc123"
        assert state.state["model.test_project.model_a"].last_updated == datetime(
            2024, 1, 1, 12, 0, 0, tzinfo=UTC
        )
        assert state.state["model.test_project.model_a"].sources == {}

    @patch("src.orchestra_dbt.state.load_json")
    def test_update_state_with_source_parents(self, mock_load_json, tmp_path):
        """Test updating state with a model that has source parents."""
        mock_load_json.return_value = {
            "results": [
                {
                    "unique_id": "model.test_project.model_a",
                    "status": "success",
                    "timing": [
                        {"name": "compile", "started_at": "2024-01-01T10:00:00Z"},
                        {"name": "execute", "completed_at": "2024-01-01T12:00:00Z"},
                    ],
                }
            ]
        }

        state = StateApiModel(state={})
        parsed_dag = ParsedDag(
            nodes={
                "source.test_db.test_schema.test_table": SourceNode(),
                "model.test_project.model_a": MaterialisationNode(
                    asset_external_id="model.test_project.model_a",
                    checksum="abc123",
                    freshness=Freshness.CLEAN,
                    dbt_path="models/model_a.sql",
                    file_path="models/model_a.sql",
                    reason="Node not seen before",
                    sources={},
                    freshness_config=FreshnessConfig(),
                ),
            },
            edges=[
                Edge(
                    from_="source.test_db.test_schema.test_table",
                    to_="model.test_project.model_a",
                )
            ],
        )
        source_freshness = SourceFreshness(
            sources={
                "source.test_db.test_schema.test_table": datetime(
                    2024, 1, 1, 11, 0, 0, tzinfo=UTC
                )
            }
        )

        update_state(state, parsed_dag, source_freshness, tmp_path)

        assert "model.test_project.model_a" in state.state
        assert state.state["model.test_project.model_a"].sources == {
            "source.test_db.test_schema.test_table": datetime(
                2024, 1, 1, 11, 0, 0, tzinfo=UTC
            )
        }

    @patch("src.orchestra_dbt.state.load_json")
    def test_update_state_skips_model_without_run_results(
        self, mock_load_json, tmp_path
    ):
        """Test that models without run results are skipped."""
        mock_load_json.return_value = {"results": []}

        state = StateApiModel(state={})
        parsed_dag = ParsedDag(
            nodes={
                "model.test_project.model_a": MaterialisationNode(
                    asset_external_id="integration_account_id.model.test_project.model_a",
                    checksum="abc123",
                    freshness=Freshness.CLEAN,
                    dbt_path="models/model_a.sql",
                    file_path="models/model_a.sql",
                    reason="Node not seen before",
                    sources={},
                    freshness_config=FreshnessConfig(),
                )
            },
            edges=[],
        )
        source_freshness = SourceFreshness(sources={})

        update_state(state, parsed_dag, source_freshness, tmp_path)

        assert state.state == {}

    @patch("src.orchestra_dbt.state.load_json")
    def test_update_state_skips_model_with_failed_status(
        self, mock_load_json, tmp_path
    ):
        """Test that models with failed status are skipped."""
        mock_load_json.return_value = {
            "results": [
                {
                    "unique_id": "model.test_project.model_a",
                    "status": "error",
                    "timing": [
                        {"name": "compile", "started_at": "2024-01-01T10:00:00Z"},
                        {"name": "execute", "completed_at": "2024-01-01T12:00:00Z"},
                    ],
                }
            ]
        }

        state = StateApiModel(state={})
        parsed_dag = ParsedDag(
            nodes={
                "model.test_project.model_a": MaterialisationNode(
                    asset_external_id="integration_account_id.model.test_project.model_a",
                    checksum="abc123",
                    freshness=Freshness.CLEAN,
                    dbt_path="models/model_a.sql",
                    file_path="models/model_a.sql",
                    reason="Node not seen before",
                    sources={},
                    freshness_config=FreshnessConfig(),
                )
            },
            edges=[],
        )
        source_freshness = SourceFreshness(sources={})

        update_state(state, parsed_dag, source_freshness, tmp_path)

        assert state.state == {}

    @patch("src.orchestra_dbt.state.load_json")
    def test_update_state_skips_non_model_nodes(self, mock_load_json, tmp_path):
        """Test that non-model nodes (like sources) are skipped."""
        mock_load_json.return_value = {
            "results": [
                {
                    "unique_id": "source.test_db.test_schema.test_table",
                    "status": "success",
                    "timing": [
                        {"name": "compile", "started_at": "2024-01-01T10:00:00Z"},
                        {"name": "execute", "completed_at": "2024-01-01T12:00:00Z"},
                    ],
                }
            ]
        }

        state = StateApiModel(state={})
        parsed_dag = ParsedDag(
            nodes={
                "source.test_db.test_schema.test_table": SourceNode(),
            },
            edges=[],
        )
        source_freshness = SourceFreshness(sources={})

        update_state(state, parsed_dag, source_freshness, tmp_path)

        assert state.state == {}

    @patch("src.orchestra_dbt.state.load_json")
    def test_update_state_with_multiple_models(self, mock_load_json, tmp_path):
        """Test updating state with multiple model nodes."""
        mock_load_json.return_value = {
            "results": [
                {
                    "unique_id": "model.test_project.model_a",
                    "status": "success",
                    "timing": [
                        {"name": "compile", "started_at": "2024-01-01T10:00:00Z"},
                        {"name": "execute", "completed_at": "2024-01-01T12:00:00Z"},
                    ],
                },
                {
                    "unique_id": "model.test_project.model_b",
                    "status": "success",
                    "timing": [
                        {"name": "compile", "started_at": "2024-01-01T11:00:00Z"},
                        {"name": "execute", "completed_at": "2024-01-01T13:00:00Z"},
                    ],
                },
            ]
        }

        state = StateApiModel(state={})
        parsed_dag = ParsedDag(
            nodes={
                "model.test_project.model_a": MaterialisationNode(
                    asset_external_id="model.test_project.model_a",
                    checksum="abc123",
                    freshness=Freshness.CLEAN,
                    dbt_path="models/model_a.sql",
                    file_path="models/model_a.sql",
                    reason="Node not seen before",
                    sources={},
                    freshness_config=FreshnessConfig(),
                ),
                "model.test_project.model_b": MaterialisationNode(
                    asset_external_id="model.test_project.model_b",
                    checksum="def456",
                    freshness=Freshness.CLEAN,
                    dbt_path="models/model_b.sql",
                    file_path="models/model_b.sql",
                    sources={},
                    reason="Node not seen before",
                    freshness_config=FreshnessConfig(),
                ),
            },
            edges=[],
        )
        source_freshness = SourceFreshness(sources={})

        update_state(state, parsed_dag, source_freshness, tmp_path)

        assert len(state.state) == 2
        assert "model.test_project.model_a" in state.state
        assert "model.test_project.model_b" in state.state
        assert state.state["model.test_project.model_a"].checksum == "abc123"
        assert state.state["model.test_project.model_b"].checksum == "def456"

    @patch("src.orchestra_dbt.state.load_json")
    def test_update_state_with_multiple_source_parents(self, mock_load_json, tmp_path):
        """Test updating state with a model that has multiple source parents."""
        mock_load_json.return_value = {
            "results": [
                {
                    "unique_id": "model.test_project.model_a",
                    "status": "success",
                    "timing": [
                        {"name": "compile", "started_at": "2024-01-01T10:00:00Z"},
                        {"name": "execute", "completed_at": "2024-01-01T12:00:00Z"},
                    ],
                }
            ]
        }

        state = StateApiModel(state={})
        parsed_dag = ParsedDag(
            nodes={
                "source.test_db.test_schema.table1": SourceNode(),
                "source.test_db.test_schema.table2": SourceNode(),
                "model.test_project.model_a": MaterialisationNode(
                    asset_external_id="model.test_project.model_a",
                    checksum="abc123",
                    freshness=Freshness.CLEAN,
                    dbt_path="models/model_a.sql",
                    file_path="models/model_a.sql",
                    reason="Node not seen before",
                    sources={},
                    freshness_config=FreshnessConfig(),
                ),
            },
            edges=[
                Edge(
                    from_="source.test_db.test_schema.table1",
                    to_="model.test_project.model_a",
                ),
                Edge(
                    from_="source.test_db.test_schema.table2",
                    to_="model.test_project.model_a",
                ),
            ],
        )
        source_freshness = SourceFreshness(
            sources={
                "source.test_db.test_schema.table1": datetime(
                    2024, 1, 1, 11, 0, 0, tzinfo=UTC
                ),
                "source.test_db.test_schema.table2": datetime(
                    2024, 1, 1, 11, 30, 0, tzinfo=UTC
                ),
            }
        )

        update_state(state, parsed_dag, source_freshness, tmp_path)

        assert "model.test_project.model_a" in state.state
        assert len(state.state["model.test_project.model_a"].sources) == 2
        assert (
            "source.test_db.test_schema.table1"
            in state.state["model.test_project.model_a"].sources
        )
        assert (
            "source.test_db.test_schema.table2"
            in state.state["model.test_project.model_a"].sources
        )

    @patch("src.orchestra_dbt.state.load_json")
    def test_update_state_skips_source_not_in_freshness(self, mock_load_json, tmp_path):
        """Test that source parents not in source_freshness are skipped."""
        mock_load_json.return_value = {
            "results": [
                {
                    "unique_id": "model.test_project.model_a",
                    "status": "success",
                    "timing": [
                        {"name": "compile", "started_at": "2024-01-01T10:00:00Z"},
                        {"name": "execute", "completed_at": "2024-01-01T12:00:00Z"},
                    ],
                }
            ]
        }

        state = StateApiModel(state={})
        parsed_dag = ParsedDag(
            nodes={
                "source.test_db.test_schema.table1": SourceNode(),
                "source.test_db.test_schema.table2": SourceNode(),
                "model.test_project.model_a": MaterialisationNode(
                    asset_external_id="model.test_project.model_a",
                    checksum="abc123",
                    freshness=Freshness.CLEAN,
                    dbt_path="models/model_a.sql",
                    file_path="models/model_a.sql",
                    reason="Node not seen before",
                    sources={},
                    freshness_config=FreshnessConfig(),
                ),
            },
            edges=[
                Edge(
                    from_="source.test_db.test_schema.table1",
                    to_="model.test_project.model_a",
                ),
                Edge(
                    from_="source.test_db.test_schema.table2",
                    to_="model.test_project.model_a",
                ),
            ],
        )
        # Only table1 is in source_freshness
        source_freshness = SourceFreshness(
            sources={
                "source.test_db.test_schema.table1": datetime(
                    2024, 1, 1, 11, 0, 0, tzinfo=UTC
                )
            }
        )

        update_state(state, parsed_dag, source_freshness, tmp_path)

        assert "model.test_project.model_a" in state.state
        # Only table1 should be included since table2 is not in source_freshness
        assert len(state.state["model.test_project.model_a"].sources) == 1
        assert (
            "source.test_db.test_schema.table1"
            in state.state["model.test_project.model_a"].sources
        )
        assert (
            "source.test_db.test_schema.table2"
            not in state.state["model.test_project.model_a"].sources
        )

    @patch("src.orchestra_dbt.state.load_json")
    def test_update_state_overwrites_existing_state(self, mock_load_json, tmp_path):
        """Test that update_state overwrites existing state entries."""
        mock_load_json.return_value = {
            "results": [
                {
                    "unique_id": "model.test_project.model_a",
                    "status": "success",
                    "timing": [
                        {"name": "compile", "started_at": "2024-01-01T10:00:00Z"},
                        {"name": "execute", "completed_at": "2024-01-01T14:00:00Z"},
                    ],
                }
            ]
        }

        # Start with existing state
        state = StateApiModel(
            state={
                "model.test_project.model_a": StateItem(
                    last_updated=datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC),
                    checksum="old_checksum",
                    sources={},
                )
            }
        )
        parsed_dag = ParsedDag(
            nodes={
                "model.test_project.model_a": MaterialisationNode(
                    asset_external_id="model.test_project.model_a",
                    checksum="new_checksum",
                    freshness=Freshness.CLEAN,
                    dbt_path="models/model_a.sql",
                    file_path="models/model_a.sql",
                    reason="Node not seen before",
                    sources={},
                    freshness_config=FreshnessConfig(),
                )
            },
            edges=[],
        )
        source_freshness = SourceFreshness(sources={})

        update_state(state, parsed_dag, source_freshness, tmp_path)

        assert state.state["model.test_project.model_a"].checksum == "new_checksum"
        assert state.state["model.test_project.model_a"].last_updated == datetime(
            2024, 1, 1, 14, 0, 0, tzinfo=UTC
        )

    @patch("src.orchestra_dbt.state.load_json")
    def test_update_state_skips_model_parents(self, mock_load_json, tmp_path):
        """Test that model parents (not sources) are not included in sources dict."""
        mock_load_json.return_value = {
            "results": [
                {
                    "unique_id": "model.test_project.model_b",
                    "status": "success",
                    "timing": [
                        {"name": "compile", "started_at": "2024-01-01T10:00:00Z"},
                        {"name": "execute", "completed_at": "2024-01-01T12:00:00Z"},
                    ],
                }
            ]
        }

        state = StateApiModel(state={})
        parsed_dag = ParsedDag(
            nodes={
                "model.test_project.model_a": MaterialisationNode(
                    asset_external_id="model.test_project.model_a",
                    checksum="abc123",
                    freshness=Freshness.CLEAN,
                    dbt_path="models/model_a.sql",
                    file_path="models/model_a.sql",
                    reason="Node not seen before",
                    sources={},
                    freshness_config=FreshnessConfig(),
                ),
                "model.test_project.model_b": MaterialisationNode(
                    asset_external_id="model.test_project.model_b",
                    checksum="def456",
                    freshness=Freshness.CLEAN,
                    dbt_path="models/model_b.sql",
                    file_path="models/model_b.sql",
                    reason="Node not seen before",
                    sources={},
                    freshness_config=FreshnessConfig(),
                ),
            },
            edges=[
                Edge(
                    from_="model.test_project.model_a",
                    to_="model.test_project.model_b",
                )
            ],
        )
        source_freshness = SourceFreshness(sources={})

        update_state(state, parsed_dag, source_freshness, tmp_path)

        assert "model.test_project.model_b" in state.state
        # model_a is a parent but not a source, so it shouldn't be in sources dict
        assert state.state["model.test_project.model_b"].sources == {}

    @patch("src.orchestra_dbt.state.load_json")
    def test_update_state_handles_missing_timing(self, mock_load_json, tmp_path):
        """Test that models with missing timing data are skipped."""
        mock_load_json.return_value = {
            "results": [
                {
                    "unique_id": "model.test_project.model_a",
                    "status": "success",
                    # Missing timing field
                }
            ]
        }

        state = StateApiModel(state={})
        parsed_dag = ParsedDag(
            nodes={
                "model.test_project.model_a": MaterialisationNode(
                    asset_external_id="integration_account_id.model.test_project.model_a",
                    checksum="abc123",
                    freshness=Freshness.CLEAN,
                    dbt_path="models/model_a.sql",
                    file_path="models/model_a.sql",
                    reason="Node not seen before",
                    sources={},
                    freshness_config=FreshnessConfig(),
                )
            },
            edges=[],
        )
        source_freshness = SourceFreshness(sources={})

        update_state(state, parsed_dag, source_freshness, tmp_path)

        assert state.state == {}

    @patch("src.orchestra_dbt.state.load_json")
    def test_update_state_handles_empty_timing(self, mock_load_json, tmp_path):
        """Test that models with empty timing array are skipped."""
        mock_load_json.return_value = {
            "results": [
                {
                    "unique_id": "model.test_project.model_a",
                    "status": "success",
                    "timing": [],
                }
            ]
        }

        state = StateApiModel(state={})
        parsed_dag = ParsedDag(
            nodes={
                "model.test_project.model_a": MaterialisationNode(
                    asset_external_id="model.test_project.model_a",
                    checksum="abc123",
                    freshness=Freshness.CLEAN,
                    dbt_path="models/model_a.sql",
                    file_path="models/model_a.sql",
                    reason="Node not seen before",
                    sources={},
                    freshness_config=FreshnessConfig(),
                )
            },
            edges=[],
        )
        source_freshness = SourceFreshness(sources={})

        update_state(state, parsed_dag, source_freshness, tmp_path)

        assert state.state == {}


class TestLoadStateFile:
    def test_load_state_file_missing(self, monkeypatch: pytest.MonkeyPatch, tmp_path):
        monkeypatch.chdir(tmp_path)
        monkeypatch.delenv("ORCHESTRA_API_KEY", raising=False)
        monkeypatch.setenv("ORCHESTRA_STATE_FILE", str(tmp_path / "missing.json"))

        with pytest.raises(StateLoadError, match="State file not found"):
            load_state(_SETTINGS)

    def test_load_state_file_empty_state(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path
    ):
        p = tmp_path / "st.json"
        p.write_text('{"state": {}}', encoding="utf-8")
        monkeypatch.chdir(tmp_path)
        monkeypatch.delenv("ORCHESTRA_API_KEY", raising=False)
        monkeypatch.setenv("ORCHESTRA_STATE_FILE", str(p))

        assert load_state(_SETTINGS) == StateApiModel(state={})

    def test_load_state_file_invalid_json(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path
    ):
        p = tmp_path / "st.json"
        p.write_text("not json", encoding="utf-8")
        monkeypatch.chdir(tmp_path)
        monkeypatch.delenv("ORCHESTRA_API_KEY", raising=False)
        monkeypatch.setenv("ORCHESTRA_STATE_FILE", str(p))

        with pytest.raises(StateLoadError, match="not valid JSON"):
            load_state(_SETTINGS)


class TestSaveStateFile:
    def test_save_state_file_round_trip(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path
    ):
        p = tmp_path / "st.json"
        p.write_text('{"state": {}}', encoding="utf-8")
        monkeypatch.chdir(tmp_path)
        monkeypatch.delenv("ORCHESTRA_API_KEY", raising=False)
        monkeypatch.setenv("ORCHESTRA_STATE_FILE", str(p))
        state = StateApiModel(
            state={
                "model.test": StateItem(
                    last_updated=datetime(2024, 1, 1, 14, 0, 0, tzinfo=UTC),
                    checksum="123",
                    sources={"source.test": datetime(2024, 1, 1, 11, 0, 0, tzinfo=UTC)},
                )
            }
        )
        save_state(state, updated_asset_external_ids={"model.test"}, settings=_SETTINGS)
        loaded = load_state(_SETTINGS)
        assert loaded.state["model.test"].checksum == "123"


class TestSaveStateMerge:
    def test_only_merges_updated_entries_without_reverting_concurrent_writes(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path
    ):
        """A narrow run must not revert a concurrent run's update to another node.

        Simulates: this run loaded stale state (model_a only), then a concurrent
        run wrote model_b to the backend. Saving must merge our model_a update onto
        the latest state, leaving the concurrently-written model_b intact.
        """
        p = tmp_path / "st.json"
        p.write_text('{"state": {}}', encoding="utf-8")
        monkeypatch.chdir(tmp_path)
        monkeypatch.delenv("ORCHESTRA_API_KEY", raising=False)
        monkeypatch.setenv("ORCHESTRA_STATE_FILE", str(p))

        # State this run loaded at start: only model_a exists, with an old timestamp.
        in_memory = StateApiModel(
            state={
                "model.a": StateItem(
                    last_updated=datetime(2024, 1, 1, 10, 0, 0, tzinfo=UTC),
                    checksum="a-old",
                    sources={},
                )
            }
        )

        # A concurrent run has since written the backend: model_a advanced AND
        # model_b was created. This is the latest stored state.
        save_state(
            StateApiModel(
                state={
                    "model.a": StateItem(
                        last_updated=datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC),
                        checksum="a-concurrent",
                        sources={},
                    ),
                    "model.b": StateItem(
                        last_updated=datetime(2024, 1, 1, 12, 5, 0, tzinfo=UTC),
                        checksum="b-concurrent",
                        sources={},
                    ),
                }
            ),
            updated_asset_external_ids={"model.a", "model.b"},
            settings=_SETTINGS,
        )

        # This run only executed model_a, so it only updates model.a.
        in_memory.state["model.a"] = StateItem(
            last_updated=datetime(2024, 1, 1, 11, 0, 0, tzinfo=UTC),
            checksum="a-this-run",
            sources={},
        )
        save_state(
            state=in_memory, updated_asset_external_ids={"model.a"}, settings=_SETTINGS
        )

        merged = load_state(_SETTINGS)
        # Our model_a update wins for the key we ran...
        assert merged.state["model.a"].checksum == "a-this-run"
        # ...and the concurrently-written model_b is preserved, not reverted.
        assert "model.b" in merged.state
        assert merged.state["model.b"].checksum == "b-concurrent"

    def test_aborts_without_clobbering_when_latest_state_cannot_be_loaded(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path
    ):
        """A load failure at save time must abort, not overwrite good state.

        Merging onto an assumed-empty state would wipe every node this run did
        not touch, so save_state raises StateSaveError and leaves the stored
        state untouched.
        """
        p = tmp_path / "st.json"
        original = "{ this is not valid json"
        p.write_text(original, encoding="utf-8")
        monkeypatch.chdir(tmp_path)
        monkeypatch.delenv("ORCHESTRA_API_KEY", raising=False)
        monkeypatch.setenv("ORCHESTRA_STATE_FILE", str(p))

        state = StateApiModel(
            state={
                "model.a": StateItem(
                    last_updated=datetime(2024, 1, 1, 11, 0, 0, tzinfo=UTC),
                    checksum="a-this-run",
                    sources={},
                )
            }
        )
        with pytest.raises(StateSaveError):
            save_state(
                state=state, updated_asset_external_ids={"model.a"}, settings=_SETTINGS
            )

        # The unreadable state file is left exactly as it was, not overwritten.
        assert p.read_text(encoding="utf-8") == original

    def test_without_updates_leaves_state_untouched(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path
    ):
        p = tmp_path / "st.json"
        original = "{ this is not valid json"
        p.write_text(original, encoding="utf-8")
        monkeypatch.chdir(tmp_path)
        monkeypatch.delenv("ORCHESTRA_API_KEY", raising=False)
        monkeypatch.setenv("ORCHESTRA_STATE_FILE", str(p))

        save_state(
            state=_ONE_NODE_STATE, updated_asset_external_ids=set(), settings=_SETTINGS
        )

        assert p.read_text(encoding="utf-8") == original


class TestIntegrationAccountFilter:
    def _use_state_file(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path, keys: list[str]
    ):
        p = tmp_path / "st.json"
        p.write_text(
            StateApiModel(
                state={
                    k: StateItem(
                        last_updated=datetime(2024, 1, 1, tzinfo=UTC),
                        checksum="old",
                        sources={},
                    )
                    for k in keys
                }
            ).model_dump_json(),
            encoding="utf-8",
        )
        monkeypatch.chdir(tmp_path)
        monkeypatch.delenv("ORCHESTRA_API_KEY", raising=False)
        monkeypatch.setenv("ORCHESTRA_STATE_FILE", str(p))
        return p

    def test_local_run_with_account_id_keeps_node_id_entries(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path
    ):
        self._use_state_file(monkeypatch, tmp_path, ["model.a", "model.b"])
        settings = OrchestraDbtSettings(integration_account_id="acct-a", local_run=True)

        assert set(load_state(settings).state) == {"model.a", "model.b"}

    def test_save_keeps_other_accounts_entries_in_shared_file(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path
    ):
        p = self._use_state_file(
            monkeypatch, tmp_path, ["acct-a.model.a", "acct-b.model.b"]
        )
        settings = OrchestraDbtSettings(
            integration_account_id="acct-a", local_run=False
        )

        state = load_state(settings)
        assert set(state.state) == {"acct-a.model.a"}
        state.state["acct-a.model.a"] = StateItem(
            last_updated=datetime(2024, 1, 2, tzinfo=UTC),
            checksum="new",
            sources={},
        )
        save_state(
            state, updated_asset_external_ids={"acct-a.model.a"}, settings=settings
        )

        stored = StateApiModel.model_validate_json(p.read_text(encoding="utf-8"))
        assert stored.state["acct-a.model.a"].checksum == "new"
        assert stored.state["acct-b.model.b"].checksum == "old"


class TestLoadStateS3:
    @mock_aws
    def test_load_state_s3_missing_object_starts_empty(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path
    ):
        conn = boto3.client("s3", region_name="us-east-1")
        conn.create_bucket(Bucket="test-bucket")
        monkeypatch.chdir(tmp_path)
        monkeypatch.delenv("ORCHESTRA_API_KEY", raising=False)
        monkeypatch.setenv("ORCHESTRA_STATE_FILE", "s3://test-bucket/prefix/state.json")

        assert load_state(_SETTINGS) == StateApiModel(state={})

    @mock_aws
    def test_load_state_s3_success(self, monkeypatch: pytest.MonkeyPatch, tmp_path):
        conn = boto3.client("s3", region_name="us-east-1")
        conn.create_bucket(Bucket="test-bucket-s3")
        payload = (
            b'{"state": {"model.x": {"checksum": "c", '
            b'"last_updated": "2024-01-01T12:00:00Z", "sources": {}}}}'
        )
        conn.put_object(Bucket="test-bucket-s3", Key="k.json", Body=payload)
        monkeypatch.chdir(tmp_path)
        monkeypatch.delenv("ORCHESTRA_API_KEY", raising=False)
        monkeypatch.setenv("ORCHESTRA_STATE_FILE", "s3://test-bucket-s3/k.json")

        loaded = load_state(_SETTINGS)
        assert "model.x" in loaded.state
        assert loaded.state["model.x"].checksum == "c"


class TestSaveStateS3:
    @mock_aws
    def test_save_state_s3_put_object(self, monkeypatch: pytest.MonkeyPatch, tmp_path):
        conn = boto3.client("s3", region_name="us-east-1")
        conn.create_bucket(Bucket="bucket")
        monkeypatch.chdir(tmp_path)
        monkeypatch.delenv("ORCHESTRA_API_KEY", raising=False)
        monkeypatch.setenv("ORCHESTRA_STATE_FILE", "s3://bucket/dir/f.json")

        save_state(
            StateApiModel(
                state={
                    "m": StateItem(
                        last_updated=datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC),
                        checksum="1",
                        sources={},
                    )
                }
            ),
            updated_asset_external_ids={"m"},
            settings=_SETTINGS,
        )

        obj = conn.get_object(Bucket="bucket", Key="dir/f.json")
        body = obj["Body"].read()
        assert b'"checksum"' in body


class TestLoadStateGCS:
    def test_load_state_gcs_missing_blob_starts_empty(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path
    ):
        monkeypatch.chdir(tmp_path)
        monkeypatch.delenv("ORCHESTRA_API_KEY", raising=False)
        monkeypatch.setenv("ORCHESTRA_STATE_FILE", "gs://test-bucket/prefix/state.json")

        # cloud-storage-mocker doesn't implement get_bucket; patch it to confirm
        # the bucket exists so the missing-blob path is exercised.
        from cloud_storage_mocker._core import Client as MockClient

        with (
            gcs_patch(
                mounts=[
                    Mount("test-bucket", tmp_path / "gcs", readable=True, writable=True)
                ]
            ),
            patch.object(MockClient, "get_bucket", return_value=None, create=True),
        ):
            assert load_state(_SETTINGS) == StateApiModel(state={})

    def test_load_state_gcs_success(self, monkeypatch: pytest.MonkeyPatch, tmp_path):
        bucket_dir = tmp_path / "gcs"
        blob_path = bucket_dir / "k.json"
        bucket_dir.mkdir()
        blob_path.write_text(
            '{"state": {"model.x": {"checksum": "c", '
            '"last_updated": "2024-01-01T12:00:00Z", "sources": {}}}}'
        )
        monkeypatch.chdir(tmp_path)
        monkeypatch.delenv("ORCHESTRA_API_KEY", raising=False)
        monkeypatch.setenv("ORCHESTRA_STATE_FILE", "gs://test-bucket/k.json")

        with gcs_patch(
            mounts=[Mount("test-bucket", bucket_dir, readable=True, writable=True)]
        ):
            loaded = load_state(_SETTINGS)

        assert "model.x" in loaded.state
        assert loaded.state["model.x"].checksum == "c"

    def test_load_state_gcs_credential_error_raises_state_load_error(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path
    ):
        monkeypatch.chdir(tmp_path)
        monkeypatch.delenv("ORCHESTRA_API_KEY", raising=False)
        monkeypatch.setenv("ORCHESTRA_STATE_FILE", "gs://bucket/state.json")

        from google.auth.exceptions import DefaultCredentialsError

        with (
            patch(
                "orchestra_dbt.state_backends.gcs.storage.Client",
                side_effect=DefaultCredentialsError("no credentials"),
            ),
            pytest.raises(StateLoadError),
        ):
            load_state(_SETTINGS)


class TestSaveStateGCS:
    def test_save_state_gcs_uploads_blob(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path
    ):
        bucket_dir = tmp_path / "gcs"
        bucket_dir.mkdir()
        # Seed an existing (empty) state blob so the pre-save load() succeeds and
        # exercises the merge path rather than the missing-blob branch.
        (bucket_dir / "dir").mkdir()
        (bucket_dir / "dir" / "f.json").write_text('{"state": {}}')
        monkeypatch.chdir(tmp_path)
        monkeypatch.delenv("ORCHESTRA_API_KEY", raising=False)
        monkeypatch.setenv("ORCHESTRA_STATE_FILE", "gs://bucket/dir/f.json")

        with gcs_patch(
            mounts=[Mount("bucket", bucket_dir, readable=True, writable=True)]
        ):
            save_state(
                StateApiModel(
                    state={
                        "m": StateItem(
                            last_updated=datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC),
                            checksum="1",
                            sources={},
                        )
                    }
                ),
                updated_asset_external_ids={"m"},
                settings=_SETTINGS,
            )

        body = (bucket_dir / "dir" / "f.json").read_text()
        assert '"checksum"' in body

    def test_save_state_gcs_credential_error_raises_state_save_error(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path
    ):
        monkeypatch.chdir(tmp_path)
        monkeypatch.delenv("ORCHESTRA_API_KEY", raising=False)
        monkeypatch.setenv("ORCHESTRA_STATE_FILE", "gs://bucket/state.json")

        from google.auth.exceptions import DefaultCredentialsError

        with (
            patch(
                "orchestra_dbt.state_backends.gcs.storage.Client",
                side_effect=DefaultCredentialsError("no credentials"),
            ),
            pytest.raises(StateSaveError),
        ):
            save_state(
                _ONE_NODE_STATE,
                updated_asset_external_ids={"model.test"},
                settings=_SETTINGS,
            )


class TestAzureStateBackend:
    @patch("src.orchestra_dbt.state_backends.azure.BlobServiceClient")
    @patch("src.orchestra_dbt.state_backends.azure.DefaultAzureCredential")
    def test_load_returns_empty_state_when_blob_missing(
        self, mock_credential, mock_client_cls
    ):
        from azure.core.exceptions import ResourceNotFoundError

        mock_blob_client = MagicMock()
        mock_blob_client.download_blob.side_effect = ResourceNotFoundError("not found")
        mock_container_client = MagicMock()
        mock_container_client.exists.return_value = True
        mock_service = MagicMock()
        mock_service.get_blob_client.return_value = mock_blob_client
        mock_service.get_container_client.return_value = mock_container_client
        mock_client_cls.return_value = mock_service

        from src.orchestra_dbt.state_backends.azure import AzureStateBackend

        backend = AzureStateBackend("myaccount", "mycontainer", "state.json")
        result = backend.load()

        assert result == StateApiModel(state={})

    @patch("src.orchestra_dbt.state_backends.azure.BlobServiceClient")
    @patch("src.orchestra_dbt.state_backends.azure.DefaultAzureCredential")
    def test_load_raises_when_container_missing(self, mock_credential, mock_client_cls):
        from azure.core.exceptions import ResourceNotFoundError

        from src.orchestra_dbt.state_errors import StateLoadError

        mock_blob_client = MagicMock()
        mock_blob_client.download_blob.side_effect = ResourceNotFoundError("not found")
        mock_container_client = MagicMock()
        mock_container_client.exists.return_value = False
        mock_service = MagicMock()
        mock_service.get_blob_client.return_value = mock_blob_client
        mock_service.get_container_client.return_value = mock_container_client
        mock_client_cls.return_value = mock_service

        from src.orchestra_dbt.state_backends.azure import AzureStateBackend

        backend = AzureStateBackend("myaccount", "mycontainer", "state.json")
        with pytest.raises(StateLoadError, match="container"):
            backend.load()

    @patch("src.orchestra_dbt.state_backends.azure.BlobServiceClient")
    @patch("src.orchestra_dbt.state_backends.azure.DefaultAzureCredential")
    def test_load_returns_valid_state(self, mock_credential, mock_client_cls):
        payload = '{"state": {"model.test": {"checksum": "abc", "last_updated": "2024-01-01T12:00:00Z", "sources": {}}}}'
        mock_download = MagicMock()
        mock_download.readall.return_value = payload.encode("utf-8")
        mock_blob_client = MagicMock()
        mock_blob_client.download_blob.return_value = mock_download
        mock_service = MagicMock()
        mock_service.get_blob_client.return_value = mock_blob_client
        mock_client_cls.return_value = mock_service

        from src.orchestra_dbt.state_backends.azure import AzureStateBackend

        backend = AzureStateBackend("myaccount", "mycontainer", "state.json")
        result = backend.load()

        assert "model.test" in result.state
        assert result.state["model.test"].checksum == "abc"

    @patch("src.orchestra_dbt.state_backends.azure.BlobServiceClient")
    @patch("src.orchestra_dbt.state_backends.azure.DefaultAzureCredential")
    def test_save_uploads_json(self, mock_credential, mock_client_cls):
        mock_blob_client = MagicMock()
        mock_service = MagicMock()
        mock_service.get_blob_client.return_value = mock_blob_client
        mock_client_cls.return_value = mock_service

        from src.orchestra_dbt.state_backends.azure import AzureStateBackend

        backend = AzureStateBackend("myaccount", "mycontainer", "state.json")
        backend.save(StateApiModel(state={}))

        mock_blob_client.upload_blob.assert_called_once()
        call_kwargs = mock_blob_client.upload_blob.call_args
        assert call_kwargs.kwargs.get("overwrite") is True
        assert call_kwargs.kwargs.get("content_settings") is not None

    @patch("src.orchestra_dbt.state_backends.azure.BlobServiceClient")
    @patch("src.orchestra_dbt.state_backends.azure.DefaultAzureCredential")
    def test_save_raises_on_auth_error(self, mock_credential, mock_client_cls):
        from azure.core.exceptions import HttpResponseError

        from src.orchestra_dbt.state_errors import StateSaveError

        mock_blob_client = MagicMock()
        mock_blob_client.upload_blob.side_effect = HttpResponseError(
            message="AuthorizationFailure"
        )
        mock_service = MagicMock()
        mock_service.get_blob_client.return_value = mock_blob_client
        mock_client_cls.return_value = mock_service

        from src.orchestra_dbt.state_backends.azure import AzureStateBackend

        backend = AzureStateBackend("myaccount", "mycontainer", "state.json")
        with pytest.raises(StateSaveError):
            backend.save(StateApiModel(state={}))

    @patch.dict(
        "os.environ",
        {
            "AZURE_STORAGE_CONNECTION_STRING": "DefaultEndpointsProtocol=https;AccountName=myaccount;AccountKey=fake;EndpointSuffix=core.windows.net"
        },
    )
    @patch("src.orchestra_dbt.state_backends.azure.BlobServiceClient")
    def test_load_uses_connection_string_when_set(self, mock_client_cls):
        payload = '{"state": {}}'
        mock_download = MagicMock()
        mock_download.readall.return_value = payload.encode("utf-8")
        mock_blob_client = MagicMock()
        mock_blob_client.download_blob.return_value = mock_download
        mock_service = MagicMock()
        mock_service.get_blob_client.return_value = mock_blob_client
        mock_client_cls.from_connection_string.return_value = mock_service

        from src.orchestra_dbt.state_backends.azure import AzureStateBackend

        backend = AzureStateBackend("myaccount", "mycontainer", "state.json")
        result = backend.load()

        mock_client_cls.from_connection_string.assert_called_once()
        assert result == StateApiModel(state={})

    @patch("src.orchestra_dbt.state_backends.azure.BlobServiceClient")
    @patch("src.orchestra_dbt.state_backends.azure.DefaultAzureCredential")
    def test_load_uses_default_credential_when_no_connection_string(
        self, mock_credential_cls, mock_client_cls
    ):
        payload = '{"state": {}}'
        mock_download = MagicMock()
        mock_download.readall.return_value = payload.encode("utf-8")
        mock_blob_client = MagicMock()
        mock_blob_client.download_blob.return_value = mock_download
        mock_service = MagicMock()
        mock_service.get_blob_client.return_value = mock_blob_client
        mock_client_cls.return_value = mock_service

        from src.orchestra_dbt.state_backends.azure import AzureStateBackend

        backend = AzureStateBackend("myaccount", "mycontainer", "state.json")
        result = backend.load()

        mock_credential_cls.assert_called_once()
        mock_client_cls.assert_called_once()
        assert result == StateApiModel(state={})

    @patch.dict(
        "os.environ",
        {
            "AZURE_STORAGE_CONNECTION_STRING": "DefaultEndpointsProtocol=https;AccountName=otheraccount;AccountKey=fake;EndpointSuffix=core.windows.net"
        },
    )
    @patch("src.orchestra_dbt.state_backends.azure.BlobServiceClient")
    def test_load_raises_when_connection_string_account_mismatches_uri(
        self, mock_client_cls
    ):
        from src.orchestra_dbt.state_backends.azure import AzureStateBackend
        from src.orchestra_dbt.state_errors import StateLoadError

        backend = AzureStateBackend("myaccount", "mycontainer", "state.json")
        with pytest.raises(StateLoadError, match="must match"):
            backend.load()

        mock_client_cls.from_connection_string.assert_not_called()

    @patch.dict(
        "os.environ",
        {
            "AZURE_STORAGE_CONNECTION_STRING": "DefaultEndpointsProtocol=https;AccountName=otheraccount;AccountKey=fake;EndpointSuffix=core.windows.net"
        },
    )
    @patch("src.orchestra_dbt.state_backends.azure.BlobServiceClient")
    def test_save_raises_when_connection_string_account_mismatches_uri(
        self, mock_client_cls
    ):
        from src.orchestra_dbt.state_backends.azure import AzureStateBackend
        from src.orchestra_dbt.state_errors import StateSaveError

        backend = AzureStateBackend("myaccount", "mycontainer", "state.json")
        with pytest.raises(StateSaveError, match="must match"):
            backend.save(StateApiModel(state={}))

        mock_client_cls.from_connection_string.assert_not_called()

    @patch.dict(
        "os.environ",
        {"AZURE_STORAGE_CONNECTION_STRING": "not-a-valid-connection-string"},
    )
    @patch("src.orchestra_dbt.state_backends.azure.BlobServiceClient")
    def test_load_wraps_invalid_connection_string_as_state_load_error(
        self, mock_client_cls
    ):
        from src.orchestra_dbt.state_errors import StateLoadError

        mock_client_cls.from_connection_string.side_effect = ValueError(
            "Connection string missing required connection details."
        )

        from src.orchestra_dbt.state_backends.azure import AzureStateBackend

        # Account name is absent from the string, so the mismatch guard passes and
        # from_connection_string runs and raises — which must surface as StateLoadError.
        backend = AzureStateBackend("myaccount", "mycontainer", "state.json")
        with pytest.raises(StateLoadError, match="initialize Azure client"):
            backend.load()


class TestChecksumMigrationWriteBack:
    """After the first dbt v2 run, state holds dbt's native checksum for built and
    reused models alike (ENG-12692)."""

    @pytest.fixture(autouse=True)
    def clear_lru_cache_run_results(self):
        yield
        _load_run_results.cache_clear()

    @pytest.fixture
    def manifest(self) -> dict:
        def model(name: str, raw_code: str, native: str) -> dict:
            return {
                "resource_type": "model",
                "checksum": {"checksum": native},
                "raw_code": raw_code,
                "config": {"freshness": None},
                "package_name": "proj",
                "original_file_path": f"models/{name}.sql",
                "depends_on": {"nodes": []},
            }

        return {
            "metadata": {"project_name": "proj"},
            "nodes": {
                "model.proj.built": model("built", "select 1", "native_built"),
                "model.proj.reused": model("reused", "select 2", "native_reused"),
                "model.proj.edited": model("edited", "select 3", "native_edited"),
            },
            "child_map": {},
        }

    def test_v1_state_migrates_built_and_reused_models(
        self, monkeypatch: pytest.MonkeyPatch, manifest: dict, dag_paths, tmp_path
    ):
        def v1(raw_code: str) -> str:
            return sha256(raw_code.encode()).hexdigest()

        reused_at = datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC)
        source_at = datetime(2024, 1, 1, 11, 0, 0, tzinfo=UTC)
        state = StateApiModel(
            state={
                "model.proj.built": StateItem(
                    last_updated=reused_at, checksum=v1("select 1"), sources={}
                ),
                "model.proj.reused": StateItem(
                    last_updated=reused_at,
                    checksum=v1("select 2"),
                    sources={"source.proj.raw.t": source_at},
                ),
                "model.proj.edited": StateItem(
                    last_updated=reused_at, checksum=v1("select 3 old"), sources={}
                ),
            }
        )
        monkeypatch.setattr(dag_module, "is_dbt_v2", lambda: True)
        monkeypatch.setattr(dag_module, "load_json", lambda _: manifest)
        dag = construct_dag(
            SourceFreshness(sources={}), state, OrchestraDbtSettings(), **dag_paths
        )

        freshness = {
            node_id: node.freshness
            for node_id, node in dag.nodes.items()
            if isinstance(node, MaterialisationNode)
        }
        assert freshness == {
            "model.proj.built": Freshness.CLEAN,
            "model.proj.reused": Freshness.CLEAN,
            "model.proj.edited": Freshness.DIRTY,
        }

        # The run builds `built` anyway (say, a full refresh) and the edited model.
        def run_result(unique_id: str) -> dict:
            return {
                "unique_id": unique_id,
                "status": "success",
                "timing": [{"completed_at": "2024-02-01T12:00:00Z"}],
            }

        monkeypatch.setattr(
            state_module,
            "load_json",
            lambda _: {
                "results": [
                    run_result("model.proj.built"),
                    run_result("model.proj.edited"),
                ]
            },
        )
        built = update_state(state, dag, SourceFreshness(sources={}), tmp_path)
        migrations = migrate_stored_checksums(state, dag, built)

        assert built == {"model.proj.built", "model.proj.edited"}
        assert migrations == {"model.proj.reused": v1("select 2")}
        assert {k: v.checksum for k, v in state.state.items()} == {
            "model.proj.built": "native_built",
            "model.proj.reused": "native_reused",
            "model.proj.edited": "native_edited",
        }
        # A reused node only has its checksum rewritten.
        assert state.state["model.proj.reused"].last_updated == reused_at
        assert state.state["model.proj.reused"].sources == {
            "source.proj.raw.t": source_at
        }
        assert state.state["model.proj.built"].last_updated == datetime(
            2024, 2, 1, 12, 0, 0, tzinfo=UTC
        )

        # The next run reuses all three with no further migration.
        dag = construct_dag(
            SourceFreshness(sources={}), state, OrchestraDbtSettings(), **dag_paths
        )
        for node in dag.nodes.values():
            assert isinstance(node, MaterialisationNode)
            assert node.freshness == Freshness.CLEAN
            assert not node.stored_checksum_outdated

    def test_reused_node_without_outdated_checksum_is_not_written(self):
        stored = StateItem(
            last_updated=datetime(2024, 1, 1, tzinfo=UTC), checksum="c", sources={}
        )
        state = StateApiModel(state={"m": stored})
        dag = ParsedDag(
            nodes={
                "model.p.m": MaterialisationNode(
                    asset_external_id="m",
                    checksum="c",
                    freshness=Freshness.CLEAN,
                    dbt_path="models/m.sql",
                    file_path="models/m.sql",
                    reason="",
                    sources={},
                    freshness_config=FreshnessConfig(),
                )
            },
            edges=[],
        )

        assert migrate_stored_checksums(state, dag, set()) == {}
        assert state.state == {"m": stored}

    def test_file_backend_merges_only_the_migrated_checksum(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path
    ):
        p = tmp_path / "st.json"
        p.write_text('{"state": {}}', encoding="utf-8")
        monkeypatch.chdir(tmp_path)
        monkeypatch.delenv("ORCHESTRA_API_KEY", raising=False)
        monkeypatch.setenv("ORCHESTRA_STATE_FILE", str(p))

        loaded_at = datetime(2024, 1, 1, tzinfo=UTC)
        concurrent_at = datetime(2024, 1, 2, tzinfo=UTC)
        # A concurrent run has since rebuilt `rebuilt` and refreshed `unchanged`'s
        # sources without touching its (still v1) checksum.
        save_state(
            StateApiModel(
                state={
                    "unchanged": StateItem(
                        last_updated=concurrent_at,
                        checksum="v1-unchanged",
                        sources={"source.s": concurrent_at},
                    ),
                    "rebuilt": StateItem(
                        last_updated=concurrent_at, checksum="native-new", sources={}
                    ),
                }
            ),
            updated_asset_external_ids={"unchanged", "rebuilt"},
            settings=_SETTINGS,
        )

        # This run loaded the older state and migrated both checksums in memory.
        in_memory = StateApiModel(
            state={
                "unchanged": StateItem(
                    last_updated=loaded_at, checksum="native-unchanged", sources={}
                ),
                "rebuilt": StateItem(
                    last_updated=loaded_at, checksum="native-old", sources={}
                ),
            }
        )
        save_state(
            in_memory,
            updated_asset_external_ids=set(),
            settings=_SETTINGS,
            checksum_migrations={"unchanged": "v1-unchanged", "rebuilt": "v1-rebuilt"},
        )

        merged = load_state(_SETTINGS).state
        # Only the checksum moves; the concurrent run's metadata is kept.
        assert merged["unchanged"] == StateItem(
            last_updated=concurrent_at,
            checksum="native-unchanged",
            sources={"source.s": concurrent_at},
        )
        # The entry no longer holds the old checksum, so it is left alone.
        assert merged["rebuilt"].checksum == "native-new"
