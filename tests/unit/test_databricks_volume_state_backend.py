import io
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from databricks.sdk.errors import NotFound, PermissionDenied, Unauthenticated

from src.orchestra_dbt.config import OrchestraDbtSettings
from src.orchestra_dbt.models import StateApiModel, StateItem
from src.orchestra_dbt.state_backends import databricks_volume
from src.orchestra_dbt.state_backends.databricks_volume import (
    DatabricksVolumeStateBackend,
)
from src.orchestra_dbt.state_backends.factory import (
    resolve_state_backend_config,
    resolved_state_backend,
)
from src.orchestra_dbt.state_errors import StateLoadError, StateSaveError
from src.orchestra_dbt.state_types import (
    StateBackendKind,
    parse_databricks_volume_uri,
)

PATH = "/Volumes/cat/sch/vol/dbt/state.json"
URI = "dbfs:" + PATH


def _state() -> StateApiModel:
    return StateApiModel(
        state={
            "a": StateItem(
                last_updated=datetime(2024, 1, 1, tzinfo=UTC),
                checksum="abc",
                sources={},
            )
        }
    )


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    mock = MagicMock()
    monkeypatch.setattr(databricks_volume, "WorkspaceClient", lambda: mock)
    return mock


def _download_returns(client: MagicMock, text: str) -> None:
    client.files.download.return_value = SimpleNamespace(
        contents=io.BytesIO(text.encode())
    )


@pytest.mark.parametrize(
    "uri, expected",
    [
        (URI, PATH),
        ("DBFS:/Volumes/c/s/v/state.json", "/Volumes/c/s/v/state.json"),
        ("dbfs:///Volumes/c/s/v/a/b/state.json", "/Volumes/c/s/v/a/b/state.json"),
    ],
)
def test_parse_ok(uri: str, expected: str) -> None:
    assert parse_databricks_volume_uri(uri) == expected


@pytest.mark.parametrize(
    "uri",
    [
        "",
        "s3://b/k",
        "dbfs:/FileStore/state.json",
        "dbfs:/Volumes/c/s/v",  # no file path
        "dbfs:/Volumes/c/s",
        "dbfs:/Volumes//s/v/state.json",
        "dbfs:",
    ],
)
def test_parse_invalid(uri: str) -> None:
    with pytest.raises(ValueError):
        parse_databricks_volume_uri(uri)


def test_uri_routes_to_backend(monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("ORCHESTRA_API_KEY", raising=False)
    monkeypatch.setenv("ORCHESTRA_STATE_FILE", URI)
    cfg = resolve_state_backend_config(OrchestraDbtSettings())
    assert cfg.kind == StateBackendKind.DATABRICKS_VOLUME
    assert cfg.databricks_volume_path == PATH
    assert isinstance(
        resolved_state_backend(OrchestraDbtSettings()), DatabricksVolumeStateBackend
    )


def test_bare_volumes_path_stays_local(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("ORCHESTRA_API_KEY", raising=False)
    monkeypatch.setenv("ORCHESTRA_STATE_FILE", PATH)
    cfg = resolve_state_backend_config(OrchestraDbtSettings())
    assert cfg.kind == StateBackendKind.LOCAL_FILE


def test_round_trip(client: MagicMock) -> None:
    backend = DatabricksVolumeStateBackend(PATH)
    backend.save(_state())
    args, kwargs = client.files.upload.call_args
    assert args[0] == PATH
    assert kwargs == {"overwrite": True}
    uploaded = args[1].read().decode()

    _download_returns(client, uploaded)
    assert backend.load() == _state()


def test_load_missing_file_is_empty_state(client: MagicMock) -> None:
    client.files.download.side_effect = NotFound("no file")
    assert DatabricksVolumeStateBackend(PATH).load() == StateApiModel(state={})
    client.volumes.read.assert_called_once_with("cat.sch.vol")


def test_load_missing_volume_raises(client: MagicMock) -> None:
    client.files.download.side_effect = NotFound("no file")
    client.volumes.read.side_effect = NotFound("no volume")
    with pytest.raises(StateLoadError, match="cat.sch.vol.*does not exist"):
        DatabricksVolumeStateBackend(PATH).load()


def test_load_missing_file_parent_check_errors_wrapped(client: MagicMock) -> None:
    client.files.download.side_effect = NotFound("no file")
    client.volumes.read.side_effect = PermissionDenied("nope")
    with pytest.raises(StateLoadError, match="READ VOLUME"):
        DatabricksVolumeStateBackend(PATH).load()
    client.volumes.read.side_effect = RuntimeError("boom")
    with pytest.raises(StateLoadError, match="boom"):
        DatabricksVolumeStateBackend(PATH).load()


def test_load_unauthenticated(client: MagicMock) -> None:
    client.files.download.side_effect = Unauthenticated("bad token")
    with pytest.raises(StateLoadError, match="DATABRICKS_TOKEN|auth login"):
        DatabricksVolumeStateBackend(PATH).load()


def test_load_permission_denied(client: MagicMock) -> None:
    client.files.download.side_effect = PermissionDenied("nope")
    with pytest.raises(StateLoadError, match="READ VOLUME"):
        DatabricksVolumeStateBackend(PATH).load()


def test_load_generic_error(client: MagicMock) -> None:
    client.files.download.side_effect = RuntimeError("boom")
    with pytest.raises(StateLoadError, match="boom"):
        DatabricksVolumeStateBackend(PATH).load()


def test_load_invalid_json(client: MagicMock) -> None:
    _download_returns(client, "{nope")
    with pytest.raises(StateLoadError, match="dbfs:.*state.json is not valid JSON"):
        DatabricksVolumeStateBackend(PATH).load()


def test_load_validation_error(client: MagicMock) -> None:
    _download_returns(client, '{"state": {"a": {"checksum": 1}}}')
    with pytest.raises(StateLoadError, match="failed validation"):
        DatabricksVolumeStateBackend(PATH).load()


def test_save_unauthenticated(client: MagicMock) -> None:
    client.files.upload.side_effect = Unauthenticated("bad token")
    with pytest.raises(StateSaveError, match="auth login"):
        DatabricksVolumeStateBackend(PATH).save(_state())


def test_save_permission_denied(client: MagicMock) -> None:
    client.files.upload.side_effect = PermissionDenied("nope")
    with pytest.raises(StateSaveError, match="WRITE VOLUME"):
        DatabricksVolumeStateBackend(PATH).save(_state())


def test_save_missing_volume(client: MagicMock) -> None:
    client.files.upload.side_effect = NotFound("no volume")
    with pytest.raises(StateSaveError, match="does not exist"):
        DatabricksVolumeStateBackend(PATH).save(_state())


def test_save_generic_error(client: MagicMock) -> None:
    client.files.upload.side_effect = RuntimeError("boom")
    with pytest.raises(StateSaveError, match="boom"):
        DatabricksVolumeStateBackend(PATH).save(_state())


def test_client_setup_errors_wrapped(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom() -> None:
        raise ValueError("default auth: cannot configure default credentials")

    monkeypatch.setattr(databricks_volume, "WorkspaceClient", boom)
    backend = DatabricksVolumeStateBackend(PATH)
    with pytest.raises(StateLoadError, match="cannot configure default"):
        backend.load()
    with pytest.raises(StateSaveError, match="cannot configure default"):
        backend.save(_state())
