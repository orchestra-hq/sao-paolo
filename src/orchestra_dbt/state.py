from datetime import datetime
from functools import lru_cache
from pathlib import Path
from typing import cast

from .config import OrchestraDbtSettings
from .logger import log_warn
from .state_backends import resolved_state_backend
from .state_backends.base import StateBackend
from .state_backends.http import HttpStateBackend
from .state_errors import StateLoadError, StateSaveError
from .state_filters import apply_integration_account_filter

__all__ = [
    "StateLoadError",
    "StateSaveError",
    "get_last_updated_from_run_results",
    "load_state",
    "save_state",
    "update_state",
]
from .models import (
    MaterialisationNode,
    NodeType,
    ParsedDag,
    SourceFreshness,
    StateApiModel,
    StateItem,
)
from .utils import load_json


def load_state(settings: OrchestraDbtSettings) -> StateApiModel:
    state = resolved_state_backend(settings).load()
    apply_integration_account_filter(state, settings)
    return state


def save_state(
    state: StateApiModel,
    updated_asset_external_ids: set[str],
    settings: OrchestraDbtSettings,
) -> None:
    """Save only this run's updated nodes, leaving every other stored node as it is.

    The HTTP backend upserts each node it is sent, so it is sent only the updates.
    File backends rewrite the whole file, so the updates are merged onto state
    re-read at save time, or a concurrent run's writes would be reverted. That
    re-read is unfiltered, so other integration accounts' entries in a shared
    file are kept.
    """
    updates = {
        asset_external_id: state.state[asset_external_id]
        for asset_external_id in updated_asset_external_ids
        if asset_external_id in state.state
    }
    if not updates:
        return
    backend: StateBackend = resolved_state_backend(settings)
    if isinstance(backend, HttpStateBackend):
        backend.save(StateApiModel(state=updates))
        return
    try:
        latest = backend.load()
    except StateLoadError as e:
        raise StateSaveError(
            f"Refusing to save: could not load latest state to merge onto: {e}"
        )
    latest.state.update(updates)
    backend.save(latest)


@lru_cache
def _load_run_results(target_dir: Path) -> dict:
    try:
        return load_json(target_dir / "run_results.json")
    except FileNotFoundError:
        return {}


def get_last_updated_from_run_results(
    node_id: str, target_dir: Path
) -> datetime | None:
    try:
        for r in _load_run_results(target_dir).get("results", []):
            if r["unique_id"] == node_id and r["status"] == "success":
                return r["timing"][-1]["completed_at"]
    except Exception as e:
        log_warn(f"Failed to get last updated from run results for '{node_id}': {e}")
    return None


def _migrate_stored_checksum(state: StateApiModel, node: MaterialisationNode) -> bool:
    """Rewrite a stored checksum from an earlier formula to the current one.

    For nodes this run didn't build (reused, or failed): their model is
    unchanged, so only the checksum moves and `last_updated` / `sources` stay.
    Returns whether state changed.
    """
    stored = state.state.get(node.asset_external_id)
    if not node.stored_checksum_outdated or stored is None:
        return False
    state.state[node.asset_external_id] = stored.model_copy(
        update={"checksum": node.checksum}
    )
    return True


def update_state(
    state: StateApiModel,
    parsed_dag: ParsedDag,
    source_freshness: SourceFreshness,
    target_dir: Path,
) -> set[str]:
    updated_asset_external_ids: set[str] = set()
    for node_id, node in parsed_dag.nodes.items():
        if node.node_type == NodeType.SOURCE:
            continue

        materialisation_node: MaterialisationNode = cast(MaterialisationNode, node)
        last_updated_from_run_results = get_last_updated_from_run_results(
            node_id, target_dir
        )
        if not last_updated_from_run_results:
            if _migrate_stored_checksum(state, materialisation_node):
                updated_asset_external_ids.add(materialisation_node.asset_external_id)
            continue

        sources_dict: dict[str, datetime] = {}
        for edge in parsed_dag.edges:
            if edge.to_ == node_id and edge.from_ in parsed_dag.nodes:
                parent_node = parsed_dag.nodes[edge.from_]
                if (
                    parent_node.node_type == NodeType.SOURCE
                    and edge.from_ in source_freshness.sources
                ):
                    sources_dict[edge.from_] = source_freshness.sources[edge.from_]

        state.state[materialisation_node.asset_external_id] = StateItem(
            checksum=materialisation_node.checksum,
            last_updated=last_updated_from_run_results,
            sources=sources_dict,
        )
        updated_asset_external_ids.add(materialisation_node.asset_external_id)

    return updated_asset_external_ids
