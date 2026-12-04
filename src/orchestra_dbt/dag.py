from pathlib import Path

from .asset_external_id import generate_asset_external_id
from .build_after import parse_freshness_config
from .checksum import calculate_checksum
from .config import OrchestraDbtSettings
from .logger import log_warn
from .models import (
    Edge,
    Freshness,
    MaterialisationNode,
    Node,
    ParsedDag,
    SourceFreshness,
    SourceNode,
    StateApiModel,
)
from .state_backends import resolve_state_backend_config
from .state_types import StateBackendKind
from .utils import load_json

_IGNORED_PREFIXES = ("function.",)


def calculate_freshness_on_node(
    asset_external_id: str,
    checksum: str,
    state: StateApiModel,
    resource_type: str,
    track_state: bool,
    from_external_package: bool,
    depends_on_nodes: list[str] | None,
    seed_state_orchestration: bool = False,
) -> tuple[Freshness, str, bool]:
    """Returns (freshness, reason, code_changed). code_changed: the checksum differs
    from the one in state, and is reliable (state is tracked for this node)."""
    code_changed = (
        track_state
        and asset_external_id in state.state
        and checksum != state.state[asset_external_id].checksum
    )
    if resource_type == "snapshot":
        # Note: currently, we always run snapshots. Need to configure how to propagate
        # the ability not to run snapshots via tags/meta.
        return Freshness.DIRTY, "Snapshot is always dirty.", code_changed

    if not track_state:
        return Freshness.DIRTY, "State orchestration for this node is disabled.", False

    if from_external_package and not depends_on_nodes:
        return (
            Freshness.DIRTY,
            "Model from external package without parent dependencies - skipping state orchestration.",
            code_changed,
        )

    if resource_type == "seed" and not seed_state_orchestration:
        return (
            Freshness.DIRTY,
            "State orchestration for seeds currently disabled.",
            code_changed,
        )

    if asset_external_id not in state.state:
        return (
            Freshness.DIRTY,
            f"{resource_type.capitalize()} not previously seen in state.",
            False,
        )
    if checksum != state.state[asset_external_id].checksum:
        return Freshness.DIRTY, "Checksum changed since last run.", True
    return (
        Freshness.CLEAN,
        f"{resource_type.capitalize()} in same state as last run.",
        False,
    )


def construct_dag(
    source_freshness: SourceFreshness,
    state: StateApiModel,
    settings: OrchestraDbtSettings,
    project_dir: Path,
    target_dir: Path,
    packages_install_path: Path,
    manifest_override: str | None = None,
) -> ParsedDag:
    manifest = load_json(manifest_override or target_dir / "manifest.json")

    nodes: dict[str, Node] = {}
    edges: list[Edge] = []

    project_name_from_manifest = manifest["metadata"]["project_name"]
    integration_account_id = settings.integration_account_id
    state_backend_kind = resolve_state_backend_config(settings).kind
    if not integration_account_id and state_backend_kind == StateBackendKind.HTTP:
        log_warn(
            "No integration account ID found. Will use node ID as the asset external ID."
        )

    for node_id in manifest.get("child_map", {}):
        node_id = str(node_id)
        if not node_id.startswith("source."):
            continue
        nodes[node_id] = SourceNode(last_updated=source_freshness.sources.get(node_id))

    for node_id, node in manifest.get("nodes", {}).items():
        resource_type = str(node.get("resource_type"))

        match resource_type:
            case "seed" | "model" | "snapshot":
                node_id: str = str(node_id)
                relation_name: str | None = node.get("relation_name")
                asset_external_id: str = generate_asset_external_id(
                    node_id=node_id,
                    relation_name=relation_name,
                    integration_account_id=integration_account_id,
                    local_run=settings.local_run,
                )

                dbt_path = str(node["original_file_path"])
                from_external_package = (
                    node["package_name"] != project_name_from_manifest
                )
                depends_on_nodes = node.get("depends_on", {}).get("nodes", [])
                if from_external_package:
                    file_path = str(
                        packages_install_path / node["package_name"] / dbt_path
                    )
                else:
                    file_path = dbt_path

                track_state = True
                checksum: str | None = calculate_checksum(
                    resource_type,
                    node_checksum=str(node["checksum"]["checksum"]),
                    file_path=str(project_dir / file_path),
                    raw_code=str(node["raw_code"]),
                )
                if not checksum:
                    track_state = False
                    checksum = str(node["checksum"]["checksum"])

                freshness, reason, code_changed = calculate_freshness_on_node(
                    asset_external_id,
                    checksum,
                    state,
                    resource_type,
                    track_state,
                    from_external_package,
                    depends_on_nodes,
                    settings.seed_state_orchestration,
                )

                nodes[node_id] = MaterialisationNode(
                    asset_external_id=asset_external_id,
                    checksum=checksum,
                    freshness_config=parse_freshness_config(
                        node.get("config", {}), node_id
                    ),
                    freshness=freshness,
                    code_changed=code_changed,
                    fqn=".".join(node["fqn"]) if node.get("fqn") else None,
                    dbt_path=dbt_path,
                    reason=reason,
                    sources=(
                        state.state[asset_external_id].sources
                        if asset_external_id in state.state
                        else {}
                    ),
                    file_path=file_path,
                    last_updated=(
                        state.state[asset_external_id].last_updated
                        if asset_external_id in state.state
                        else None
                    ),
                    relation_name=relation_name,
                    patch_path=node.get("patch_path"),
                )

                for dep in depends_on_nodes:
                    dep = str(dep)
                    if dep.startswith(_IGNORED_PREFIXES):
                        continue
                    edges.append(Edge(from_=dep, to_=node_id))
            case _:
                continue

    return ParsedDag(nodes=nodes, edges=edges)
