import subprocess
import sys
from importlib.metadata import version
from pathlib import Path
from typing import cast

import click

from .build_after import propagate_freshness_config
from .compatibility import dbt_core_import_error_message
from .config import (
    OrchestraDbtSettings,
    get_orchestra_api_key,
    load_orchestra_dbt_settings,
)
from .constants import SERVICE_NAME
from .dag import construct_dag
from .full_refresh_finder import is_full_refresh_requested
from .logger import (
    log_debug,
    log_error,
    log_info,
    log_rebuilt_nodes,
    log_reused_nodes,
    log_warn,
)
from .ls import get_nodes_to_run
from .models import (
    MaterialisationNode,
    NodeType,
    ParsedDag,
    SourceFreshness,
    StateApiModel,
)
from .modify import (
    modify_dbt_command,
    restore_file,
    snapshot_file,
)
from .orchestra import is_warn
from .patcher import patch_seed_properties, patch_sql_files, revert_patching
from .relation_existence import apply_relation_existence_gate
from .sao import Freshness, calculate_nodes_to_run
from .source_freshness import get_source_freshness
from .state import (
    StateLoadError,
    StateSaveError,
    load_state,
    save_state,
    update_state,
)
from .state_backends import resolve_state_backend_config
from .state_types import StateBackendKind
from .target_finder import (
    find_packages_install_path,
    find_project_dir,
    find_target_dir,
)


def _usage_program() -> str:
    return Path(sys.argv[0]).name if sys.argv else "orc"


def _welcome() -> None:
    try:
        project_version = version(distribution_name=SERVICE_NAME)
    except Exception:
        project_version = "unknown"
    log_info(f"Version: {project_version}. Stateful orchestration enabled.")


def _validate_environment(settings: OrchestraDbtSettings) -> None:
    backend_cfg = resolve_state_backend_config(settings)
    match backend_cfg.kind:
        case StateBackendKind.LOCAL_FILE:
            log_debug("State backend: local file (path configured).")
            return
        case StateBackendKind.S3:
            log_debug("State backend: S3 (URI configured).")
            return
        case StateBackendKind.HTTP:
            if not get_orchestra_api_key():
                log_error(
                    "Stateful mode requires ORCHESTRA_API_KEY for Orchestra HTTP, or state storage "
                    "outside Orchestra: a local path, s3://bucket/key "
                    "(ORCHESTRA_STATE_FILE or [tool.orchestra_dbt] state_file in pyproject.toml)."
                )
                sys.exit(1)
            log_debug("State backend: Orchestra HTTP (API key set).")


_BUILT_TYPES = {"build": ("model", "seed", "snapshot"), "run": ("model",)}
_RESOURCE_TYPE_FLAGS = ("--resource-type", "--resource-types")
_EXCLUDE_RESOURCE_TYPE_FLAGS = ("--exclude-resource-type", "--exclude-resource-types")


def _flag_values(args: tuple[str, ...], flags: tuple[str, ...]) -> set[str]:
    """Values of `--flag a b`, `--flag=a` and repeats, for variadic flags."""
    values: set[str] = set()
    collecting = False
    for arg in args:
        name, _, inline = arg.partition("=")
        if arg.startswith("-"):
            collecting = name in flags and not inline
            if name in flags and inline:
                values.add(inline)
        elif collecting:
            values.add(arg)
    return values


def rebuilt_node_prefixes(dbt_args: tuple[str, ...]) -> tuple[str, ...]:
    """Node id prefixes the command builds: `run` models, `build` models, seeds and
    snapshots (narrowed by resource-type flags), `test` none."""
    types = set(_BUILT_TYPES.get(dbt_args[1], ()))
    included = _flag_values(dbt_args[2:], _RESOURCE_TYPE_FLAGS)
    if included and not included & {"all", "default"}:
        types &= included
    types -= _flag_values(dbt_args[2:], _EXCLUDE_RESOURCE_TYPE_FLAGS)
    return tuple(sorted(f"{t}." for t in types))


def _run_dbt_passthrough(dbt_args: tuple[str, ...]) -> None:
    try:
        sys.exit(subprocess.run(dbt_args, check=False).returncode)
    except FileNotFoundError as file_not_found_error:
        log_error(
            f"dbt executable not found on PATH (install the dbt CLI). {file_not_found_error}"
        )
        sys.exit(1)


def _complete_run(
    state: StateApiModel,
    parsed_dag: ParsedDag,
    source_freshness: SourceFreshness,
    dbt_exit_code: int,
    state_load_ok: bool,
    target_dir: Path,
    settings: OrchestraDbtSettings,
) -> None:
    updated_asset_external_ids = update_state(
        state=state,
        parsed_dag=parsed_dag,
        source_freshness=source_freshness,
        target_dir=target_dir,
    )
    try:
        save_state(
            state=state,
            updated_asset_external_ids=updated_asset_external_ids,
            settings=settings,
        )
    except StateSaveError as e:
        # A save failure is only fatal if we had good state to begin with. If the
        # initial load already failed, we never had reliable state to protect, so
        # don't fail an otherwise-successful dbt run over it.
        if state_load_ok:
            log_error(str(e))
            sys.exit(1)
        log_warn(str(e))
    sys.exit(dbt_exit_code)


@click.command(
    context_settings={"ignore_unknown_options": True, "allow_extra_args": True}
)
@click.argument("args", nargs=-1, type=click.UNPROCESSED)
def main(args: tuple[str, ...]) -> None:
    if not args:
        log_error(f"Usage: {_usage_program()} dbt <DBT_COMMAND> [ARGS...]")
        sys.exit(1)

    if args[0] != "dbt":
        log_error(
            f"Expected `{_usage_program()} dbt ...`. "
            f"Example: `{_usage_program()} dbt run` not `{_usage_program()} run`."
        )
        sys.exit(1)

    dbt_args: tuple[str, ...] = tuple(args)
    project_dir = find_project_dir(list(dbt_args))
    target_dir = find_target_dir(list(dbt_args), project_dir)

    if len(dbt_args) < 2:
        log_error("dbt requires a subcommand (e.g. run, build, test).")
        sys.exit(1)

    if dbt_args[1] == "orchestra":
        if len(dbt_args) < 3:
            log_error("dbt orchestra requires a subcommand (e.g. is_warn).")
            sys.exit(1)
        match dbt_args[2]:
            case "is_warn":
                is_warn(target_dir)
            case _:
                log_error(f"dbt orchestra command '{dbt_args[2]}' not known.")
                sys.exit(1)
        sys.exit(0)

    try:
        settings = load_orchestra_dbt_settings(project_dir)
    except ValueError as exc:
        log_error(str(exc))
        sys.exit(1)

    if not settings.use_stateful:
        log_debug("Stateful orchestration is disabled. Running dbt command directly.")
        _run_dbt_passthrough(dbt_args)

    if dbt_args[1] not in ["build", "run", "test"]:
        log_debug(
            f"dbt command '{dbt_args[1]}' not supported for stateful orchestration."
        )
        _run_dbt_passthrough(dbt_args)

    _welcome()
    _validate_environment(settings)

    try:
        nodes_to_run = get_nodes_to_run(dbt_args[2:], target_dir)
    except ImportError as import_error:
        log_error(dbt_core_import_error_message(import_error))
        sys.exit(1)

    paths_to_run: list[str] | None = nodes_to_run.paths if nodes_to_run else None
    if settings.scope_source_freshness_to_selection and nodes_to_run is None:
        # With no selection to scope to, freshness checks every source instead.
        log_warn(
            "Could not resolve the selection for source freshness scoping. "
            "Checking every source instead."
        )

    try:
        source_freshness: SourceFreshness | None = get_source_freshness(
            # find_target_in_args just scans for --target/-t; the leading "dbt
            # <subcommand>" tokens are harmless noise to it, so no need to slice.
            user_args=dbt_args,
            require_explicit_source_freshness=settings.require_explicit_source_freshness,
            scope_to_selection=settings.scope_source_freshness_to_selection,
            selectors_to_run=nodes_to_run.selectors if nodes_to_run else None,
            target_dir=target_dir,
        )
    except ImportError as import_error:
        log_error(dbt_core_import_error_message(import_error))
        sys.exit(1)
    if not source_freshness:
        sys.exit(subprocess.run(dbt_args, check=False).returncode)
    log_info(f"Collected {len(source_freshness.sources)} source(s) information.")

    try:
        state = load_state(settings)
        state_load_ok = True
    except StateLoadError as e:
        log_warn(
            f"Could not load state; continuing with empty state (no node reuse). "
            f"State will still be saved on completion if it can be re-read. {e}"
        )
        state = StateApiModel(state={})
        state_load_ok = False

    parsed_dag = construct_dag(
        source_freshness,
        state,
        settings,
        project_dir=project_dir,
        target_dir=target_dir,
        packages_install_path=find_packages_install_path(list(dbt_args), project_dir),
    )

    # Propagate freshness config to upstream nodes
    propagate_freshness_config(
        parsed_dag, default_sla_seconds=settings.default_lag_tolerance_seconds
    )

    if is_full_refresh_requested(list(dbt_args)):
        log_info("Full refresh detected. Stateful orchestration disabled.")
        _complete_run(
            state,
            parsed_dag,
            source_freshness,
            dbt_exit_code=subprocess.run(dbt_args, check=False).returncode,
            state_load_ok=state_load_ok,
            target_dir=target_dir,
            settings=settings,
        )

    # A node can be clean on paper but missing from the warehouse; force it back into the run.
    if settings.verify_relations_exist:
        apply_relation_existence_gate(parsed_dag, paths_to_run, list(dbt_args))

    # Unknown selection (ls failed): don't guess which nodes get rebuilt.
    rebuilt_prefixes = rebuilt_node_prefixes(dbt_args) if nodes_to_run else ()

    # Edit the DAG inline.
    calculate_nodes_to_run(parsed_dag)

    nodes_to_reuse: dict[str, MaterialisationNode] = {}
    nodes_to_rebuild: dict[str, MaterialisationNode] = {}
    node_count = 0
    for node_id, node in parsed_dag.nodes.items():
        if node.node_type != NodeType.MATERIALISATION:
            continue
        materialisation_node: MaterialisationNode = cast(MaterialisationNode, node)
        if paths_to_run and materialisation_node.dbt_path not in paths_to_run:
            continue
        node_count += 1
        if materialisation_node.freshness == Freshness.CLEAN:
            nodes_to_reuse[node_id] = materialisation_node
        elif node_id.startswith(rebuilt_prefixes):
            nodes_to_rebuild[node_id] = materialisation_node

    log_reused_nodes(nodes_to_reuse)
    log_rebuilt_nodes(nodes_to_rebuild)
    log_info(f"{len(nodes_to_reuse)}/{node_count} nodes reused.")

    if len(nodes_to_reuse) != 0:
        patch_sql_files(nodes_to_reuse, project_dir=project_dir)
        seed_properties_snapshots = patch_seed_properties(nodes_to_reuse, project_dir)

        selectors_file = project_dir / "selectors.yml"
        selectors_snapshot = snapshot_file(selectors_file)
        result = subprocess.run(
            modify_dbt_command(cmd=list(dbt_args), selectors_file=selectors_file),
            check=False,
        )

        if settings.local_run:
            revert_patching(
                file_paths_to_revert=[
                    node.file_path for node in nodes_to_reuse.values()
                ],
                project_dir=project_dir,
            )
            restore_file(selectors_snapshot, selectors_file)
            for path, snapshot in seed_properties_snapshots.items():
                restore_file(snapshot, path)
    else:
        result = subprocess.run(list(dbt_args), check=False)

    _complete_run(
        state,
        parsed_dag,
        source_freshness,
        dbt_exit_code=result.returncode,
        state_load_ok=state_load_ok,
        target_dir=target_dir,
        settings=settings,
    )
