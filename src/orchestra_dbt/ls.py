import json
from pathlib import Path
from typing import Literal, NamedTuple

from .compatibility import dbt_core_import_error_message
from .constants import RESOURCE_TYPES_TO_LS
from .logger import log_error, log_info, log_warn
from .utils import load_json

# The user's build/run/test args that `dbt ls` gets, so it selects the same nodes:
# selection, state and project/profile options. Everything else is dropped, so a
# flag a new dbt release adds to build/run/test can't break `ls`. Each entry is
# accepted by `ls` on every dbt version whose build/run/test accept it.
_LS_FLAGS_WITH_VALUES = {  # variadic: every following bare token is a value
    "-s",
    "--select",
    "-m",
    "--models",
    "--model",
    "--exclude",
    "--resource-type",
    "--resource-types",
    "--exclude-resource-type",
    "--exclude-resource-types",
}
_LS_FLAGS_WITH_ONE_VALUE = {
    "--selector",
    "--indirect-selection",
    "--state",
    "--defer-state",
    "-t",
    "--target",
    "--profile",
    "--profiles-dir",
    "--project-dir",
    "--target-path",
    "--packages-install-path",
    "--vars",
}
_LS_FLAGS_WITHOUT_VALUE = {
    "--defer",
    "--no-defer",
    "--favor-state",
    "--no-favor-state",
}
LS_FLAGS = _LS_FLAGS_WITH_VALUES | _LS_FLAGS_WITH_ONE_VALUE | _LS_FLAGS_WITHOUT_VALUE


class NodesToRun(NamedTuple):
    """`paths` are matched against node paths elsewhere; `selectors` are dotted
    fqns for feeding back into `--select` (see get_args_for_source_freshness)."""

    paths: list[str]
    selectors: list[str]


def get_args_for_ls(user_args: tuple) -> list[str]:
    command_args = ["ls"]
    resource_type_args = []
    for resource_type in RESOURCE_TYPES_TO_LS:
        resource_type_args.append("--resource-type")
        resource_type_args.append(resource_type)
    # Both forms from one invocation -- asking twice re-resolves the same
    # selection. --output-keys is available from dbt 1.10.
    output_args = [
        "--output",
        "json",
        "--output-keys",
        "original_file_path",
        "fqn",
        "-q",
    ]

    # Keep only LS_FLAGS and their values. dbt 2.x `test` also takes positional
    # node targets ("same as --select node_1 ... node_n"), which ls rejects, so
    # they become `--select <target>`. After a dropped flag we can't tell its value
    # from a target, so a bare token there is dropped as the flag's value.
    list_user_args: list[str] = []
    next_bare: Literal["target", "keep", "keep_one", "drop"] = "target"
    for user_arg in user_args:
        # A negative number (`--limit -1`) is a value, not a flag.
        if user_arg.startswith("-") and not user_arg[1:2].isdigit():
            flag, has_inline_value = user_arg.split("=", 1)[0], "=" in user_arg
            # Attached short form, e.g. `-tprod` or `-smodel_a`.
            if not user_arg.startswith("--") and len(user_arg) > 2:
                flag, has_inline_value = user_arg[:2], True
            if flag not in LS_FLAGS:
                next_bare = "target" if has_inline_value else "drop"
                continue
            list_user_args.append(user_arg)
            if has_inline_value or flag in _LS_FLAGS_WITHOUT_VALUE:
                next_bare = "target"
            elif flag in _LS_FLAGS_WITH_ONE_VALUE:
                next_bare = "keep_one"
            else:
                next_bare = "keep"
        elif next_bare == "target":
            list_user_args += ["--select", user_arg]
        elif next_bare in ("keep", "keep_one"):
            list_user_args.append(user_arg)
            if next_bare == "keep_one":
                next_bare = "target"
        # "drop": the value of a dropped flag (or, rarely, a target after it).

    return command_args + resource_type_args + list_user_args + output_args


def _nodes_from_fqns(fqns: list[str], target_dir: Path) -> NodesToRun:
    """dbt 2.x's `ls` doesn't yet respect the output format args, so it always
    returns fqns; map them to paths through the manifest."""
    path_by_fqn = {
        ".".join(node["fqn"]): node["original_file_path"]
        for node in load_json(target_dir / "manifest.json")["nodes"].values()
        # A singular test can share a root model's fqn; ls only returned these types.
        if node["resource_type"] in RESOURCE_TYPES_TO_LS
    }
    return NodesToRun(paths=[path_by_fqn[fqn] for fqn in fqns], selectors=fqns)


def get_nodes_to_run(args: tuple, target_dir: Path) -> NodesToRun | None:
    try:
        from dbt.cli.main import (
            dbtRunner,
            dbtRunnerResult,
        )
    except ImportError as missing_dbt_core_error:
        log_error(dbt_core_import_error_message(missing_dbt_core_error))
        raise

    log_info("Finding nodes to be executed:")

    try:
        res: dbtRunnerResult = dbtRunner().invoke(get_args_for_ls(args))
        if not res.success:
            raise ValueError(f"dbt ls failed to run correctly: {res.exception}")

        if isinstance(res.result, list) and all(
            isinstance(item, str) for item in res.result
        ):
            if not all(item.startswith("{") for item in res.result):
                return _nodes_from_fqns(res.result, target_dir)
            # One JSON object per node, carrying the keys asked for above. A missing
            # key raises, which the handler below turns into "couldn't resolve" --
            # better than silently returning two lists that disagree.
            nodes = [json.loads(line) for line in res.result]
            return NodesToRun(
                paths=[node["original_file_path"] for node in nodes],
                selectors=[".".join(node["fqn"]) for node in nodes],
            )

        raise ValueError(f"Unexpected result from dbt ls: {res.result}")
    except Exception as e:
        log_warn(f"Error getting [dbt ls] of nodes that will be executed: {e}")
        return None
