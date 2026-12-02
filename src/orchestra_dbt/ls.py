import json
from pathlib import Path
from typing import Literal, NamedTuple

from .compatibility import dbt_core_import_error_message
from .constants import RESOURCE_TYPES_TO_LS
from .logger import log_error, log_info, log_warn
from .utils import load_json

# Build/run/test flags dbt ls rejects ("No such option" on 1.x, "unexpected
# argument" on 2.x); the 1.x ones are checked in test_ls.py against the installed
# click command tree, the 2.x-only ones are listed by hand below. Split by whether
# the flag takes a value, so a bare token after a dropped flag is known to be
# either that flag's value or a positional node target.
_DROPPED_FLAGS_WITHOUT_VALUE = {
    "--empty",
    "--no-empty",
    "--export-saved-queries",
    "--no-export-saved-queries",
    "--full-refresh",
    "-f",
    "--include-saved-query",
    "--no-include-saved-query",
    "--show",
    "--store-failures",
    # dbt 2.x only.
    "--batch-tests",
    "--no-batch-tests",
    "--force-node-selection",
    "--generate-info-schema",
    "--skip-checks",
    "--skip-redundant-tests",
}
_DROPPED_FLAGS_WITH_VALUE = {
    "--event-time-end",
    "--event-time-start",
    "--sample",
    "--sqlparse",
    "--threads",
    # dbt 2.x only.
    "--info-schema-dir",
    # ls takes --output too, but only some of build's values (not e.g. `table`);
    # get_args_for_ls appends its own `--output json` anyway.
    "--output",
    "--run-cache-mode",
    "--sampled",
    "--state-mode",
    "--static-analysis",
    "--with-sample",
}
_VARIADIC_FLAGS = {"--sampled"}
# Single-value options dbt 2.x `test` and `ls` both take (from dbt-oss 2.0.11's
# --help), so a bare token after one value is a positional target again. Kept
# flags not listed here (variadics like --select, unknowns) leave later bare
# tokens alone, as dbt itself reads them as that flag's values.
_KEPT_FLAGS_WITH_ONE_VALUE = {
    "--compute",
    "--feature",
    "--host",
    "--indirect-selection",
    "--invocation-id",
    "--limit",
    "--log-format",
    "--log-format-file",
    "--log-level",
    "--log-level-file",
    "--log-path",
    "--maximum-seed-size-mib",
    "--metadata-dir",
    "--otel-file-name",
    "--otel-parquet-file-name",
    "--packages-install-path",
    "--parent-span-id",
    "--port",
    "--profile",
    "--profiles-dir",
    "--project-dir",
    "--selector",
    "--state",
    "--target",
    "-t",
    "--target-path",
    "--vars",
}
# Boolean options dbt 2.x `test` and `ls` both take.
_KEPT_FLAGS_WITHOUT_VALUE = {
    "--defer",
    "--dirty",
    "--manage-state",
    "--no-manage-state",
    "--no-send-anonymous-usage-stats",
    "--no-version-check",
    "--require-hub-verified-downloads",
    "--send-anonymous-usage-stats",
    "--use-v2-compatible-package-downloads",
    "--write-catalog",
    "--write-json",
    "--debug",
    "-d",
    "--quiet",
    "-q",
}
DBT_LS_ARGS_NOT_ACCEPTED = _DROPPED_FLAGS_WITHOUT_VALUE | _DROPPED_FLAGS_WITH_VALUE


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

    # Drop unaccepted flags plus their values. dbt 2.x `test` also takes positional
    # node targets ("same as --select node_1 ... node_n"), which ls rejects, so a
    # bare token that isn't a flag's value becomes `--select <token>`.
    list_user_args: list[str] = []
    next_bare: Literal["target", "keep_one", "keep_all", "drop_one", "drop_all"]
    next_bare = "target"
    for user_arg in user_args:
        # A negative number (`--limit -1`) is a value, not a flag.
        if user_arg.startswith("-") and not user_arg[1:2].isdigit():
            flag, has_inline_value = user_arg.split("=", 1)[0], "=" in user_arg
            if flag not in DBT_LS_ARGS_NOT_ACCEPTED:
                list_user_args.append(user_arg)
                if has_inline_value or flag in _KEPT_FLAGS_WITHOUT_VALUE:
                    next_bare = "target"
                elif flag in _KEPT_FLAGS_WITH_ONE_VALUE:
                    next_bare = "keep_one"
                else:
                    next_bare = "keep_all"
            elif has_inline_value or flag in _DROPPED_FLAGS_WITHOUT_VALUE:
                next_bare = "target"
            else:
                next_bare = "drop_all" if flag in _VARIADIC_FLAGS else "drop_one"
        elif next_bare == "target":
            list_user_args += ["--select", user_arg]
        elif next_bare in ("keep_one", "keep_all"):
            list_user_args.append(user_arg)
            if next_bare == "keep_one":
                next_bare = "target"
        elif next_bare == "drop_one":
            next_bare = "target"
        # drop_all: a variadic's further values, dropped with it.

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
