import pytest

from src.orchestra_dbt.constants import RESOURCE_TYPES_TO_LS
from src.orchestra_dbt.ls import (
    _LS_FLAGS_WITH_ONE_VALUE,
    _LS_FLAGS_WITH_VALUES,
    _LS_FLAGS_WITHOUT_VALUE,
    LS_FLAGS,
    get_args_for_ls,
)

_RESOURCE_TYPES = [a for rt in RESOURCE_TYPES_TO_LS for a in ("--resource-type", rt)]
_OUTPUT = ["--output", "json", "--output-keys", "original_file_path", "fqn", "-q"]


class TestGetArgsForLs:
    def test_builds_the_whole_arg_list_in_order(self):
        """Pins ordering, not just membership: `--output-keys` is a variadic option
        that swallows following tokens until a `-`-prefixed one, so user args have to
        stay in front of it."""
        assert get_args_for_ls(()) == ["ls"] + _RESOURCE_TYPES + _OUTPUT

    def test_user_args_stay_ahead_of_the_output_flags(self):
        assert get_args_for_ls(("--select", "tag:nightly", "-t", "prod")) == (
            ["ls"]
            + _RESOURCE_TYPES
            + ["--select", "tag:nightly", "-t", "prod"]
            + _OUTPUT
        )

    def test_drops_args_dbt_ls_does_not_accept(self):
        assert get_args_for_ls(
            ("-s", "source:raw.orders+", "--empty", "--exclude", "tag:daily")
        ) == (
            ["ls"]
            + _RESOURCE_TYPES
            + ["-s", "source:raw.orders+", "--exclude", "tag:daily"]
            + _OUTPUT
        )


class TestGetArgsForLsStripsUnacceptedFlags:
    """dbt ls rejects several flags dbt build/run/test accept; forwarding one makes it
    exit with "No such option" and we lose node-path discovery for the whole run."""

    def test_strips_full_refresh_and_short_form(self):
        for flag in ("--full-refresh", "-f"):
            assert get_args_for_ls(("--select", "x", flag)) == [
                "ls",
                *_RESOURCE_TYPES,
                "--select",
                "x",
                *_OUTPUT,
            ]

    def test_strips_dbt2_batch_tests(self):
        """dbt 2.x's ls errors with "unexpected argument '--batch-tests'"."""
        for flag in ("--batch-tests", "--no-batch-tests"):
            assert get_args_for_ls(("-s", "x", flag, "-t", "prod")) == [
                "ls",
                *_RESOURCE_TYPES,
                "-s",
                "x",
                "-t",
                "prod",
                *_OUTPUT,
            ]

    def test_strips_value_flags_with_their_value(self):
        assert get_args_for_ls(("--threads", "8", "--select", "x")) == [
            "ls",
            *_RESOURCE_TYPES,
            "--select",
            "x",
            *_OUTPUT,
        ]

    def test_strips_equals_form_without_eating_the_next_arg(self):
        assert get_args_for_ls(("--threads=8", "--select", "x")) == [
            "ls",
            *_RESOURCE_TYPES,
            "--select",
            "x",
            *_OUTPUT,
        ]

    def test_strips_dbt_v2_build_only_flags_with_their_values(self):
        """dbt 2.x's build/run/test take these; its ls does not, and rejects them
        with "unexpected argument"."""
        assert get_args_for_ls(
            (
                "--select",
                "x",
                "--static-analysis",
                "off",
                "--generate-info-schema",
                "--info-schema-dir",
                "/tmp/schema",
                "--sampled",
                "a",
                "b",
            )
        ) == [
            "ls",
            *_RESOURCE_TYPES,
            "--select",
            "x",
            *_OUTPUT,
        ]

    def test_strips_more_dbt_v2_build_only_flags(self):
        """dbt-oss 2.0.11's ls rejects these with "unexpected argument"."""
        assert get_args_for_ls(
            (
                "--state-mode",
                "read-write",
                "--skip-checks",
                "--skip-redundant-tests",
                "--select",
                "x",
            )
        ) == ["ls", *_RESOURCE_TYPES, "--select", "x", *_OUTPUT]

    def test_strips_users_output_so_ours_applies(self):
        """dbt 2.x build takes `--output table`; ls rejects that value."""
        for user_output in (("--output", "table"), ("--output=table",)):
            assert get_args_for_ls(("-s", "x", *user_output)) == [
                "ls",
                *_RESOURCE_TYPES,
                "-s",
                "x",
                *_OUTPUT,
            ]

    def test_keeps_flags_dbt_ls_accepts(self):
        assert get_args_for_ls(("--defer", "--state", "prod", "--target", "ci")) == [
            "ls",
            *_RESOURCE_TYPES,
            "--defer",
            "--state",
            "prod",
            "--target",
            "ci",
            *_OUTPUT,
        ]


class TestGetArgsForLsAllowlist:
    def test_drops_flags_it_does_not_know(self):
        """A flag a future dbt adds to build/run/test is dropped, not forwarded."""
        assert get_args_for_ls(("--some-new-flag", "v", "-s", "x")) == [
            "ls",
            *_RESOURCE_TYPES,
            "-s",
            "x",
            *_OUTPUT,
        ]

    def test_keeps_selection_state_and_project_flags(self):
        args = (
            "--exclude",
            "a",
            "--selector",
            "nightly",
            "--state",
            "prod",
            "--favor-state",
            "--project-dir",
            "p",
            "--vars",
            "{x: 1}",
        )
        assert get_args_for_ls(args) == ["ls", *_RESOURCE_TYPES, *args, *_OUTPUT]


class TestGetArgsForLsPositionalTargets:
    """dbt 2.x `test` takes positional node targets ("same as --select node_1 ...
    node_n"); ls rejects positionals, so they become --select args."""

    def test_leading_targets_become_select(self):
        assert get_args_for_ls(("models/a.sql", "b", "-t", "prod")) == [
            "ls",
            *_RESOURCE_TYPES,
            "--select",
            "models/a.sql",
            "--select",
            "b",
            "-t",
            "prod",
            *_OUTPUT,
        ]

    def test_target_after_single_value_flag_becomes_select(self):
        assert get_args_for_ls(("-t", "prod", "models/a.sql")) == [
            "ls",
            *_RESOURCE_TYPES,
            "-t",
            "prod",
            "--select",
            "models/a.sql",
            *_OUTPUT,
        ]

    def test_target_after_boolean_or_equals_form_becomes_select(self):
        for args, kept in (
            (("--defer", "models/a.sql"), ["--defer"]),
            (("--target=prod", "models/a.sql"), ["--target=prod"]),
            (("--threads=8", "models/a.sql"), []),
        ):
            assert get_args_for_ls(args) == [
                "ls",
                *_RESOURCE_TYPES,
                *kept,
                "--select",
                "models/a.sql",
                *_OUTPUT,
            ]

    def test_keeps_attached_short_options(self):
        assert get_args_for_ls(("-tprod", "-smodel_a", "models/b.sql")) == [
            "ls",
            *_RESOURCE_TYPES,
            "-tprod",
            "-smodel_a",
            "--select",
            "models/b.sql",
            *_OUTPUT,
        ]

    def test_negative_number_is_a_value_not_a_flag(self):
        assert get_args_for_ls(("--limit", "-1", "-s", "x")) == [
            "ls",
            *_RESOURCE_TYPES,
            "-s",
            "x",
            *_OUTPUT,
        ]

    def test_tokens_after_variadic_flags_stay_its_values(self):
        assert get_args_for_ls(("--select", "a", "b")) == [
            "ls",
            *_RESOURCE_TYPES,
            "--select",
            "a",
            "b",
            *_OUTPUT,
        ]

    def test_tokens_after_dropped_flags_are_dropped(self):
        """We can't tell a dropped flag's value from a target; dropping it at worst
        makes ls select more than the run, never less."""
        assert get_args_for_ls(("--sampled", "a", "b", "-s", "x")) == [
            "ls",
            *_RESOURCE_TYPES,
            "-s",
            "x",
            *_OUTPUT,
        ]


def test_allowlisted_flags_match_installed_dbt_ls():
    """On dbt 1.x, every allowlisted flag that build/run/test take must be taken by
    ls too, with the same arity. dbt 2.x has no click tree; checked by hand."""
    cli = pytest.importorskip("dbt.cli.main").cli
    commands = getattr(cli, "commands", None)
    if commands is None:
        pytest.skip("installed dbt has no click command tree")

    def params(name: str) -> dict:
        return {
            o: p for p in commands[name].params for o in (*p.opts, *p.secondary_opts)
        }

    run_opts = params("build") | params("run") | params("test")
    ls_params = params("list")
    for flag in LS_FLAGS & run_opts.keys():
        assert flag in ls_params, flag
        param = ls_params[flag]
        if getattr(param, "is_flag", False):
            assert flag in _LS_FLAGS_WITHOUT_VALUE, flag
        elif getattr(param, "multiple", False) or param.nargs != 1:
            assert flag in _LS_FLAGS_WITH_VALUES, flag
        else:
            assert flag in _LS_FLAGS_WITH_ONE_VALUE, flag
