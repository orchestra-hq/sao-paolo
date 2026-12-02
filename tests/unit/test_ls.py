import pytest

from src.orchestra_dbt.constants import RESOURCE_TYPES_TO_LS
from src.orchestra_dbt.ls import (
    _DROPPED_FLAGS_WITH_VALUE,
    _DROPPED_FLAGS_WITHOUT_VALUE,
    DBT_LS_ARGS_NOT_ACCEPTED,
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

    def test_single_value_flag_eats_only_one_token(self):
        assert get_args_for_ls(("--threads", "8", "models/a.sql")) == [
            "ls",
            *_RESOURCE_TYPES,
            "--select",
            "models/a.sql",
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

    def test_target_after_dropped_boolean_flag_is_kept(self):
        assert get_args_for_ls(("--full-refresh", "models/a.sql")) == [
            "ls",
            *_RESOURCE_TYPES,
            "--select",
            "models/a.sql",
            *_OUTPUT,
        ]

    def test_target_after_dropped_equals_form_is_kept(self):
        assert get_args_for_ls(("--threads=8", "models/a.sql")) == [
            "ls",
            *_RESOURCE_TYPES,
            "--select",
            "models/a.sql",
            *_OUTPUT,
        ]

    def test_target_after_kept_single_value_flag_becomes_select(self):
        assert get_args_for_ls(("-t", "prod", "models/a.sql")) == [
            "ls",
            *_RESOURCE_TYPES,
            "-t",
            "prod",
            "--select",
            "models/a.sql",
            *_OUTPUT,
        ]

    def test_target_after_kept_boolean_flag_becomes_select(self):
        assert get_args_for_ls(("--defer", "models/a.sql")) == [
            "ls",
            *_RESOURCE_TYPES,
            "--defer",
            "--select",
            "models/a.sql",
            *_OUTPUT,
        ]

    def test_negative_number_is_a_value_not_a_flag(self):
        assert get_args_for_ls(("--limit", "-1", "models/a.sql")) == [
            "ls",
            *_RESOURCE_TYPES,
            "--limit",
            "-1",
            "--select",
            "models/a.sql",
            *_OUTPUT,
        ]

    def test_tokens_after_kept_flags_pass_through(self):
        assert get_args_for_ls(("--select", "a", "b")) == [
            "ls",
            *_RESOURCE_TYPES,
            "--select",
            "a",
            "b",
            *_OUTPUT,
        ]


def test_value_and_no_value_flag_sets_are_disjoint():
    assert not (_DROPPED_FLAGS_WITHOUT_VALUE & _DROPPED_FLAGS_WITH_VALUE)


def test_stripped_flags_cover_every_build_only_option_in_installed_dbt():
    """Fails when a dbt bump adds a build/run/test option that ls lacks. dbt 2.x
    has no click command tree to compare against, so this only runs on 1.x."""
    cli = pytest.importorskip("dbt.cli.main").cli
    commands = getattr(cli, "commands", None)
    if commands is None:
        pytest.skip("installed dbt has no click command tree")

    def opts(name: str) -> set[str]:
        return {o for p in commands[name].params for o in (*p.opts, *p.secondary_opts)}

    build_only = (opts("build") | opts("run") | opts("test")) - opts("list")
    assert build_only <= DBT_LS_ARGS_NOT_ACCEPTED

    # A bare token after a dropped flag is its value or a positional target,
    # decided by which set the flag is in, so that has to match click.
    for name in ("build", "run", "test"):
        for param in commands[name].params:
            for opt in (*param.opts, *param.secondary_opts):
                if opt in build_only:
                    expected = (
                        _DROPPED_FLAGS_WITHOUT_VALUE
                        if getattr(param, "is_flag", False)
                        else _DROPPED_FLAGS_WITH_VALUE
                    )
                    assert opt in expected, opt
