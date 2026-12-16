from unittest.mock import patch

import pytest

from src.orchestra_dbt.checksum import (
    calculate_checksum,
    legacy_checksums,
    normalise_model_sql,
)


def _model_checksum(raw_code: str) -> str | None:
    return calculate_checksum("model", "ignored", "m.sql", raw_code)


class TestCalculateChecksum:
    def test_calculate_checksum_model_ignores_whitespace_and_keeps_v1_as_legacy(self):
        """The tutorial's `stg_events`: dbt 1.11 checksums it as `a3286f3d...`, dbt
        2.0 as `0dce794b...`, and both manifests carry the same `raw_code`. With no
        comments, the normalised checksum equals dbt 2.0's own."""
        raw_code = (
            "select\n    id,\n    amount,\n    event_at,\n    customer_id\n"
            "from {{ ref('raw_events') }}\n"
        )
        assert (
            calculate_checksum(
                resource_type="model",
                node_checksum="ignored",
                file_path="models/staging/stg_events.sql",
                raw_code=raw_code,
            )
            == "0dce794bbc692bdc175e8b942a9dce825d15c16631f3bd76c836ed032eae04c1"
        )
        assert legacy_checksums("model", raw_code) == [
            "a3286f3de1c27c8f4289109a8c85ee5c8f757e77e268541020503fb45975bfae"
        ]

    def test_legacy_checksums_only_for_models(self):
        assert legacy_checksums("seed", "select 1") == []
        # Already normalised: both formulas agree, so there is nothing to migrate.
        assert legacy_checksums("model", "select 1") == []

    def test_calculate_checksum_snapshot_uses_node_checksum(self):
        assert (
            calculate_checksum(
                resource_type="snapshot",
                node_checksum="123",
                file_path="test.csv",
                raw_code="",
            )
            == "123"
        )

    def test_calculate_checksum_seed_file_not_found(self, capsys):
        assert (
            calculate_checksum(
                resource_type="seed",
                node_checksum="123",
                file_path="test.csv",
                raw_code="",
            )
            is None
        )
        assert (
            "Seed file test.csv not found. Cannot check state for this node."
            in capsys.readouterr().out
        )

    @patch("src.orchestra_dbt.checksum.load_seed_bytes")
    @patch("src.orchestra_dbt.checksum.getsize")
    def test_calculate_checksum_seed(self, mock_getsize, mock_load_seed_bytes):
        mock_getsize.return_value = 1024
        mock_load_seed_bytes.return_value = (
            b"seed_id,seed_value\n1,alpha\n2,beta\n3,gamma"
        )
        assert (
            calculate_checksum(
                resource_type="seed",
                node_checksum="123",
                file_path="test.csv",
                raw_code="",
            )
            == "6d6b2c0c1b1207ba1b98ef592df4f2afd93736f602741903a61f7e3614433634"
        )

    @patch("src.orchestra_dbt.checksum.getsize")
    def test_calculate_checksum_seed_over_100mb_skipped(self, mock_getsize, capsys):
        mock_getsize.return_value = (150 * 1024 * 1024) + 1
        assert (
            calculate_checksum(
                resource_type="seed",
                node_checksum="123",
                file_path="large.csv",
                raw_code="",
            )
            is None
        )
        assert (
            "Seed file large.csv (150.00MB) is over 100.00MB. Skipping checksum."
            in capsys.readouterr().out
        )


class TestNormaliseModelSql:
    BASE = "select id, 'a' as b\nfrom {{ ref('x') }}\nwhere c = 1"

    @pytest.mark.parametrize(
        "edited",
        [
            "select   id,\t'a' as b\n\n\nfrom {{ ref('x') }} where c = 1\n",
            "-- header\nselect id, 'a' as b -- trailing\nfrom {{ ref('x') }}\nwhere c = 1",
            "/* block\n comment */select id, 'a' as b\nfrom {{ ref('x') }}/**/where c = 1",
            "{# jinja\n comment #}select id, 'a' as b\nfrom {{ ref('x') }}\nwhere c = 1",
            "select id, 'a' as b {# {{ ref('old') }} #}\nfrom {{ ref('x') }}\nwhere c = 1",
        ],
        ids=[
            "whitespace",
            "line-comment",
            "block-comment",
            "jinja-comment",
            "jinja-in-jinja-comment",
        ],
    )
    def test_formatting_only_edits_keep_checksum(self, edited: str):
        assert _model_checksum(edited) == _model_checksum(self.BASE)

    @pytest.mark.parametrize(
        "edited",
        [
            "select id, 'a' as b\nfrom {{ ref('x') }}\nwhere c = 2",
            "select id, 'a  ' as b\nfrom {{ ref('x') }}\nwhere c = 1",
            "select id, 'a' as b\nfrom {{ ref('y') }}\nwhere c = 1",
            "select id, 'a' as b\nfrom {{ ref( 'x') }}\nwhere c = 1",
            "select idx, 'a' as b\nfrom {{ ref('x') }}\nwhere c = 1",
        ],
        ids=[
            "literal",
            "whitespace-in-string",
            "ref",
            "whitespace-in-jinja",
            "identifier",
        ],
    )
    def test_real_edits_change_checksum(self, edited: str):
        assert _model_checksum(edited) != _model_checksum(self.BASE)

    def test_comment_markers_inside_strings_are_kept(self):
        assert normalise_model_sql("select '--not a comment', \"/*x*/\"") == (
            "select '--not a comment', \"/*x*/\""
        )
        assert _model_checksum("select '-- a'") != _model_checksum("select '-- b'")
        assert normalise_model_sql("select 'it''s -- here'  -- gone") == (
            "select 'it''s -- here'"
        )

    def test_comment_markers_inside_jinja_are_kept(self):
        assert normalise_model_sql("{{ var('--x', \"%}\") }}  -- c") == (
            "{{ var('--x', \"%}\") }}"
        )

    def test_jinja_names_starting_with_raw_are_normalised(self):
        assert normalise_model_sql("select * from {{ raw_table }}  -- c") == (
            "select * from {{ raw_table }}"
        )

    def test_comment_is_a_token_separator(self):
        assert normalise_model_sql("a/*x*/b") == "a b"
        assert normalise_model_sql("a--x\nb") == "a b"

    @pytest.mark.parametrize(
        "raw_code",
        [
            "select 'it\\'s -- here'",  # backslash escape: dialect-dependent
            "select '{{ var(\"x\") }}'",  # Jinja inside a quoted string
            "select 1 -- {{ config(materialized='table') }}",  # Jinja renders here
            "select 1 /* {% if x %} */",
            "create function f() as $$ select 1 -- c $$",
            "create function f() as $body1$ select 1 -- c $body1$",
            "{% raw %} -- x {% endraw %}",
            "{%- raw -%} -- x {%- endraw -%}",
            "{%+ raw +%} -- x {%+ endraw +%}",
            "select 1 /* outer /* inner */ still comment */",
            "select 'unterminated",
            "select 1 /* unterminated",
            "{# unterminated",
            "{{ unterminated",
        ],
    )
    def test_ambiguous_sql_falls_back_to_raw_hash(self, raw_code: str):
        assert normalise_model_sql(raw_code) is None
        assert legacy_checksums("model", raw_code) == []
        # Fallback still notices comment edits, as before this change.
        assert _model_checksum(raw_code) != _model_checksum(raw_code + " -- x")
