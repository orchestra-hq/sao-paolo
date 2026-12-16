import re
from hashlib import sha256
from os.path import getsize

from .constants import MAX_SEED_SIZE_BYTES
from .logger import log_error, log_warn
from .utils import load_seed_bytes

_JINJA_OPENERS = ("{{", "{%", "{#")
_JINJA_CLOSERS = {"{{": "}}", "{%": "%}"}
# Opening delimiter of a dollar-quoted string: `$$` or `$tag$`.
_DOLLAR_QUOTE = re.compile(r"\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$")
_RAW_TAG = re.compile(r"\{%[+-]?\s*raw\s*[+-]?%\}")


class _UnsupportedSql(Exception):
    """Raised when the SQL can't be normalised safely; the raw hash is used instead."""


def _jinja_block_end(raw_code: str, start: int, closer: str) -> int:
    """Index just past the `closer` of the Jinja block opened at `start`.

    Skips Jinja string literals (with backslash escapes), so a closer inside a
    string doesn't end the block.
    """
    i = start + 2
    while i < len(raw_code):
        char = raw_code[i]
        if char in "'\"":
            i += 1
            while i < len(raw_code) and raw_code[i] != char:
                i += 2 if raw_code[i] == "\\" else 1
            if i >= len(raw_code):
                raise _UnsupportedSql("unterminated string in Jinja block")
            i += 1
            continue
        if raw_code.startswith(closer, i):
            return i + len(closer)
        i += 1
    raise _UnsupportedSql("unterminated Jinja block")


def _sql_quoted_end(raw_code: str, start: int) -> int:
    """Index just past the quoted string or identifier starting at `start`.

    A doubled quote is an escaped quote. Backslashes and Jinja inside quotes are
    dialect- or render-dependent, so they make the SQL unsupported.
    """
    quote = raw_code[start]
    i = start + 1
    while i < len(raw_code):
        char = raw_code[i]
        if char == "\\" or raw_code.startswith(_JINJA_OPENERS, i):
            raise _UnsupportedSql("backslash or Jinja inside a quoted string")
        if char == quote:
            if raw_code.startswith(quote * 2, i) and quote != "`":
                i += 2
                continue
            return i + 1
        i += 1
    raise _UnsupportedSql("unterminated quoted string")


def _check_sql_comment(comment: str) -> None:
    # Jinja renders inside SQL comments (`-- {{ config(...) }}` still runs), so
    # dropping such a comment could hide a real change.
    if any(opener in comment for opener in _JINJA_OPENERS):
        raise _UnsupportedSql("Jinja inside a SQL comment")


def normalise_model_sql(raw_code: str) -> str | None:
    """`raw_code` without comments and with whitespace collapsed, or None if it
    can't be normalised safely.

    Drops `{# #}`, `--` and `/* */` comments, and collapses each run of
    whitespace (comments included) to one space. Quoted strings, quoted
    identifiers and `{{ }}` / `{% %}` blocks are kept exactly, so a `--` inside
    them is not a comment. Deliberately conservative: anything ambiguous, such
    as backslashes in quotes, Jinja inside quotes or SQL comments, nested
    block comments, dollar quoting or `{% raw %}`, returns None.
    """
    out: list[str] = []
    pending_space = False

    def emit(token: str) -> None:
        nonlocal pending_space
        if pending_space and out:
            out.append(" ")
        pending_space = False
        out.append(token)

    try:
        i = 0
        while i < len(raw_code):
            char = raw_code[i]
            if char.isspace():
                pending_space = True
                i += 1
            elif raw_code.startswith("{#", i):
                end = raw_code.find("#}", i + 2)
                if end == -1:
                    raise _UnsupportedSql("unterminated Jinja comment")
                pending_space = True
                i = end + 2
            elif raw_code.startswith(("{{", "{%"), i):
                end = _jinja_block_end(raw_code, i, _JINJA_CLOSERS[raw_code[i : i + 2]])
                block = raw_code[i:end]
                if _RAW_TAG.fullmatch(block):
                    raise _UnsupportedSql("{% raw %} block")
                emit(block)
                i = end
            elif char in "'\"`":
                end = _sql_quoted_end(raw_code, i)
                emit(raw_code[i:end])
                i = end
            elif raw_code.startswith("--", i):
                end = raw_code.find("\n", i)
                end = len(raw_code) if end == -1 else end
                _check_sql_comment(raw_code[i:end])
                pending_space = True
                i = end
            elif raw_code.startswith("/*", i):
                end = raw_code.find("*/", i + 2)
                if end == -1:
                    raise _UnsupportedSql("unterminated block comment")
                if "/*" in raw_code[i + 2 : end]:
                    # Some dialects nest block comments, others don't.
                    raise _UnsupportedSql("nested block comment")
                _check_sql_comment(raw_code[i : end + 2])
                pending_space = True
                i = end + 2
            elif _DOLLAR_QUOTE.match(raw_code, i):
                # Dollar quoting (`$$ ... $$`, `$tag$ ... $tag$`) holds code whose
                # comments we can't tell from the outer SQL's.
                raise _UnsupportedSql("dollar quoting")
            else:
                emit(char)
                i += 1
    except _UnsupportedSql:
        return None
    return "".join(out)


def _v1_raw_code_checksum(raw_code: str) -> str:
    """dbt 1.x's model checksum, recomputed from `raw_code` on any engine."""
    return sha256(raw_code.strip().encode()).hexdigest()


def _normalised_sql_checksum(raw_code: str) -> str:
    """Ignores comment and whitespace edits; the raw hash when SQL can't be
    normalised safely."""
    normalised = normalise_model_sql(raw_code)
    if normalised is None:
        return _v1_raw_code_checksum(raw_code)
    return sha256(normalised.encode()).hexdigest()


# Model checksum formulas, current first. State matching a later (legacy)
# formula counts as unchanged, and its stored checksum is migrated to the
# current one. To change the formula, put the new one first and keep the old
# ones after it. Rows only migrate when a run sees their model, so drop a legacy
# formula only at a major release.
# TODO: drop the v1 fallback at the next major release.
_MODEL_CHECKSUM_FORMULAS = (_normalised_sql_checksum, _v1_raw_code_checksum)


def model_checksums(raw_code: str) -> list[str]:
    """Checksums of a model under each formula, current first, deduplicated."""
    checksums: list[str] = []
    for formula in _MODEL_CHECKSUM_FORMULAS:
        checksum = formula(raw_code)
        if checksum not in checksums:
            checksums.append(checksum)
    return checksums


def calculate_checksum(
    resource_type: str, node_checksum: str, file_path: str, raw_code: str
) -> str | None:
    if resource_type == "model":
        # Computed from raw_code, not dbt's checksum: 2.x hashes differently,
        # which would rebuild every model.
        return model_checksums(raw_code)[0]
    if resource_type != "seed":
        return node_checksum

    try:
        file_size = getsize(file_path)
        if file_size > MAX_SEED_SIZE_BYTES:
            log_warn(
                f"Seed file {file_path} ({file_size / 1024 / 1024:.2f}MB) is over "
                f"{MAX_SEED_SIZE_BYTES / 1024 / 1024:.2f}MB. Skipping checksum."
            )
            return None
        return sha256(load_seed_bytes(file_path)).hexdigest()
    except FileNotFoundError:
        log_error(f"Seed file {file_path} not found. Cannot check state for this node.")
        return None


def legacy_checksums(resource_type: str, raw_code: str) -> list[str]:
    """Checksums from earlier formulas that still count as unchanged."""
    if resource_type != "model":
        return []
    return model_checksums(raw_code)[1:]
