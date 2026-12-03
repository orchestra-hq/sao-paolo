from collections.abc import Callable
from hashlib import sha256
from os.path import getsize

from .constants import MAX_SEED_SIZE_BYTES
from .logger import log_error, log_warn
from .utils import load_seed_bytes

# A model checksum formula: (raw_code, dbt's node checksum) -> checksum.
ModelChecksumFormula = Callable[[str, str], str]


def _v1_raw_code_checksum(raw_code: str, node_checksum: str) -> str:
    """dbt 1.x's model checksum, recomputed from `raw_code` on any engine."""
    return sha256(raw_code.strip().encode()).hexdigest()


def _dbt_native_checksum(raw_code: str, node_checksum: str) -> str:
    return node_checksum


def model_checksum_formulas(dbt_v2: bool) -> tuple[ModelChecksumFormula, ...]:
    """Model checksum formulas, current first.

    State matching a later (legacy) formula counts as unchanged, and its stored
    checksum is migrated to the current formula. To change the formula, put the
    new one first and keep the old ones after it. Drop a legacy formula once
    state has migrated (at a major release), since rows only migrate when a run
    sees their model.
    """
    if dbt_v2:
        # TODO: drop the v1 fallback at a major release or with dbt 1.x support.
        return (_dbt_native_checksum, _v1_raw_code_checksum)
    # On dbt 1.x dbt's own checksum equals the v1 formula, so nothing changes.
    return (_v1_raw_code_checksum,)


def model_checksums(raw_code: str, node_checksum: str, dbt_v2: bool) -> list[str]:
    """Checksums of a model under each formula, current first, deduplicated."""
    checksums: list[str] = []
    for formula in model_checksum_formulas(dbt_v2):
        checksum = formula(raw_code, node_checksum)
        if checksum not in checksums:
            checksums.append(checksum)
    return checksums


def calculate_checksum(
    resource_type: str,
    node_checksum: str,
    file_path: str,
    raw_code: str,
    dbt_v2: bool = False,
) -> str | None:
    if resource_type == "model":
        return model_checksums(raw_code, node_checksum, dbt_v2)[0]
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


def legacy_checksums(
    resource_type: str, node_checksum: str, raw_code: str, dbt_v2: bool = False
) -> list[str]:
    """Checksums from earlier formulas that still count as unchanged."""
    if resource_type != "model":
        return []
    return model_checksums(raw_code, node_checksum, dbt_v2)[1:]
