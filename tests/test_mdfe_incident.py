"""
Regression tests built from a real MDFE failure (2026-08-01, LLDALPMFBD_CDZ1).

Each of these encodes a gap the first version of the system had. They exist so
those gaps cannot come back.
"""

import pathlib

from src.core import fingerprint as fp
from src.core.log_context import extract, severity_floor

LOG = (pathlib.Path(__file__).parent / "fixtures" / "mdfe_lldalpmfbd_cdz1.log").read_text()

ERR_NEWFLD = (
    "[DELTA_EXCEED_CHAR_VARCHAR_LIMIT] Exceeds char/varchar type length limitation. "
    "Failed check: (isnull('DDS_AL_NEWFLD') OR (length('DDS_AL_NEWFLD') <= 50))."
)
ERR_OLDFLD = ERR_NEWFLD.replace("NEWFLD", "OLDFLD")


def _fp(message: str, mapping: str = "LLDALPMFBD_CDZ1") -> str:
    return fp.compute(
        pipeline_name=mapping, activity_name="delta_sink",
        error_code=None, error_message=message,
    )


# ---------- gap 3: quoted identifiers were being erased ----------

def test_column_name_survives_normalization():
    """The failing column is the most discriminating token in the message."""
    assert "dds_al_newfld" in fp.normalize(ERR_NEWFLD)


def test_different_columns_are_different_incidents():
    """Different column, different owner, different fix. Must not collapse."""
    assert _fp(ERR_NEWFLD) != _fp(ERR_OLDFLD)


def test_same_column_different_mapping_stays_separate():
    assert _fp(ERR_NEWFLD, "LLDALPMFBD_CDZ1") != _fp(ERR_NEWFLD, "LLDALPMFBD_CDZ2")


def test_identical_fault_still_collapses():
    """The dedup guarantee must survive the identifier fix."""
    assert _fp(ERR_NEWFLD) == _fp(ERR_NEWFLD)


# ---------- gap 2: severity was read from the error line alone ----------

def test_error_line_is_found():
    ctx = extract(LOG)
    assert "DELTA_EXCEED_CHAR_VARCHAR_LIMIT" in ctx.error_line


def test_truncate_before_failure_is_detected():
    """The eight-minute gap between truncate and failure is the whole incident."""
    ctx = extract(LOG)
    assert ctx.destructive_before_failure
    assert ctx.seconds_since_destructive > 400          # ~457s in this run


def test_severity_floor_is_critical_not_medium():
    """A varchar overflow reads as medium. After a committed truncate it isn't."""
    assert severity_floor(extract(LOG)) == "critical"


def test_missing_dq_rules_is_captured():
    ctx = extract(LOG)
    assert "no_dq_rules" in ctx.signals
    assert any("data quality" in note.lower() for note in ctx.notes)


def test_no_primary_key_blocks_merge_recovery():
    assert "no_primary_key" in extract(LOG).signals


def test_row_count_and_ids_extracted():
    ctx = extract(LOG)
    assert ctx.row_count == 67361764
    assert ctx.mapping_id == "LLDALPMFBD_CDZ1"
    assert ctx.app_id == "bdp_agent_bd_dataplatform_general"


def test_csv_parse_config_captured():
    """Delimiter and escape settings are needed to rule out field-shift corruption."""
    config = extract(LOG).signals.get("csv_source_config", "")
    assert "delimiter" in config and "escape" in config


def test_transform_query_captured_for_the_failing_column():
    ctx = extract(LOG)
    query = ctx.signals.get("transform_query", "")
    assert "DDS_AL_NEWFLD" in query
    # only trim/coalesce touch it - no length enforcement anywhere
    assert "substring" not in query.lower()


def test_prompt_block_leads_with_blast_radius():
    block = extract(LOG).as_prompt_block()
    assert "DESTRUCTIVE OPERATION COMMITTED" in block
    assert "67,361,764" in block
