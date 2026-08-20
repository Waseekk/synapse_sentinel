"""
Regression test for a gap found running the live demo against a real MDFE
incident: ErrorEnvelope.target_table is never set anywhere in the ingest path
(the driver log doesn't reliably print a target table name), so retrieve()'s
``if env.target_table`` guard silently skipped the Delta target schema — the
one artifact a length/type-overflow fault actually needs to verify a fix
against. This pins retrieve() to derive the target table from the mapping
config it already fetches, instead of trusting a field nothing populates.
"""

from __future__ import annotations

from datetime import UTC, datetime

from src.agent.graph import retrieve
from src.models import CodeRef, ErrorEnvelope

APP_ID = "bdp_agent_bd_dataplatform_general"
MAPPING_ID = "LLDALPMFBD_CDZ1"


class _FakeMdfe:
    def mapping_config(self, app_id, mapping_id=None):
        return [CodeRef(
            path=f"MDFECONFIGS[{app_id}]",
            locator=f"mapping {mapping_id}",
            content='{"targetTable": "silver.dds_al"}',
            source="mdfe_config",
        )]

    def target_table_for(self, app_id, mapping_id=None):
        assert (app_id, mapping_id) == (APP_ID, MAPPING_ID)
        return "silver.dds_al"

    def target_schema(self, table):
        assert table == "silver.dds_al"
        return CodeRef(path=table, locator="target schema",
                        content="DDS_AL_NEWFLD varchar(50) NULL", source="delta_schema")


class _FakeStore:
    def similar_resolved(self, pipeline, category, limit=3):
        return []


def _envelope(target_table: str | None = None) -> ErrorEnvelope:
    return ErrorEnvelope(
        run_id="run-1",
        pipeline_name=MAPPING_ID,
        error_message="Exceeds char/varchar type length limitation.",
        failed_at=datetime(2026, 8, 1, tzinfo=UTC),
        mdfe_app_id=APP_ID,
        mdfe_mapping_id=MAPPING_ID,
        target_table=target_table,
    )


def test_retrieve_fetches_target_schema_without_envelope_target_table():
    state = {"envelope": _envelope(target_table=None)}
    result = retrieve(state, repo=None, store=_FakeStore(), mdfe=_FakeMdfe())

    sources = [ref.source for ref in result["code_refs"]]
    assert "delta_schema" in sources


def test_retrieve_prefers_explicit_envelope_target_table_over_derived():
    """If ingest is ever extended to set target_table directly, that value
    wins and the derivation query is skipped entirely."""

    class _StrictMdfe(_FakeMdfe):
        def target_table_for(self, app_id, mapping_id=None):
            raise AssertionError("should not be called when env.target_table is already set")

        def target_schema(self, table):
            assert table == "gold.explicit"
            return CodeRef(path=table, content="x", source="delta_schema")

    state = {"envelope": _envelope(target_table="gold.explicit")}
    result = retrieve(state, repo=None, store=_FakeStore(), mdfe=_StrictMdfe())

    sources = [ref.source for ref in result["code_refs"]]
    assert "delta_schema" in sources
