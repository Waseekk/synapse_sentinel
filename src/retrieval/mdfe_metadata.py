"""
Metadata retrieval for config-driven platforms.

The Git retriever in ``ado_repo.py`` assumes the failing logic is a file it can
read. On MDFE that assumption breaks completely. The executing code is

    com.metlife.mdfe.processors.MdfeProcessor
    inside mdfe-azure-synapse-shaded-5.13.jar on ADLS

which is compiled Scala the agent cannot read and, more to the point, is not
where the behaviour is defined. The jar is a generic engine. What it does on any
given run comes from three places:

  1. mdfe.MDFECONFIGS.MetadataJson, keyed by AppId - the mapping definition
  2. the Delta target schema - where varchar(50) on DDS_AL_NEWFLD actually lives
  3. application_mdfe.properties on ADLS - environment wiring

None of those are in the Synapse Git repo. A retriever that only reads Git would
hand the model an empty corpus, the critic would reject every identifier for not
appearing in it, and the agent would file "no verified fix" on a fault whose
cause is one row of a config table.

This is the general case, not an MDFE quirk. Any metadata-driven ingestion
framework - and most enterprise ones are - puts its real logic in a table.
"""

from __future__ import annotations

import json
import logging

import psycopg

from src.core.redact import redact_code
from src.models import CodeRef

log = logging.getLogger(__name__)


class MdfeMetadataReader:
    """Reads the config that actually governs a mapping's behaviour.

    Connects with a read-only SQL login. The read-only guarantee extends here
    exactly as it does elsewhere: the credential has SELECT and nothing else, so
    no query this class could be induced to run can alter state.
    """

    def __init__(self, dsn: str, config_table: str = "mdfe.MDFECONFIGS") -> None:
        self.dsn = dsn
        self.config_table = config_table

    def _query(self, sql: str, params: tuple) -> list[dict]:
        with psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute("SET TRANSACTION READ ONLY")
            cur = conn.execute(sql, params)
            columns = [d[0] for d in cur.description]
            return [dict(zip(columns, row)) for row in cur.fetchall()]

    # ---------------- mapping definition ----------------

    def _metadata_doc(self, app_id: str) -> dict | str | None:
        """Query and parse MetadataJson for an AppId.

        Returns the parsed dict, the raw string if it failed to parse, or None
        if no row exists — shared by every reader that needs a mapping.
        """
        rows = self._query(
            f"SELECT MetadataJson FROM {self.config_table} WHERE AppId = %s LIMIT 1",
            (app_id,),
        )
        if not rows:
            log.warning("no MDFECONFIGS row for AppId %s", app_id)
            return None

        raw = rows[0].get("MetadataJson") or "{}"
        try:
            return json.loads(raw) if isinstance(raw, str) else raw
        except json.JSONDecodeError:
            return str(raw)

    def _matched_mappings(self, doc: dict, mapping_id: str | None) -> list[dict]:
        mappings = doc.get("mappings") or doc.get("Mappings") or [doc]
        if mapping_id:
            matched = [
                m for m in mappings
                if str(m.get("mappingId") or m.get("MappingId") or "") == mapping_id
            ]
            if matched:
                mappings = matched
        return mappings

    def mapping_config(self, app_id: str, mapping_id: str | None = None) -> list[CodeRef]:
        """The MetadataJson for an AppId, narrowed to the failing mapping.

        A single AppId can carry dozens of mappings. Handing the model all of
        them buries the one that failed, so when the log names a mapping id the
        JSON is sliced down to it.
        """
        doc = self._metadata_doc(app_id)
        if doc is None:
            return []
        if isinstance(doc, str):
            return [CodeRef(path=f"MDFECONFIGS[{app_id}]", content=redact_code(doc),
                            source="mdfe_config")]

        refs: list[CodeRef] = []
        for mapping in self._matched_mappings(doc, mapping_id):
            name = mapping.get("mappingId") or mapping.get("MappingId") or app_id
            refs.append(
                CodeRef(
                    path=f"MDFECONFIGS[{app_id}]",
                    locator=f"mapping {name}",
                    content=redact_code(json.dumps(mapping, indent=2)[:6000]),
                    source="mdfe_config",
                )
            )
        return refs

    def target_table_for(self, app_id: str, mapping_id: str | None = None) -> str | None:
        """The sink table named in the mapping's own config.

        The driver log for a config-driven mapping does not reliably print the
        target table (tests/fixtures/mdfe_lldalpmfbd_cdz1.log never mentions
        one), so ErrorEnvelope.target_table is never set by ingest. The mapping
        definition — already fetched by mapping_config() — is the one place
        this reliably lives.
        """
        doc = self._metadata_doc(app_id)
        if not isinstance(doc, dict):
            return None
        for mapping in self._matched_mappings(doc, mapping_id):
            table = mapping.get("targetTable") or mapping.get("TargetTable")
            if table:
                return table
        return None

    # ---------------- target schema ----------------

    def target_schema(self, table: str) -> CodeRef | None:
        """Column types for the sink table.

        This is the single most important artifact for a length, type or
        nullability failure, and it exists in no repository. Without it the
        model is guessing at what varchar(50) applies to.
        """
        schema, _, name = table.rpartition(".")
        rows = self._query(
            """
            SELECT column_name, data_type, character_maximum_length, is_nullable
              FROM information_schema.columns
             WHERE table_name = %s AND (%s = '' OR table_schema = %s)
             ORDER BY ordinal_position
            """,
            (name, schema, schema),
        )
        if not rows:
            log.warning("no schema found for %s", table)
            return None

        lines = [f"-- target schema: {table}"]
        for row in rows:
            length = row.get("character_maximum_length")
            declared = row["data_type"] + (f"({length})" if length else "")
            null = "NULL" if row.get("is_nullable") == "YES" else "NOT NULL"
            lines.append(f"{row['column_name']:<24} {declared:<18} {null}")

        return CodeRef(
            path=table,
            locator="target schema",
            content="\n".join(lines),
            source="delta_schema",
        )

    def narrow_columns(self, table: str, threshold: int = 100) -> list[str]:
        """Columns whose declared width is a plausible overflow candidate.

        Gives the critic something concrete to check a length-related suggestion
        against, rather than trusting the model's claim about which column is
        constrained.
        """
        schema, _, name = table.rpartition(".")
        rows = self._query(
            """
            SELECT column_name, character_maximum_length
              FROM information_schema.columns
             WHERE table_name = %s AND (%s = '' OR table_schema = %s)
               AND character_maximum_length IS NOT NULL
               AND character_maximum_length <= %s
            """,
            (name, schema, schema, threshold),
        )
        return [f"{r['column_name']}({r['character_maximum_length']})" for r in rows]


class TransformQueryRef:
    """Wraps the transformation SQL recovered from the log itself.

    When a framework generates SQL at runtime, the log is the only place that
    SQL exists in readable form. It is not in Git and not in the config table -
    the config holds the mapping rules, the engine builds the query. Feeding it
    to the model as a first-class artifact, rather than leaving it buried in the
    log tail, is what lets the diagnosis reason about which expressions touch
    the failing column.
    """

    @staticmethod
    def from_log(query: str) -> CodeRef:
        return CodeRef(
            path="<generated by MdfeProcessor at runtime>",
            locator="transformation query",
            content=redact_code(query[:6000]),
            source="runtime_log",
        )
