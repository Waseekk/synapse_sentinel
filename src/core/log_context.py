"""
Preceding-event extraction from driver logs.

The MDFE incident of 2026-08-01 is the argument for this module. The error line
says a varchar limit was exceeded. Read alone, that is a medium-severity data
quality fault: one bad row, fix the row or widen the column.

Eight minutes earlier the same log says:

    09:29:48  Do TRUNCATE + APPEND
    09:29:50  Truncating table.
    09:37:27  ERROR [DELTA_EXCEED_CHAR_VARCHAR_LIMIT] ...

Truncate committed. The write that was supposed to refill the table did not.
The target is empty and downstream consumers read zero rows rather than an
error. That is a critical availability incident, and nothing in the error line
says so.

So severity cannot be derived from the error text. It has to be derived from
what the job had already done when it died.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime

LOG_LINE = re.compile(
    r"^(?P<ts>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}[.,]\d+)\s*"
    r"\[\s*(?P<level>INFO|WARN|ERROR|DEBUG|FATAL)\s*\]\s*:?\s*"
    r"(?P<body>.*)$"
)


@dataclass(frozen=True)
class Signal:
    """A log event that changes how a downstream failure should be read."""

    key: str
    pattern: re.Pattern[str]
    note: str
    destructive: bool = False


# Events that alter blast radius or explain the fault. Each is matched against
# the INFO stream that preceded the error.
SIGNALS: tuple[Signal, ...] = (
    Signal(
        "truncate_committed",
        re.compile(r"(?i)\btruncating table\b"),
        "Target table was truncated before the failing write. If the write did "
        "not commit, the table is empty now.",
        destructive=True,
    ),
    Signal(
        "sink_mode_truncate_append",
        re.compile(r"(?i)\bdo\s+truncate\s*\+\s*append\b"),
        "Sink runs TRUNCATE + APPEND, which is not atomic: the delete commits "
        "before the insert is attempted.",
        destructive=True,
    ),
    Signal(
        "overwrite_mode",
        re.compile(r"(?i)\b(mode\s*[:=]?\s*overwrite|overwriteSchema)\b"),
        "Sink overwrites the target.",
        destructive=True,
    ),
    Signal(
        "no_dq_rules",
        re.compile(r"(?i)\bDQ rules doesn'?t exist\b"),
        "No data quality rules are registered for this mapping, so nothing "
        "validated the data before the sink stage.",
    ),
    Signal(
        "no_primary_key",
        re.compile(r"(?i)Primary Key Columns\s*::\s*List\(\s*\)"),
        "No primary key columns configured, so a merge-based recovery is not "
        "available for this target.",
    ),
    Signal(
        "row_count",
        re.compile(r"(?i)(?:Source Stage )?Dataframe count\s*::\s*(\d+)"),
        "Row count at source.",
    ),
    Signal(
        "csv_source_config",
        re.compile(r"(?i)Requested CSV source configs\s*-\s*(.+)$"),
        "CSV parse settings. A delimiter or escape mismatch shifts fields and "
        "can push unexpected content into a narrow column.",
    ),
    Signal(
        "transform_query",
        re.compile(r"(?i)Transformation-RulesQuery\s*::\s*(.+)$"),
        "The transformation SQL actually applied.",
    ),
    Signal(
        "mapping_id",
        re.compile(r"(?i)Executing mapping id\s*::\s*(\S+)"),
        "Mapping under execution.",
    ),
    Signal(
        "app_id",
        re.compile(r"(?i)Read config Json for App Id\s*::\s*(\S+)"),
        "MDFE application id, the key into MDFECONFIGS.",
    ),
    Signal(
        "audit_written",
        re.compile(r"(?i)Completed audit-data writing to (\S+)"),
        "Audit row was written despite the failure, so the audit table will "
        "show this run without showing the data loss.",
    ),
)


@dataclass
class LogContext:
    """Everything the error line does not tell you."""

    error_line: str
    error_at: datetime | None = None
    preceding: list[str] = field(default_factory=list)
    signals: dict[str, str] = field(default_factory=dict)
    notes: list[str] = field(default_factory=list)
    destructive_before_failure: bool = False
    seconds_since_destructive: float | None = None
    mapping_id: str | None = None
    app_id: str | None = None
    row_count: int | None = None

    def as_prompt_block(self) -> str:
        lines = ["## What the job had already done when it failed"]
        if self.mapping_id:
            lines.append(f"mapping: {self.mapping_id}")
        if self.app_id:
            lines.append(f"app id: {self.app_id}")
        if self.row_count is not None:
            lines.append(f"source rows: {self.row_count:,}")
        if self.destructive_before_failure:
            gap = (
                f" ({self.seconds_since_destructive:.0f}s before the error)"
                if self.seconds_since_destructive is not None
                else ""
            )
            lines.append(f"DESTRUCTIVE OPERATION COMMITTED{gap}")
        lines += [f"- {note}" for note in self.notes]

        if self.preceding:
            lines += ["", "### Preceding log lines", "```", *self.preceding[-60:], "```"]
        return "\n".join(lines)


def _parse_ts(raw: str) -> datetime | None:
    try:
        return datetime.strptime(raw.replace(",", "."), "%Y-%m-%d %H:%M:%S.%f")
    except ValueError:
        return None


def extract(log_text: str, window: int = 200) -> LogContext:
    """Find the last error and reconstruct what led to it.

    ``window`` bounds how many preceding lines are retained. Driver logs run to
    tens of thousands of lines; the last couple of hundred before the failure
    carry effectively all the signal, and anything more just dilutes the prompt.
    """
    lines = log_text.splitlines()

    error_index = None
    for index in range(len(lines) - 1, -1, -1):
        match = LOG_LINE.match(lines[index].strip())
        if match and match.group("level") in {"ERROR", "FATAL"}:
            error_index = index
            break

    if error_index is None:
        return LogContext(error_line="", preceding=lines[-window:])

    # An error message can wrap across lines until the next timestamped entry.
    error_parts = [lines[error_index].strip()]
    for follow in lines[error_index + 1 : error_index + 6]:
        if LOG_LINE.match(follow.strip()):
            break
        if follow.strip():
            error_parts.append(follow.strip())

    error_match = LOG_LINE.match(lines[error_index].strip())
    error_at = _parse_ts(error_match.group("ts")) if error_match else None

    preceding = [line.rstrip() for line in lines[max(0, error_index - window) : error_index]]

    ctx = LogContext(
        error_line=" ".join(error_parts),
        error_at=error_at,
        preceding=preceding,
    )

    last_destructive_at: datetime | None = None

    for line in preceding:
        stripped = line.strip()
        match = LOG_LINE.match(stripped)
        body = match.group("body") if match else stripped
        line_at = _parse_ts(match.group("ts")) if match else None

        for signal in SIGNALS:
            found = signal.pattern.search(body)
            if not found:
                continue

            captured = found.group(1) if found.groups() else body.strip()
            ctx.signals[signal.key] = captured[:2000]

            if signal.note not in ctx.notes:
                ctx.notes.append(signal.note)

            if signal.destructive:
                ctx.destructive_before_failure = True
                if line_at:
                    last_destructive_at = line_at

    if last_destructive_at and error_at:
        ctx.seconds_since_destructive = (error_at - last_destructive_at).total_seconds()

    ctx.mapping_id = ctx.signals.get("mapping_id")
    ctx.app_id = ctx.signals.get("app_id")
    if "row_count" in ctx.signals:
        digits = re.sub(r"\D", "", ctx.signals["row_count"])
        ctx.row_count = int(digits) if digits else None

    return ctx


def severity_floor(ctx: LogContext) -> str | None:
    """Minimum severity implied by what the job did, regardless of error text.

    The agent may raise severity above this. It may not lower it.
    """
    if ctx.destructive_before_failure:
        return "critical"
    if ctx.signals.get("no_dq_rules"):
        return "high"
    return None
