"""
Redaction, applied before any error text leaves the ingest stage.

Synapse error messages routinely quote the data that broke the job. A failed
type conversion prints the offending value; a merge violation prints the
duplicate key; a Copy activity prints the bad row. In an insurance workspace
that means policy numbers, national IDs and customer names travel inside the
error string.

This runs ahead of the model, not inside it. The model never sees the raw text.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

# Order matters: the specific patterns run before the generic digit-run rule,
# otherwise everything collapses into <NUMBER> and the diagnosis loses meaning.
_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    ("<EMAIL>", re.compile(r"\b[\w.+-]+@[\w-]+\.[\w.-]+\b")),
    ("<NID>", re.compile(r"\b\d{10}\b|\b\d{13}\b|\b\d{17}\b")),          # BD national ID forms
    ("<PHONE>", re.compile(r"\b(?:\+?88)?01[3-9]\d{8}\b")),
    ("<CARD>", re.compile(r"\b(?:\d[ -]*?){13,19}\b")),
    ("<POLICY>", re.compile(r"\b[A-Z]{2,4}[-/]?\d{6,12}\b")),
    ("<IBAN>", re.compile(r"\b[A-Z]{2}\d{2}[A-Z0-9]{10,30}\b")),
    ("<DATE>", re.compile(r"\b\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?Z?)?")),
]

# Values Synapse quotes back at you when a row fails.
_QUOTED_VALUE = re.compile(
    r"(?i)\b(value|column value|input string|key|row|literal)\b\s*[:=]?\s*['\"]([^'\"]{1,200})['\"]"
)

# Long numeric runs that survived the specific rules above.
_LONG_DIGITS = re.compile(r"\b\d{7,}\b")


@dataclass
class RedactionResult:
    text: str
    counts: dict[str, int] = field(default_factory=dict)

    @property
    def redacted_anything(self) -> bool:
        return bool(self.counts)


def redact(text: str | None) -> RedactionResult:
    """Return the text with identifying values replaced by type placeholders.

    Structure is preserved so the diagnosis stays useful: the model still learns
    that a conversion failed on a policy-number-shaped value in column X, it
    just never learns which policy.
    """
    if not text:
        return RedactionResult(text="", counts={})

    counts: dict[str, int] = {}
    out = text

    def _bump(label: str, n: int) -> None:
        if n:
            counts[label] = counts.get(label, 0) + n

    for label, pattern in _PATTERNS:
        out, n = pattern.subn(label, out)
        _bump(label, n)

    def _mask_quoted(match: re.Match[str]) -> str:
        return f"{match.group(1)}: '<REDACTED_VALUE>'"

    out, n = _QUOTED_VALUE.subn(_mask_quoted, out)
    _bump("<REDACTED_VALUE>", n)

    out, n = _LONG_DIGITS.subn("<NUMBER>", out)
    _bump("<NUMBER>", n)

    return RedactionResult(text=out, counts=counts)


def redact_code(text: str) -> str:
    """Lighter pass for source files.

    Code needs its identifiers intact or the critic cannot verify anything, so
    only embedded secrets and literal data are masked.
    """
    out = re.sub(
        r"(?i)(password|pwd|secret|token|accountkey|sas|apikey|connectionstring)"
        r"\s*[:=]\s*['\"]?[^\s'\";,)]+",
        r"\1=<SECRET>",
        text,
    )
    return re.sub(r"\b\d{11,}\b", "<NUMBER>", out)
