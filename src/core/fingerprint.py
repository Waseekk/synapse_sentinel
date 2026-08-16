"""
Error fingerprinting.

A pipeline with three retries that runs hourly produces seventy-two failure
records overnight from one broken column. Without a stable fingerprint that is
seventy-two work items on a Monday morning board and seventy-two model calls
billed. With one, it is a single incident with an occurrence count of 72.

The rule: strip everything that varies between two occurrences of the same
fault, keep everything that identifies the fault itself.
"""

from __future__ import annotations

import hashlib
import re

_VOLATILE: list[tuple[re.Pattern[str], str]] = [
    (re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b", re.I), "<GUID>"),
    (re.compile(r"\b\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?Z?\b"), "<TS>"),
    (re.compile(r"\b\d{4}-\d{2}-\d{2}\b"), "<DATE>"),
    (re.compile(r"(?i)\b(row|line|record|batch|offset|partition|task|attempt|stage)\s*#?\s*\d+"), r"\1 <N>"),
    (re.compile(r"0x[0-9a-fA-F]+"), "<HEX>"),
    (re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b"), "<IP>"),
    # abfss://container@account.dfs.core.windows.net/bronze/2026/08/13/part-00042.parquet
    (re.compile(r"(?i)(abfss?|wasbs?|https?)://\S+"), "<URI>"),
    (re.compile(r"(?i)\bpart-\d+[\w.-]*"), "<PART>"),
    (re.compile(r"(?i)\bapplication_\d+_\d+\b"), "<APPID>"),
    (re.compile(r"(?i)\b(?:job|session|livy)\s*id\s*[:=]?\s*\d+"), "job id <N>"),
    (re.compile(r"\b\d+\b"), "<N>"),
    (re.compile(r"\s+"), " "),
]

# Quoted strings are usually volatile data values and must be masked. But engines
# also quote *identifiers*, and the identifier is the most discriminating token
# in the whole message:
#
#     Failed check: (isnull('DDS_AL_NEWFLD') OR (length('DDS_AL_NEWFLD') <= 50))
#
# Blanket-masking that gave "isnull('<LIT>')", which collapsed every
# DELTA_EXCEED_CHAR_VARCHAR_LIMIT across every mapping and every column into a
# single incident. One ticket for a fault class that has a different owner and a
# different fix each time it fires.
#
# So: keep the quoted token when it looks like a schema identifier, mask it
# otherwise. Identifier-shaped means no spaces, and either UPPER_SNAKE or a
# conventional column/table name.
_IDENTIFIER_LIKE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$.]{1,63}$")


def _mask_quoted(match: re.Match[str]) -> str:
    quote = match.group(0)[0]
    inner = match.group(1)
    if _IDENTIFIER_LIKE.match(inner):
        return f"{quote}{inner}{quote}"
    return f"{quote}<LIT>{quote}"


_QUOTED = [
    re.compile(r"'([^']{0,200})'"),
    re.compile(r'"([^"]{0,200})"'),
]

# Frames that appear in every Spark trace and carry no discriminating signal.
_NOISE_FRAMES = re.compile(
    r"(?m)^\s*at (org\.apache\.spark|scala\.|java\.util\.concurrent|py4j)\..*$"
)


def normalize(message: str) -> str:
    """Collapse a raw error message to its invariant shape.

    Order matters: quoted tokens are resolved before the generic digit rule, so
    an identifier is recognised while it still looks like one.
    """
    out = _NOISE_FRAMES.sub("", message or "")

    for pattern in _QUOTED:
        out = pattern.sub(_mask_quoted, out)

    for pattern, replacement in _VOLATILE:
        out = pattern.sub(replacement, out)

    return out.strip().lower()[:2000]


def head_frames(trace: str | None, keep: int = 4) -> str:
    """The top few non-noise stack frames, which are what actually distinguish faults."""
    if not trace:
        return ""
    frames = [
        line.strip()
        for line in _NOISE_FRAMES.sub("", trace).splitlines()
        if line.strip().startswith("at ") or "Error" in line or "Exception" in line
    ]
    return normalize(" | ".join(frames[:keep]))


def compute(
    *,
    pipeline_name: str,
    activity_name: str | None,
    error_code: str | None,
    error_message: str,
    spark_trace: str | None = None,
) -> str:
    """Stable 16-char hash identifying this class of failure.

    Pipeline and activity are included on purpose: the same null-reference error
    in two different notebooks is two different problems with two different
    owners, and should not collapse into one ticket.
    """
    parts = [
        (pipeline_name or "").strip().lower(),
        (activity_name or "").strip().lower(),
        (error_code or "").strip().lower(),
        normalize(error_message),
        head_frames(spark_trace),
    ]
    digest = hashlib.sha256("||".join(parts).encode("utf-8")).hexdigest()
    return digest[:16]
