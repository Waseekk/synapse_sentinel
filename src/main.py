"""FastAPI surface: health, manual trigger, scheduled loop, outcome feedback."""

from __future__ import annotations

import html
import json
import logging
from contextlib import asynccontextmanager

from apscheduler.schedulers.background import BackgroundScheduler
from fastapi import BackgroundTasks, FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel

from src.config import get_settings
from src.core.store import IncidentStore
from src.ingest.poller import Sentinel

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-7s %(name)s :: %(message)s",
)
log = logging.getLogger("sentinel")

settings = get_settings()
store = IncidentStore(settings.postgres_dsn)
scheduler = BackgroundScheduler()

try:
    sentinel = Sentinel(settings)
except Exception:
    # Sentinel needs a live Synapse/ADO connection to construct (MSAL does
    # tenant discovery at __init__). The dashboard only needs Postgres, so a
    # missing/demo Azure config shouldn't take the whole app down with it.
    log.warning("Sentinel unavailable — running in dashboard-only mode", exc_info=True)
    sentinel = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    if sentinel:
        scheduler.add_job(
            sentinel.run_once,
            "interval",
            seconds=settings.poll_interval_seconds,
            id="poll",
            max_instances=1,          # a slow cycle must not overlap the next one
            coalesce=True,
        )
        scheduler.start()
        log.info("polling every %ss", settings.poll_interval_seconds)
    yield
    scheduler.shutdown(wait=False)


app = FastAPI(
    title="Synapse Sentinel",
    description="Read-only incident agent for Azure Synapse. Suggests; never modifies.",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "workspace": settings.synapse_workspace}


@app.post("/poll")
def poll_now(background: BackgroundTasks) -> dict[str, str]:
    if not sentinel:
        raise HTTPException(503, "Sentinel not configured — no live Synapse/ADO connection")
    background.add_task(sentinel.run_once)
    return {"status": "cycle started"}


class Outcome(BaseModel):
    fingerprint: str
    outcome: str      # accepted | rejected | modified


@app.post("/feedback")
def feedback(payload: Outcome) -> dict[str, str]:
    """Engineer verdict on a suggestion.

    This closes the loop twice over: it feeds the retrieval corpus of accepted
    fixes, and it produces the acceptance rate — the only metric that says
    whether the agent is worth its cost.
    """
    if payload.outcome not in {"accepted", "rejected", "modified"}:
        raise HTTPException(400, "outcome must be accepted, rejected or modified")

    with store._conn() as conn:
        updated = conn.execute(
            """
            UPDATE incident
               SET outcome = %s,
                   resolved_at = COALESCE(resolved_at, now())
             WHERE fingerprint = %s
            RETURNING fingerprint
            """,
            (payload.outcome, payload.fingerprint),
        ).fetchone()

    if not updated:
        raise HTTPException(404, "unknown fingerprint")
    return {"status": "recorded"}


_PAGE_CSS = """
body { background:#0d1117; color:#c9d1d9; font-family:ui-monospace,Menlo,monospace;
       max-width:1000px; margin:2rem auto; padding:0 1rem; }
a { color:#58a6ff; }
h1,h2,h3 { color:#e6edf3; }
table { border-collapse:collapse; width:100%; }
th,td { border-bottom:1px solid #21262d; padding:.5rem .6rem; text-align:left; font-size:.9rem; }
th { color:#8b949e; font-weight:600; }
tr:hover { background:#161b22; }
.badge { padding:.1rem .5rem; border-radius:1rem; font-size:.75rem; }
.critical,.high { background:#3d1418; color:#f85149; }
.medium { background:#3d3418; color:#e3b341; }
.low { background:#132d1c; color:#3fb950; }
.verified { color:#3fb950; }
.unverified { color:#f85149; }
pre { background:#161b22; padding:1rem; overflow-x:auto; border-radius:6px; white-space:pre-wrap; }
button { background:#21262d; color:#c9d1d9; border:1px solid #30363d; border-radius:6px;
         padding:.4rem .8rem; cursor:pointer; margin-right:.5rem; }
button:hover { background:#30363d; }
"""


@app.get("/incidents", response_class=HTMLResponse)
def incidents_page() -> str:
    with store._conn() as conn:
        rows = conn.execute(
            """
            SELECT fingerprint, pipeline_name, category, severity, verified,
                   occurrences, outcome, last_seen
              FROM incident ORDER BY last_seen DESC
            """
        ).fetchall()

    body = "".join(
        f"<tr onclick=\"location.href='/incidents/{r['fingerprint']}'\" style='cursor:pointer'>"
        f"<td>{html.escape(r['pipeline_name'])}</td>"
        f"<td>{html.escape(r['category'] or '-')}</td>"
        f"<td><span class='badge {r['severity'] or ''}'>{html.escape(r['severity'] or '-')}</span></td>"
        f"<td class=\"{'verified' if r['verified'] else 'unverified'}\">"
        f"{'verified' if r['verified'] else 'unverified'}</td>"
        f"<td>{r['occurrences']}</td>"
        f"<td>{html.escape(r['outcome'] or 'pending')}</td>"
        f"<td>{r['last_seen']:%Y-%m-%d %H:%M}</td>"
        "</tr>"
        for r in rows
    )
    return (
        f"<html><head><title>Synapse Sentinel</title><style>{_PAGE_CSS}</style></head><body>"
        "<h1>Synapse Sentinel — Incidents</h1>"
        f"<p>{len(rows)} incident(s) on file.</p>"
        "<table><tr><th>Pipeline</th><th>Category</th><th>Severity</th>"
        "<th>Suggestion</th><th>Occurrences</th><th>Outcome</th><th>Last seen</th></tr>"
        f"{body or '<tr><td colspan=7>No incidents recorded yet.</td></tr>'}"
        "</table></body></html>"
    )


@app.get("/incidents/{fingerprint}", response_class=HTMLResponse)
def incident_detail(fingerprint: str) -> str:
    with store._conn() as conn:
        row = conn.execute(
            "SELECT * FROM incident WHERE fingerprint = %s", (fingerprint,)
        ).fetchone()
    if not row:
        raise HTTPException(404, "unknown fingerprint")

    esc = html.escape
    if row["suggestion_diff"]:
        status = "verified against source" if row["verified"] else "UNVERIFIED — not reviewed, check before applying"
        diff_html = (
            f"<h3>Suggested change — not applied</h3>"
            f"<p><i>Review status: {esc(status)}</i></p>"
            f"<pre>{esc(row['suggestion_diff'])}</pre>"
        )
    else:
        diff_html = "<h3>No fix proposed</h3><p>Analysis produced no code-level suggestion.</p>"

    return f"""<html><head><title>{esc(fingerprint)}</title><style>{_PAGE_CSS}</style></head><body>
<p><a href="/incidents">&larr; all incidents</a></p>
<h1>{esc(row['pipeline_name'])}</h1>
<p><b>Fingerprint:</b> <code>{esc(fingerprint)}</code><br>
<b>Category:</b> {esc(row['category'] or '-')} &nbsp; <b>Severity:</b> {esc(row['severity'] or '-')}<br>
<b>Occurrences:</b> {row['occurrences']} &nbsp; <b>Outcome:</b> {esc(row['outcome'] or 'pending')}<br>
<b>First seen:</b> {row['first_seen']:%Y-%m-%d %H:%M} &nbsp;
<b>Last seen:</b> {row['last_seen']:%Y-%m-%d %H:%M}</p>

<h3>Error</h3>
<pre>{esc(row['sample_message'])}</pre>

<h3>Root cause</h3>
<p>{esc(row['root_cause'] or '-')} <i>(confidence {row['confidence'] or 0:.2f})</i></p>

{diff_html}

<h3>Feedback</h3>
<button onclick="send('accepted')">Accept</button>
<button onclick="send('rejected')">Reject</button>
<button onclick="send('modified')">Modified</button>
<script>
function send(outcome) {{
  fetch('/feedback', {{method:'POST', headers:{{'Content-Type':'application/json'}},
    body: JSON.stringify({{fingerprint: {json.dumps(fingerprint)}, outcome: outcome}})}})
    .then(() => location.reload());
}}
</script>
</body></html>"""
