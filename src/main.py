"""FastAPI surface: health, manual trigger, scheduled loop, outcome feedback."""

from __future__ import annotations

import html
import json
import logging
from contextlib import asynccontextmanager
from datetime import UTC, datetime

from apscheduler.schedulers.background import BackgroundScheduler
from fastapi import BackgroundTasks, FastAPI, HTTPException
from fastapi.responses import HTMLResponse, RedirectResponse
from pydantic import BaseModel

from src.config import get_settings
from src.core.store import IncidentStore
from src.ingest.demo_poller import DemoPoller
from src.ingest.poller import Sentinel

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-7s %(name)s :: %(message)s",
)
log = logging.getLogger("sentinel")

settings = get_settings()
store = IncidentStore(settings.postgres_dsn)
scheduler = BackgroundScheduler()
started_at = datetime.now(UTC)
poll_state = {"cycles": 0, "last_run": None, "last_stats": None, "last_error": None}

try:
    sentinel = Sentinel(settings)
except Exception:
    # Sentinel needs a live Synapse/ADO connection to construct (MSAL does
    # tenant discovery at __init__). Fall back to a poller over synthetic
    # faults when an OpenAI key is available, so the scheduler still has
    # something real to run — otherwise dashboard-only off Postgres alone.
    log.warning("Sentinel unavailable — no live Synapse/ADO connection", exc_info=True)
    if settings.openai_api_key:
        sentinel = DemoPoller(settings)
        log.warning("running DemoPoller instead — synthetic faults, no real workspace")
    else:
        sentinel = None
        log.warning("no OPENAI_API_KEY either — running in dashboard-only mode")


def _run_poll_cycle() -> None:
    try:
        poll_state["last_stats"] = sentinel.run_once()
        poll_state["last_error"] = None
    except Exception as exc:
        poll_state["last_error"] = str(exc)
        raise
    finally:
        poll_state["cycles"] += 1
        poll_state["last_run"] = datetime.now(UTC)


@asynccontextmanager
async def lifespan(app: FastAPI):
    if sentinel and not settings.disable_scheduler:
        scheduler.add_job(
            _run_poll_cycle,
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


@app.get("/", include_in_schema=False)
def root() -> RedirectResponse:
    return RedirectResponse(url="/incidents")


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "workspace": settings.synapse_workspace}


@app.post("/poll")
def poll_now(background: BackgroundTasks) -> dict[str, str]:
    if not sentinel:
        raise HTTPException(503, "Sentinel not configured — no live Synapse/ADO connection")
    if settings.disable_scheduler:
        raise HTTPException(503, "Polling is paused (DISABLE_SCHEDULER=true)")
    background.add_task(_run_poll_cycle)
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
:root {
  --good: #0ca30c;      --good-bg: #0f2410;
  --warning: #fab219;   --warning-bg: #2b2008;
  --serious: #ec835a;   --serious-bg: #2e1a10;
  --critical: #d03b3b;  --critical-bg: #2c1212;
  --accent: #3987e5;
}
body { background:#0d1117; color:#c9d1d9; font-family:ui-monospace,Menlo,monospace;
       max-width:1000px; margin:2rem auto; padding:0 1rem; }
a { color:var(--accent); }
h1,h2,h3 { color:#e6edf3; }
table { border-collapse:collapse; width:100%; }
th,td { border-bottom:1px solid #21262d; padding:.5rem .6rem; text-align:left; font-size:.9rem; }
th { color:#8b949e; font-weight:600; }
tr:hover { background:#161b22; }
.badge { padding:.1rem .5rem; border-radius:1rem; font-size:.75rem; }
.critical { background:var(--critical-bg); color:var(--critical); }
.high { background:var(--serious-bg); color:var(--serious); }
.medium { background:var(--warning-bg); color:var(--warning); }
.low { background:var(--good-bg); color:var(--good); }
.verified { color:var(--good); }
.unverified { color:var(--critical); }

.status-bar { background:#161b22; border:1px solid #30363d; border-radius:8px;
              padding:.8rem 1.1rem; margin-bottom:1.2rem; font-size:.85rem; color:#8b949e;
              display:flex; align-items:center; flex-wrap:wrap; gap:.3rem; }
.status-bar .dot { display:inline-block; width:.65rem; height:.65rem; border-radius:50%;
                    margin-right:.5rem; flex-shrink:0; }
.dot.live { background:var(--good); box-shadow:0 0 0 0 rgba(12,163,12,.6); animation:pulse 2s infinite; }
.dot.off { background:var(--critical); }
@keyframes pulse {
  0%   { box-shadow:0 0 0 0 rgba(12,163,12,.55); }
  70%  { box-shadow:0 0 0 8px rgba(12,163,12,0); }
  100% { box-shadow:0 0 0 0 rgba(12,163,12,0); }
}
.status-bar .spacer { color:#30363d; }
.poll-btn { margin-left:auto; }

.stat-row { display:grid; grid-template-columns:repeat(auto-fit, minmax(130px, 1fr));
            gap:.75rem; margin-bottom:1.2rem; }
.stat-tile { background:#161b22; border:1px solid #21262d; border-radius:8px; padding:.8rem 1rem; }
.stat-tile .label { font-size:.72rem; color:#8b949e; text-transform:uppercase; letter-spacing:.04em; }
.stat-tile .value { font-size:1.9rem; font-weight:600; color:#e6edf3; line-height:1.3; }
.stat-tile.accent-critical .value { color:var(--critical); }
.stat-tile.accent-good .value { color:var(--good); }

pre { background:#161b22; padding:1rem; overflow-x:auto; border-radius:6px; white-space:pre-wrap; }
button { background:#21262d; color:#c9d1d9; border:1px solid #30363d; border-radius:6px;
         padding:.4rem .8rem; cursor:pointer; margin-right:.5rem; font-family:inherit; }
button:hover { background:#30363d; }
button.primary { background:var(--accent); color:#fff; border-color:var(--accent); }
button.primary:hover { background:#2f74c9; }
button.fb { padding:.25rem .55rem; font-size:.78rem; margin-right:.3rem; }
button:disabled { opacity:.5; cursor:default; }
td.fb-cell { white-space:nowrap; }
"""


def _status_bar_html() -> str:
    uptime = datetime.now(UTC) - started_at
    hours, rem = divmod(int(uptime.total_seconds()), 3600)
    minutes = rem // 60

    if settings.disable_scheduler:
        mode = "Frozen — automatic polling paused"
    elif isinstance(sentinel, Sentinel):
        mode = "Live — polling Synapse/ADO"
    elif isinstance(sentinel, DemoPoller):
        mode = "Demo poller — synthetic faults, no live workspace"
    else:
        mode = "Dashboard-only — no scheduler running"

    job = scheduler.get_job("poll") if sentinel else None
    next_run = f"{job.next_run_time:%H:%M:%S}" if job and job.next_run_time else "-"
    last_run = f"{poll_state['last_run']:%H:%M:%S}" if poll_state["last_run"] else "never"

    dot = "live" if sentinel and not settings.disable_scheduler else "off"
    error = (
        f" &nbsp;·&nbsp; <span style='color:#f85149'>last cycle failed: {html.escape(poll_state['last_error'])}</span>"
        if poll_state["last_error"] else ""
    )

    poll_button = (
        "<button class='primary poll-btn' onclick=\"pollNow(this)\">Poll now</button>"
        if sentinel and not settings.disable_scheduler else ""
    )

    return (
        "<div class='status-bar'>"
        f"<span class='dot {dot}'></span><b style='color:#e6edf3'>{html.escape(mode)}</b>"
        f"<span class='spacer'>·</span>uptime {hours}h {minutes}m"
        f"<span class='spacer'>·</span>{poll_state['cycles']} cycle(s) run"
        f"<span class='spacer'>·</span>last poll {last_run}"
        f"<span class='spacer'>·</span>next poll {next_run}"
        f"{error}"
        f"{poll_button}"
        "</div>"
    )


@app.get("/incidents", response_class=HTMLResponse)
def incidents_page() -> str:
    with store._conn() as conn:
        rows = conn.execute(
            """
            SELECT fingerprint, pipeline_name, category, severity, verified,
                   occurrences, outcome, last_seen, work_item_id
              FROM incident ORDER BY last_seen DESC
            """
        ).fetchall()

    total = len(rows)
    critical_high = sum(1 for r in rows if r["severity"] in ("critical", "high"))
    verified_n = sum(1 for r in rows if r["verified"])
    needs_review = total - verified_n

    stat_row = (
        "<div class='stat-row'>"
        f"<div class='stat-tile'><div class='label'>Incidents on file</div><div class='value'>{total}</div></div>"
        f"<div class='stat-tile accent-critical'><div class='label'>Critical / high</div><div class='value'>{critical_high}</div></div>"
        f"<div class='stat-tile accent-good'><div class='label'>Verified fixes</div><div class='value'>{verified_n}</div></div>"
        f"<div class='stat-tile'><div class='label'>Needs review</div><div class='value'>{needs_review}</div></div>"
        "</div>"
    )

    def _ticket_cell(work_item_id: int | None) -> str:
        if not work_item_id:
            return "<td>-</td>"
        url = f"{settings.ado_base}/_workitems/edit/{work_item_id}"
        return f'<td><a href="{url}" target="_blank" onclick="event.stopPropagation()">#{work_item_id}</a></td>'

    body = "".join(
        f"<tr>"
        f"<td onclick=\"location.href='/incidents/{r['fingerprint']}'\" style='cursor:pointer'>"
        f"{html.escape(r['pipeline_name'])} <span style='color:#3987e5'>&rarr;</span></td>"
        f"<td>{html.escape(r['category'] or '-')}</td>"
        f"<td><span class='badge {r['severity'] or ''}'>{html.escape(r['severity'] or '-')}</span></td>"
        f"<td class=\"{'verified' if r['verified'] else 'unverified'}\">"
        f"{'verified' if r['verified'] else 'unverified'}</td>"
        f"<td class='outcome-cell' data-fp=\"{r['fingerprint']}\">{html.escape(r['outcome'] or 'pending')}</td>"
        f"<td>{r['last_seen']:%Y-%m-%d %H:%M}</td>"
        f"{_ticket_cell(r['work_item_id'])}"
        f"<td class='fb-cell'>"
        f"<button class='fb' onclick=\"vote('{r['fingerprint']}','accepted',this)\">Accept</button>"
        f"<button class='fb' onclick=\"vote('{r['fingerprint']}','rejected',this)\">Reject</button>"
        f"<button class='fb' onclick=\"vote('{r['fingerprint']}','modified',this)\">Modified</button>"
        f"</td>"
        "</tr>"
        for r in rows
    )
    return (
        f"<html><head><title>Synapse Sentinel</title><style>{_PAGE_CSS}</style></head><body>"
        "<h1>Synapse Sentinel — Incidents</h1>"
        f"{_status_bar_html()}"
        f"{stat_row}"
        "<table><tr><th>Pipeline</th><th>Category</th><th>Severity</th>"
        "<th>Suggestion</th><th>Outcome</th><th>Last seen</th><th>Ticket</th><th>Feedback</th></tr>"
        f"{body or '<tr><td colspan=9>No incidents recorded yet.</td></tr>'}"
        "</table>"
        "<script>"
        "function pollNow(btn) {"
        "  btn.disabled = true; btn.textContent = 'Polling…';"
        "  fetch('/poll', {method:'POST'})"
        "    .then(() => setTimeout(() => location.reload(), 4000))"
        "    .catch(() => { btn.disabled = false; btn.textContent = 'Poll now'; });"
        "}"
        "function vote(fp, outcome, btn) {"
        "  const row = btn.closest('tr');"
        "  row.querySelectorAll('.fb').forEach(b => b.disabled = true);"
        "  fetch('/feedback', {method:'POST', headers:{'Content-Type':'application/json'},"
        "    body: JSON.stringify({fingerprint: fp, outcome: outcome})})"
        "    .then(r => { if (!r.ok) throw new Error('request failed'); return r.json(); })"
        "    .then(() => {"
        "      const cell = row.querySelector('.outcome-cell');"
        "      cell.textContent = outcome;"
        "      row.style.transition = 'background 0.3s';"
        "      row.style.background = '#0f2410';"
        "      setTimeout(() => { row.style.background = ''; row.querySelectorAll('.fb').forEach(b => b.disabled = false); }, 1200);"
        "    })"
        "    .catch(() => {"
        "      row.style.background = '#2c1212';"
        "      row.querySelectorAll('.fb').forEach(b => b.disabled = false);"
        "      alert('Could not record feedback — see console/logs.');"
        "    });"
        "}"
        "setTimeout(() => location.reload(), 20000);"
        "</script>"
        "</body></html>"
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
<b>Outcome:</b> <span id="outcome-value">{esc(row['outcome'] or 'pending')}</span><br>
<b>First seen:</b> {row['first_seen']:%Y-%m-%d %H:%M} &nbsp;
<b>Last seen:</b> {row['last_seen']:%Y-%m-%d %H:%M}<br>
{f'<b>ADO ticket:</b> <a href="{settings.ado_base}/_workitems/edit/{row["work_item_id"]}" target="_blank">#{row["work_item_id"]}</a>' if row['work_item_id'] else '<b>ADO ticket:</b> none filed yet'}</p>

<h3>Error</h3>
<pre>{esc(row['sample_message'])}</pre>

<h3>Root cause</h3>
<p>{esc(row['root_cause'] or '-')} <i>(confidence {row['confidence'] or 0:.2f})</i></p>

{diff_html}

<h3>Feedback</h3>
<button onclick="send('accepted', this)">Accept</button>
<button onclick="send('rejected', this)">Reject</button>
<button onclick="send('modified', this)">Modified</button>
<span id="fb-status" style="margin-left:.6rem"></span>
<script>
function send(outcome, btn) {{
  document.querySelectorAll('button').forEach(b => b.disabled = true);
  const status = document.getElementById('fb-status');
  status.textContent = 'recording…';
  fetch('/feedback', {{method:'POST', headers:{{'Content-Type':'application/json'}},
    body: JSON.stringify({{fingerprint: {json.dumps(fingerprint)}, outcome: outcome}})}})
    .then(r => {{ if (!r.ok) throw new Error('request failed'); return r.json(); }})
    .then(() => {{
      status.style.color = 'var(--good)';
      status.textContent = '✓ recorded: ' + outcome;
      document.getElementById('outcome-value').textContent = outcome;
      document.querySelectorAll('button').forEach(b => b.disabled = false);
    }})
    .catch(() => {{
      status.style.color = 'var(--critical)';
      status.textContent = '✗ failed to record — check logs';
      document.querySelectorAll('button').forEach(b => b.disabled = false);
    }});
}}
</script>
</body></html>"""
