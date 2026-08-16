"""FastAPI surface: health, manual trigger, scheduled loop, outcome feedback."""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager

from apscheduler.schedulers.background import BackgroundScheduler
from fastapi import BackgroundTasks, FastAPI, HTTPException
from pydantic import BaseModel

from src.config import get_settings
from src.ingest.poller import Sentinel

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-7s %(name)s :: %(message)s",
)
log = logging.getLogger("sentinel")

settings = get_settings()
sentinel = Sentinel(settings)
scheduler = BackgroundScheduler()


@asynccontextmanager
async def lifespan(app: FastAPI):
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

    with sentinel.store._conn() as conn:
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
