import asyncio
import logging
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles
from sqlalchemy import text

from opslens.agent.graph import open_checkpointer
from opslens.agent.llm import build_llm
from opslens.api.health import router as health_router
from opslens.api.incidents import router as incidents_router
from opslens.api.ingest import router as ingest_router
from opslens.api.runs import launch_run
from opslens.api.runs import router as runs_router
from opslens.config import get_settings
from opslens.store.resources import Resources

log = logging.getLogger("opslens")
WEB_DIR = Path(__file__).resolve().parent.parent / "web"


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    resources = Resources.build(settings)
    app.state.resources = resources
    app.state.llm = build_llm(settings)
    checkpointer, checkpoint_pool = await open_checkpointer(settings)
    app.state.checkpointer = checkpointer
    app.state.checkpoint_pool = checkpoint_pool
    await _bootstrap_bucket(resources)

    # Resume runs that were active when the previous process stopped.
    async with resources.db.connect() as conn:
        rows = (
            await conn.execute(
                text(
                    "SELECT id FROM runs WHERE status IN ('queued', 'running') ORDER BY created_at"
                )
            )
        ).all()
    resumed = [str(row[0]) for row in rows]
    if resumed:
        log.info("resuming %d active run(s) from checkpoints", len(resumed))
    for run_id in resumed:
        launch_run(run_id, resources, app.state.llm, checkpointer)
    try:
        yield
    finally:
        await app.state.llm.aclose()
        await checkpoint_pool.close()
        await resources.aclose()


async def _bootstrap_bucket(resources: Resources, attempts: int = 15) -> None:
    """Create the bucket once object storage answers; compose starts services in parallel."""
    for attempt in range(1, attempts + 1):
        try:
            await asyncio.to_thread(resources.ensure_bucket)
            return
        except Exception:  # noqa: BLE001 - keep trying, healthz reports the truth meanwhile
            if attempt == attempts:
                log.exception("bucket bootstrap failed; /healthz will report it")
            else:
                await asyncio.sleep(1)


app = FastAPI(title="OpsLens", version="0.1.0", lifespan=lifespan)
app.include_router(health_router)
app.include_router(ingest_router)
app.include_router(incidents_router)
app.include_router(runs_router)

# Mounted last: everything above is matched first.
if WEB_DIR.is_dir():
    app.mount("/", StaticFiles(directory=WEB_DIR, html=True), name="ui")
