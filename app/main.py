from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import JSONResponse

from app import db
from app.auth import AdminAuthMiddleware
from app.dashboard import router as dashboard_router
from app.db import check_db, close_pool, open_pool
from app.demo_api import router as demo_router
from app.events_api import router as events_router
from app.metrics import router as metrics_router
from app.migrate import run_migrations
from app.outbox_api import router as outbox_router
from app.payments_api import router as payments_router
from app.repairs_api import router as repairs_router
from app.telemetry import setup_logging
from app.webhooks import router as webhooks_router

MAX_BODY_BYTES = 1_000_000  # webhooks are a few KB; refuse anything huge


@asynccontextmanager
async def lifespan(app: FastAPI):
    setup_logging()
    await open_pool()
    try:
        await run_migrations(db.pool)
        yield
    finally:
        await close_pool()


app = FastAPI(title="PaySentinel", lifespan=lifespan, max_body_size=MAX_BODY_BYTES)
app.add_middleware(AdminAuthMiddleware)
app.include_router(webhooks_router)
app.include_router(payments_router)
app.include_router(outbox_router)
app.include_router(events_router)
app.include_router(repairs_router)
app.include_router(metrics_router)
app.include_router(dashboard_router)
app.include_router(demo_router)


@app.get("/health")
async def health():
    if await check_db():
        return {"status": "ok", "db": "up"}
    return JSONResponse(
        status_code=503,
        content={"status": "degraded", "db": "down"},
    )


@app.get("/health/pipeline")
async def pipeline_health():
    """For an uptime monitor: fails when work is stuck or has been given up on."""
    try:
        problems = await db.pipeline_problems()
    except Exception:
        problems = ["database"]
    if problems:
        return JSONResponse(status_code=503, content={"status": "degraded", "problems": problems})
    return {"status": "ok"}
