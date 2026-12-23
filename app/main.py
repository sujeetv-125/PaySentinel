from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import JSONResponse

from app import db
from app.dashboard import router as dashboard_router
from app.db import check_db, close_pool, open_pool
from app.metrics import router as metrics_router
from app.migrate import run_migrations
from app.outbox_api import router as outbox_router
from app.payments_api import router as payments_router
from app.repairs_api import router as repairs_router
from app.webhooks import router as webhooks_router


@asynccontextmanager
async def lifespan(app: FastAPI):
    await open_pool()
    try:
        await run_migrations(db.pool)
        yield
    finally:
        await close_pool()


app = FastAPI(title="PaySentinel", lifespan=lifespan)
app.include_router(webhooks_router)
app.include_router(payments_router)
app.include_router(outbox_router)
app.include_router(repairs_router)
app.include_router(metrics_router)
app.include_router(dashboard_router)


@app.get("/health")
async def health():
    if await check_db():
        return {"status": "ok", "db": "up"}
    return JSONResponse(
        status_code=503,
        content={"status": "degraded", "db": "down"},
    )
