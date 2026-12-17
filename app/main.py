from contextlib import asynccontextmanager
import logging
from pathlib import Path
import time
from typing import AsyncIterator

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from starlette.exceptions import HTTPException as StarletteHTTPException

from app.consumer import score_consumer
from app.db import db
from app.kafka_client import kafka_producer
from app.models import APIError
from app.redis_client import redis_store
from app.routes import router

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)


async def _sync_matches_to_redis() -> None:
    """Hydrate Redis match index sets and missing hashes from PostgreSQL on startup."""
    rows = await db.list_all_matches()
    for row in rows:
        mid = int(row["match_id"])
        existing = await redis_store.get_match_hash(mid)
        if existing is None:
            await redis_store.seed_match(row, set_ttl_if_finished=False)
        else:
            client = redis_store._require_client()
            await client.sadd(redis_store.IDS_KEY, str(mid))
            if existing.get("status") in ("LIVE", "HALF_TIME"):
                await client.sadd(redis_store.LIVE_KEY, str(mid))
            else:
                await client.srem(redis_store.LIVE_KEY, str(mid))


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Manage DB, Redis, Kafka producer, and Kafka consumer lifecycle."""
    app.state.start_time = time.monotonic()
    await db.connect()
    await redis_store.connect()
    await _sync_matches_to_redis()
    await kafka_producer.start()
    await score_consumer.start()
    logger.info("Live Score service started")
    try:
        yield
    finally:
        logger.info("Shutting down Live Score service")
        await score_consumer.stop()
        await kafka_producer.stop()
        await redis_store.close()
        await db.close()


app = FastAPI(title="Live Football Score API", version="1.0.0", lifespan=lifespan)
app.include_router(router)

STATIC_DIR = Path(__file__).resolve().parent / "static"
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


@app.get("/", include_in_schema=False)
async def serve_dashboard() -> FileResponse:
    """Serve the Live Scores web dashboard."""
    return FileResponse(STATIC_DIR / "index.html")


@app.middleware("http")
async def count_requests_middleware(request: Request, call_next):
    """Count API requests atomically in Redis."""
    if request.url.path.startswith("/api/v1"):
        await redis_store.increment_requests()
    return await call_next(request)


@app.exception_handler(APIError)
async def api_error_handler(_: Request, exc: APIError) -> JSONResponse:
    return JSONResponse(
        status_code=exc.status_code,
        content={"status": "error", "code": exc.code, "message": exc.message},
    )


@app.exception_handler(RequestValidationError)
async def validation_error_handler(_: Request, exc: RequestValidationError) -> JSONResponse:
    return JSONResponse(
        status_code=400,
        content={
            "status": "error",
            "code": "VALIDATION_ERROR",
            "message": str(exc.errors()),
        },
    )


@app.exception_handler(StarletteHTTPException)
async def http_exception_handler(_: Request, exc: StarletteHTTPException) -> JSONResponse:
    code = "VALIDATION_ERROR" if exc.status_code == 400 else "HTTP_ERROR"
    if exc.status_code == 404:
        code = "NOT_FOUND"
    return JSONResponse(
        status_code=exc.status_code,
        content={"status": "error", "code": code, "message": str(exc.detail)},
    )


@app.exception_handler(Exception)
async def unhandled_exception_handler(_: Request, exc: Exception) -> JSONResponse:
    logger.exception("Unhandled error: %s", exc)
    return JSONResponse(
        status_code=503,
        content={"status": "error", "code": "UNAVAILABLE", "message": str(exc)},
    )
