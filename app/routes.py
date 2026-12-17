import json
import time
from typing import Any

from fastapi import APIRouter, Query, Request
from fastapi.responses import JSONResponse

from app.config import settings
from app.db import db
from app.kafka_client import kafka_producer
from app.models import (
    APIError,
    build_match_view,
    build_score_view,
    format_iso_utc,
    now_utc,
    validate_event_dict,
    validate_match_create,
)
from app.redis_client import redis_store

router = APIRouter(prefix="/api/v1")

VALID_STATUS_FILTERS = {"all", "live", "scheduled", "finished"}


async def _parse_json_body(request: Request) -> Any:
    """Read and decode JSON body, raising 400 INVALID_JSON on syntax errors."""
    raw = await request.body()
    if not raw:
        raise APIError(400, "INVALID_JSON", "empty request body")
    try:
        return json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise APIError(400, "INVALID_JSON", f"invalid JSON: {exc}") from exc


async def _load_match_with_fallback(match_id: int) -> dict[str, Any]:
    """Fetch match state from Redis, falling back to PostgreSQL and repopulating Redis."""
    cached = await redis_store.get_match_hash(match_id)
    if cached is not None:
        return cached

    row = await db.get_match(match_id)
    if row is None:
        raise APIError(404, "MATCH_NOT_FOUND", "match not found")

    await redis_store.seed_match(row)
    return row


@router.post("/matches", status_code=201)
async def create_match(request: Request) -> JSONResponse:
    """Create a new match in PostgreSQL and seed Redis state."""
    payload = await _parse_json_body(request)
    match_id, home_team, away_team, start_time = validate_match_create(payload)

    row = await db.create_match(match_id, home_team, away_team, start_time)
    await redis_store.seed_match(row)
    return JSONResponse(
        status_code=201,
        content={"status": "created", "match_id": match_id},
    )


@router.get("/matches")
async def list_matches(
    status: str = Query(default="all"),
    limit: int = Query(default=50),
    offset: int = Query(default=0),
) -> dict[str, Any]:
    """List matches filtered by status and paginated, sorted by match_id."""
    status_norm = status.lower()
    if status_norm not in VALID_STATUS_FILTERS:
        raise APIError(400, "VALIDATION_ERROR", f"invalid status filter: {status}")
    if not (1 <= limit <= 500):
        raise APIError(400, "VALIDATION_ERROR", "limit must be between 1 and 500")
    if offset < 0:
        raise APIError(400, "VALIDATION_ERROR", "offset must be >= 0")

    if status_norm == "live":
        live_ids = await redis_store.get_live_match_ids()
        total = len(live_ids)
        page_ids = live_ids[offset : offset + limit]
        hashes = await redis_store.get_match_hashes(page_ids)
        matches = []
        for mid in page_ids:
            data = hashes.get(mid)
            if data is None:
                data = await _load_match_with_fallback(mid)
            matches.append(build_match_view(mid, data))
        return {
            "total": total,
            "limit": limit,
            "offset": offset,
            "matches": matches,
        }

    db_rows = await db.list_all_matches()
    all_ids = [int(r["match_id"]) for r in db_rows]
    hashes = await redis_store.get_match_hashes(all_ids)

    merged: list[tuple[int, dict[str, Any]]] = []
    for row in db_rows:
        mid = int(row["match_id"])
        data = hashes.get(mid, row)
        merged.append((mid, data))

    if status_norm == "scheduled":
        filtered = [(mid, d) for mid, d in merged if d.get("status") == "SCHEDULED"]
    elif status_norm == "finished":
        filtered = [(mid, d) for mid, d in merged if d.get("status") == "FINISHED"]
    else:
        filtered = merged

    total = len(filtered)
    page = filtered[offset : offset + limit]
    return {
        "total": total,
        "limit": limit,
        "offset": offset,
        "matches": [build_match_view(mid, data) for mid, data in page],
    }


@router.get("/matches/{match_id}")
async def get_match(match_id: int) -> dict[str, Any]:
    """Return full MatchView for a match."""
    data = await _load_match_with_fallback(match_id)
    return build_match_view(match_id, data)


@router.get("/matches/{match_id}/score")
async def get_match_score(match_id: int) -> dict[str, Any]:
    """Return ScoreView from Redis, falling back to DB and repopulating Redis."""
    data = await _load_match_with_fallback(match_id)
    return build_score_view(match_id, data)


@router.get("/matches/{match_id}/events")
async def get_match_events(
    match_id: int,
    after_seq: int = Query(default=0),
    limit: int = Query(default=100),
) -> dict[str, Any]:
    """Return match timeline events ordered by seq with after_seq cursor."""
    if after_seq < 0:
        raise APIError(400, "VALIDATION_ERROR", "after_seq must be >= 0")
    if not (1 <= limit <= 1000):
        raise APIError(400, "VALIDATION_ERROR", "limit must be between 1 and 1000")

    cached = await redis_store.get_match_hash(match_id)
    if cached is not None:
        events = await redis_store.get_timeline_events(match_id, after_seq, limit)
        return {"match_id": match_id, "events": events}

    row = await db.get_match(match_id)
    if row is None:
        raise APIError(404, "MATCH_NOT_FOUND", "match not found")

    await redis_store.seed_match(row)
    events = await db.get_match_events(match_id, after_seq, limit)
    return {"match_id": match_id, "events": events}


@router.post("/events", status_code=202)
async def ingest_event(request: Request) -> JSONResponse:
    """Validate a single event and publish it to Kafka."""
    payload = await _parse_json_body(request)
    if not isinstance(payload, dict):
        await redis_store.record_ingest_stats(rejected=1)
        raise APIError(400, "INVALID_BODY", "request body must be a JSON object")

    try:
        event = validate_event_dict(payload)
    except APIError:
        await redis_store.record_ingest_stats(rejected=1)
        raise

    match_id = int(event["match_id"])
    exists = await redis_store.match_exists(match_id)
    if not exists:
        row = await db.get_match(match_id)
        if row is None:
            await redis_store.record_ingest_stats(rejected=1)
            raise APIError(404, "MATCH_NOT_FOUND", "match not found")
        await redis_store.seed_match(row)

    if event["seq"] is None:
        event["seq"] = await redis_store.next_auto_seq(match_id)

    await kafka_producer.send_event(event)
    await redis_store.record_ingest_stats(received=1)
    return JSONResponse(status_code=202, content={"status": "accepted"})


@router.post("/events/batch", status_code=202)
async def ingest_events_batch(request: Request) -> JSONResponse:
    """Validate up to 5000 events and publish valid ones to Kafka."""
    payload = await _parse_json_body(request)
    if not isinstance(payload, dict) or not isinstance(payload.get("events"), list):
        raise APIError(400, "INVALID_BODY", "body must be an object containing an 'events' array")

    raw_events: list[Any] = payload["events"]
    if len(raw_events) > settings.max_batch_size:
        raise APIError(
            413,
            "BATCH_TOO_LARGE",
            f"batch size {len(raw_events)} exceeds maximum of {settings.max_batch_size}",
        )

    parsed_valid: list[tuple[int, dict[str, Any]]] = []
    errors: list[tuple[int, str]] = []

    for idx, raw in enumerate(raw_events):
        try:
            ev = validate_event_dict(raw)
            parsed_valid.append((idx, ev))
        except APIError as exc:
            errors.append((idx, exc.code))

    candidate_ids = [ev["match_id"] for _, ev in parsed_valid]
    existing_ids = await redis_store.matches_exist_batch(candidate_ids)

    # Confirm any missing IDs against PostgreSQL once in case Redis was cold.
    missing_candidates = {mid for mid in candidate_ids if mid not in existing_ids}
    if missing_candidates:
        for mid in missing_candidates:
            row = await db.get_match(mid)
            if row is not None:
                await redis_store.seed_match(row)
                existing_ids.add(mid)

    to_publish: list[dict[str, Any]] = []
    for idx, ev in parsed_valid:
        mid = int(ev["match_id"])
        if mid not in existing_ids:
            errors.append((idx, "MATCH_NOT_FOUND"))
            continue
        if ev["seq"] is None:
            ev["seq"] = await redis_store.next_auto_seq(mid)
        to_publish.append(ev)

    errors.sort(key=lambda item: item[0])
    accepted = len(to_publish)
    rejected = len(errors)

    if to_publish:
        await kafka_producer.send_batch(to_publish)

    await redis_store.record_ingest_stats(received=accepted, rejected=rejected)

    return JSONResponse(
        status_code=202,
        content={
            "status": "accepted",
            "accepted": accepted,
            "rejected": rejected,
            "errors": [{"index": idx, "code": code} for idx, code in errors[:10]],
        },
    )


@router.get("/health")
async def health_check() -> dict[str, str]:
    """Check Kafka, Redis, and PostgreSQL availability."""
    try:
        await redis_store.ping()
        await db.ping()
        await kafka_producer.health_check()
    except APIError:
        raise
    except Exception as exc:
        raise APIError(503, "UNAVAILABLE", f"dependency check failed: {exc}") from exc

    return {"status": "ok", "time": format_iso_utc(now_utc())}


@router.get("/stats")
async def get_stats(request: Request) -> dict[str, Any]:
    """Return ingest, processing, and throughput counters."""
    uptime = max(0.0, time.monotonic() - request.app.state.start_time)
    return await redis_store.get_stats(uptime)
