import asyncio
import json
import logging
import time
from typing import Any

from aiokafka import AIOKafkaConsumer

from app.config import settings
from app.db import db
from app.models import build_timeline_event_dict, format_iso_utc, now_utc
from app.redis_client import redis_store

logger = logging.getLogger(__name__)


class ScoreConsumer:
    """Kafka consumer applying events atomically in Redis and coalescing DB writes."""

    def __init__(self) -> None:
        self.consumer: AIOKafkaConsumer | None = None
        self._task: asyncio.Task[None] | None = None
        self._stopping = False
        self._dirty_matches: set[int] = set()
        self._pending_events: list[dict[str, Any]] = []
        self._last_flush = time.monotonic()

    async def start(self) -> None:
        """Start the Kafka consumer and its background processing loop."""
        self._stopping = False
        self.consumer = AIOKafkaConsumer(
            settings.kafka_topic,
            bootstrap_servers=settings.kafka_bootstrap_servers,
            group_id=settings.kafka_consumer_group,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            max_poll_records=2000,
        )
        await self.consumer.start()
        self._last_flush = time.monotonic()
        self._task = asyncio.create_task(self._run_loop(), name="score-consumer-loop")

    async def stop(self) -> None:
        """Stop the consumer loop, flush coalesced DB writes, and close consumer."""
        self._stopping = True
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

        await self._flush_to_db()

        if self.consumer is not None:
            await self.consumer.stop()
            self.consumer = None

    async def _run_loop(self) -> None:
        assert self.consumer is not None
        while not self._stopping:
            try:
                records_by_tp = await self.consumer.getmany(
                    timeout_ms=50,
                    max_records=2000,
                )
                if records_by_tp:
                    events: list[dict[str, Any]] = []
                    for msgs in records_by_tp.values():
                        for msg in msgs:
                            try:
                                events.append(json.loads(msg.value.decode("utf-8")))
                            except Exception as exc:
                                logger.warning("Skipping malformed Kafka message: %s", exc)
                    if events:
                        await self._process_batch(events)
                    await self.consumer.commit()

                now = time.monotonic()
                if (now - self._last_flush) >= settings.db_flush_interval_sec or len(
                    self._pending_events
                ) >= 1000:
                    await self._flush_to_db()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.exception("Consumer loop error: %s", exc)
                await asyncio.sleep(0.25)

    async def _apply_events_pipeline(
        self,
        events: list[dict[str, Any]],
        updated_at: str,
    ) -> list[str]:
        client = redis_store._require_client()
        script = redis_store.apply_script
        assert script is not None

        async with client.pipeline(transaction=False) as pipe:
            for ev in events:
                mid = int(ev["match_id"])
                ev_type = ev["type"]
                timeline_json = (
                    ""
                    if ev_type == "SCORE_UPDATE"
                    else json.dumps(build_timeline_event_dict(ev), separators=(",", ":"))
                )
                await script(
                    keys=[
                        redis_store.match_key(mid),
                        redis_store.events_key(mid),
                        redis_store.seen_key(mid),
                        redis_store.LIVE_KEY,
                        redis_store.STATS_KEY,
                    ],
                    args=[
                        str(mid),
                        str(ev.get("event_id") or ""),
                        ev_type,
                        str(int(ev["seq"])),
                        str(ev["score"]),
                        str(int(ev["minute"])),
                        str(ev.get("team") or ""),
                        str(ev.get("reason") or ""),
                        updated_at,
                        timeline_json,
                        str(settings.finished_ttl_sec),
                    ],
                    client=pipe,
                )
            return list(await pipe.execute())

    async def _process_batch(self, events: list[dict[str, Any]]) -> None:
        updated_at = format_iso_utc(now_utc())
        results = await self._apply_events_pipeline(events, updated_at)

        # Hydrate any match missing from Redis (e.g. expired TTL or cold cache) and retry.
        missing_events: list[dict[str, Any]] = []
        missing_ids: set[int] = set()
        for ev, res in zip(events, results):
            if res == "missing":
                missing_events.append(ev)
                missing_ids.add(int(ev["match_id"]))
            elif res == "applied":
                mid = int(ev["match_id"])
                self._dirty_matches.add(mid)
                if ev["type"] != "SCORE_UPDATE":
                    self._pending_events.append(ev)

        if missing_events:
            for mid in missing_ids:
                row = await db.get_match(mid)
                if row is not None:
                    await redis_store.seed_match(row, set_ttl_if_finished=False)
            retry_results = await self._apply_events_pipeline(missing_events, updated_at)
            for ev, res in zip(missing_events, retry_results):
                if res == "applied":
                    mid = int(ev["match_id"])
                    self._dirty_matches.add(mid)
                    if ev["type"] != "SCORE_UPDATE":
                        self._pending_events.append(ev)

    async def _flush_to_db(self) -> None:
        self._last_flush = time.monotonic()
        if not self._dirty_matches and not self._pending_events:
            return

        if self._dirty_matches:
            dirty_ids = list(self._dirty_matches)
            self._dirty_matches.clear()
            try:
                hashes = await redis_store.get_match_hashes(dirty_ids)
                snapshots = [{"match_id": mid, **h} for mid, h in hashes.items()]
                await db.flush_match_snapshots(snapshots)
            except Exception as exc:
                logger.exception("Failed flushing match snapshots: %s", exc)
                self._dirty_matches.update(dirty_ids)

        if self._pending_events:
            batch = self._pending_events
            self._pending_events = []
            try:
                await db.insert_match_events(batch)
            except Exception as exc:
                logger.exception("Failed inserting match events: %s", exc)
                self._pending_events = batch + self._pending_events


score_consumer = ScoreConsumer()
