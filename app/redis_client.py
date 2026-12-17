import json
import time
from typing import Any

import redis.asyncio as aioredis

from app.config import settings
from app.models import APIError, format_iso_utc


# Atomic Lua script for applying a single event to Redis match state, timeline,
# deduplication set, live set, 24h TTL on FINISHED, and stats counters.
APPLY_EVENT_LUA = """
local match_key = KEYS[1]
local events_key = KEYS[2]
local seen_key = KEYS[3]
local live_key = KEYS[4]
local stats_key = KEYS[5]

local match_id = ARGV[1]
local event_id = ARGV[2]
local ev_type = ARGV[3]
local seq = tonumber(ARGV[4])
local score = ARGV[5]
local minute = ARGV[6]
local team = ARGV[7]
local reason = ARGV[8]
local updated_at = ARGV[9]
local timeline_json = ARGV[10]
local ttl_sec = tonumber(ARGV[11])

if redis.call('EXISTS', match_key) == 0 then
    return 'missing'
end

local cur_status = redis.call('HGET', match_key, 'status') or 'SCHEDULED'
local last_seq = tonumber(redis.call('HGET', match_key, 'last_seq') or '0')
local status_seq = tonumber(redis.call('HGET', match_key, 'status_seq') or '0')

if ev_type == 'SCORE_UPDATE' then
    if seq > last_seq then
        redis.call('HSET', match_key,
            'score', score,
            'minute', minute,
            'last_seq', tostring(seq),
            'updated_at', updated_at
        )
        redis.call('HINCRBY', stats_key, 'events_applied', 1)
        if cur_status == 'FINISHED' then
            redis.call('EXPIRE', match_key, ttl_sec)
        end
        return 'applied'
    else
        redis.call('HINCRBY', stats_key, 'events_stale', 1)
        return 'stale'
    end
end

-- Timeline event: deduplicate via event_id
if event_id ~= '' then
    if redis.call('SISMEMBER', seen_key, event_id) == 1 then
        redis.call('HINCRBY', stats_key, 'events_duplicate', 1)
        return 'duplicate'
    end
    redis.call('SADD', seen_key, event_id)
end

-- Store in timeline ZSET ordered by seq
if timeline_json ~= '' then
    redis.call('ZADD', events_key, seq, timeline_json)
end

-- Update score and minute only if seq > last_seq
if seq > last_seq then
    redis.call('HSET', match_key,
        'score', score,
        'minute', minute,
        'last_seq', tostring(seq)
    )
end

-- Update status independently via status_seq
local new_status = nil
if ev_type == 'KICKOFF' or ev_type == 'SECOND_HALF' then
    new_status = 'LIVE'
elseif ev_type == 'HALF_TIME' then
    new_status = 'HALF_TIME'
elseif ev_type == 'FULL_TIME' then
    new_status = 'FINISHED'
end

if new_status ~= nil and seq > status_seq then
    redis.call('HSET', match_key, 'status', new_status, 'status_seq', tostring(seq))
    cur_status = new_status
    if new_status == 'LIVE' or new_status == 'HALF_TIME' then
        redis.call('SADD', live_key, match_id)
    elseif new_status == 'FINISHED' then
        redis.call('SREM', live_key, match_id)
    end
end

-- Count cards from unique timeline events regardless of seq
if ev_type == 'YELLOW_CARD' then
    if team == 'home' then
        redis.call('HINCRBY', match_key, 'yh', 1)
    elseif team == 'away' then
        redis.call('HINCRBY', match_key, 'ya', 1)
    end
elseif ev_type == 'RED_CARD' then
    if team == 'home' then
        redis.call('HINCRBY', match_key, 'rh', 1)
        if reason == 'SECOND_YELLOW' then
            redis.call('HINCRBY', match_key, 'yh', 1)
        end
    elseif team == 'away' then
        redis.call('HINCRBY', match_key, 'ra', 1)
        if reason == 'SECOND_YELLOW' then
            redis.call('HINCRBY', match_key, 'ya', 1)
        end
    end
end

redis.call('HSET', match_key, 'updated_at', updated_at)

if cur_status == 'FINISHED' then
    redis.call('EXPIRE', match_key, ttl_sec)
    redis.call('EXPIRE', events_key, ttl_sec)
    redis.call('EXPIRE', seen_key, ttl_sec)
end

redis.call('HINCRBY', stats_key, 'events_applied', 1)
return 'applied'
"""

NEXT_AUTO_SEQ_LUA = """
local last_seq = tonumber(redis.call('HGET', KEYS[1], 'last_seq') or '0')
local auto_seq = tonumber(redis.call('GET', KEYS[2]) or '0')
local nxt = math.max(last_seq, auto_seq) + 1
redis.call('SET', KEYS[2], tostring(nxt))
return nxt
"""


class RedisStore:
    """Async Redis client wrapper managing match cache, Lua scripts, and stats."""

    STATS_KEY = "stats:counters"
    IDS_KEY = "matches:ids"
    LIVE_KEY = "matches:live"

    def __init__(self) -> None:
        self.client: aioredis.Redis | None = None
        self.apply_script: Any = None
        self.auto_seq_script: Any = None

    async def connect(self) -> None:
        """Connect to Redis and register Lua scripts."""
        self.client = aioredis.from_url(
            settings.redis_url,
            encoding="utf-8",
            decode_responses=True,
            max_connections=64,
        )
        await self.client.ping()
        self.apply_script = self.client.register_script(APPLY_EVENT_LUA)
        self.auto_seq_script = self.client.register_script(NEXT_AUTO_SEQ_LUA)

    async def close(self) -> None:
        """Close Redis connection pool."""
        if self.client is not None:
            await self.client.aclose()
            self.client = None

    def _require_client(self) -> aioredis.Redis:
        if self.client is None:
            raise APIError(503, "UNAVAILABLE", "redis is unavailable")
        return self.client

    async def ping(self) -> None:
        """Verify Redis connectivity."""
        client = self._require_client()
        await client.ping()

    @staticmethod
    def match_key(match_id: int) -> str:
        return f"match:{match_id}"

    @staticmethod
    def events_key(match_id: int) -> str:
        return f"match:{match_id}:events"

    @staticmethod
    def seen_key(match_id: int) -> str:
        return f"match:{match_id}:seen"

    @staticmethod
    def auto_seq_key(match_id: int) -> str:
        return f"match:{match_id}:auto_seq"

    async def seed_match(self, row: dict[str, Any], set_ttl_if_finished: bool = True) -> None:
        """Populate Redis match hash and index sets from a DB row or initial state."""
        client = self._require_client()
        match_id = int(row["match_id"])
        mkey = self.match_key(match_id)

        start_time = row["start_time"]
        if not isinstance(start_time, str):
            start_time = format_iso_utc(start_time)

        updated_at = row["updated_at"]
        if not isinstance(updated_at, str):
            updated_at = format_iso_utc(updated_at)

        status = str(row.get("status", "SCHEDULED"))
        last_seq = str(row.get("last_seq", 0))
        mapping = {
            "home_team": str(row["home_team"]),
            "away_team": str(row["away_team"]),
            "start_time": start_time,
            "score": str(row.get("score", "0-0")),
            "minute": str(row.get("minute", 0)),
            "status": status,
            "last_seq": last_seq,
            "status_seq": str(row.get("status_seq", last_seq)),
            "yh": str(row.get("yh", row.get("yellow_home", 0))),
            "rh": str(row.get("rh", row.get("red_home", 0))),
            "ya": str(row.get("ya", row.get("yellow_away", 0))),
            "ra": str(row.get("ra", row.get("red_away", 0))),
            "updated_at": updated_at,
        }

        async with client.pipeline(transaction=False) as pipe:
            pipe.hset(mkey, mapping=mapping)
            pipe.sadd(self.IDS_KEY, str(match_id))
            if status in ("LIVE", "HALF_TIME"):
                pipe.sadd(self.LIVE_KEY, str(match_id))
            else:
                pipe.srem(self.LIVE_KEY, str(match_id))
            if set_ttl_if_finished and status == "FINISHED":
                pipe.expire(mkey, settings.finished_ttl_sec)
            await pipe.execute()

    async def get_match_hash(self, match_id: int) -> dict[str, str] | None:
        """Fetch match:{id} hash from Redis."""
        client = self._require_client()
        data = await client.hgetall(self.match_key(match_id))
        return data if data else None

    async def get_match_hashes(self, match_ids: list[int]) -> dict[int, dict[str, str]]:
        """Pipeline-fetch multiple match:{id} hashes."""
        if not match_ids:
            return {}
        client = self._require_client()
        async with client.pipeline(transaction=False) as pipe:
            for mid in match_ids:
                pipe.hgetall(self.match_key(mid))
            results = await pipe.execute()
        return {mid: res for mid, res in zip(match_ids, results) if res}

    async def match_exists(self, match_id: int) -> bool:
        """Check membership in matches:ids."""
        client = self._require_client()
        return bool(await client.sismember(self.IDS_KEY, str(match_id)))

    async def matches_exist_batch(self, match_ids: list[int]) -> set[int]:
        """Batch check membership in matches:ids using SMISMEMBER."""
        if not match_ids:
            return set()
        client = self._require_client()
        unique_ids = list(dict.fromkeys(match_ids))
        flags = await client.smismember(self.IDS_KEY, [str(mid) for mid in unique_ids])
        return {mid for mid, flag in zip(unique_ids, flags) if flag}

    async def get_live_match_ids(self) -> list[int]:
        """Return sorted integer IDs from matches:live."""
        client = self._require_client()
        raw = await client.smembers(self.LIVE_KEY)
        return sorted(int(x) for x in raw)

    async def get_timeline_events(
        self,
        match_id: int,
        after_seq: int,
        limit: int,
    ) -> list[dict[str, Any]]:
        """Read timeline events with seq > after_seq from Redis ZSET."""
        client = self._require_client()
        raw_items = await client.zrangebyscore(
            self.events_key(match_id),
            min=f"({after_seq}",
            max="+inf",
            start=0,
            num=limit,
        )
        return [json.loads(item) for item in raw_items]

    async def next_auto_seq(self, match_id: int) -> int:
        """Allocate a monotonic arrival sequence number when seq is omitted."""
        self._require_client()
        val = await self.auto_seq_script(
            keys=[self.match_key(match_id), self.auto_seq_key(match_id)]
        )
        return int(val)

    async def record_ingest_stats(self, received: int = 0, rejected: int = 0) -> None:
        """Atomically update ingest counters and rate window in Redis."""
        if received == 0 and rejected == 0:
            return
        client = self._require_client()
        now = time.time()
        async with client.pipeline(transaction=False) as pipe:
            if received:
                pipe.hincrby(self.STATS_KEY, "events_received", received)
                bucket_key = f"stats:rate:{int(now)}"
                pipe.incrby(bucket_key, received)
                pipe.expire(bucket_key, 10)
            if rejected:
                pipe.hincrby(self.STATS_KEY, "events_rejected", rejected)
            await pipe.execute()

    async def increment_requests(self) -> None:
        """Atomically increment HTTP request counter in Redis."""
        if self.client is None:
            return
        try:
            await self.client.hincrby(self.STATS_KEY, "requests", 1)
        except Exception:
            pass

    async def get_stats(self, uptime_sec: float) -> dict[str, Any]:
        """Read atomic stats counters, match count, and recent events/sec from Redis."""
        client = self._require_client()
        now_sec = int(time.time())
        rate_keys = [f"stats:rate:{now_sec - offset}" for offset in range(3)]
        async with client.pipeline(transaction=False) as pipe:
            pipe.hgetall(self.STATS_KEY)
            pipe.scard(self.IDS_KEY)
            pipe.mget(rate_keys)
            counters, match_count, rate_vals = await pipe.execute()

        counters = counters or {}
        events_received = int(counters.get("events_received", 0))
        events_applied = int(counters.get("events_applied", 0))
        events_duplicate = int(counters.get("events_duplicate", 0))
        events_stale = int(counters.get("events_stale", 0))
        events_rejected = int(counters.get("events_rejected", 0))
        requests = int(counters.get("requests", 0))

        # Compute recent 3-second sliding window rate when active, else overall average.
        bucket_counts = [int(v) for v in (rate_vals or []) if v is not None]
        if bucket_counts:
            events_per_sec = int(sum(bucket_counts) / len(bucket_counts))
        elif events_received > 0 and uptime_sec > 0:
            events_per_sec = int(events_received / uptime_sec)
        else:
            events_per_sec = 0

        return {
            "events_received": events_received,
            "events_applied": events_applied,
            "events_duplicate": events_duplicate,
            "events_stale": events_stale,
            "events_rejected": events_rejected,
            "events_per_sec": events_per_sec,
            "requests": requests,
            "matches": int(match_count or 0),
            "uptime_sec": round(uptime_sec, 1),
        }


redis_store = RedisStore()
