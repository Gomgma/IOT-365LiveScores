from datetime import datetime
from typing import Any

import asyncpg

from app.config import settings
from app.models import APIError, format_iso_utc, parse_iso_utc


class Database:
    """Async PostgreSQL repository backed by an asyncpg connection pool."""

    def __init__(self) -> None:
        self.pool: asyncpg.Pool | None = None

    async def connect(self) -> None:
        """Initialize the asyncpg connection pool."""
        self.pool = await asyncpg.create_pool(
            dsn=settings.postgres_dsn,
            min_size=2,
            max_size=20,
            command_timeout=10,
        )

    async def close(self) -> None:
        """Close the asyncpg connection pool."""
        if self.pool is not None:
            await self.pool.close()
            self.pool = None

    def _require_pool(self) -> asyncpg.Pool:
        if self.pool is None:
            raise APIError(503, "UNAVAILABLE", "database is unavailable")
        return self.pool

    async def ping(self) -> None:
        """Verify PostgreSQL connectivity."""
        pool = self._require_pool()
        await pool.fetchval("SELECT 1")

    async def create_match(
        self,
        match_id: int,
        home_team: str,
        away_team: str,
        start_time: datetime,
    ) -> dict[str, Any]:
        """Insert a new match row and return its initial state dictionary."""
        pool = self._require_pool()
        try:
            row = await pool.fetchrow(
                """
                INSERT INTO matches (match_id, home_team, away_team, start_time, updated_at)
                VALUES ($1, $2, $3, $4, NOW())
                RETURNING match_id, home_team, away_team, start_time, score, minute,
                          status, last_seq, yellow_home, red_home, yellow_away, red_away, updated_at
                """,
                match_id,
                home_team,
                away_team,
                start_time,
            )
        except asyncpg.UniqueViolationError as exc:
            raise APIError(409, "MATCH_ALREADY_EXISTS", "match already exists") from exc
        return dict(row)

    async def get_match(self, match_id: int) -> dict[str, Any] | None:
        """Fetch a single match row by match_id."""
        pool = self._require_pool()
        row = await pool.fetchrow(
            """
            SELECT match_id, home_team, away_team, start_time, score, minute,
                   status, last_seq, yellow_home, red_home, yellow_away, red_away, updated_at
            FROM matches
            WHERE match_id = $1
            """,
            match_id,
        )
        return dict(row) if row is not None else None

    async def list_all_matches(self) -> list[dict[str, Any]]:
        """Fetch all matches ordered by match_id."""
        pool = self._require_pool()
        rows = await pool.fetch(
            """
            SELECT match_id, home_team, away_team, start_time, score, minute,
                   status, last_seq, yellow_home, red_home, yellow_away, red_away, updated_at
            FROM matches
            ORDER BY match_id ASC
            """
        )
        return [dict(r) for r in rows]

    async def get_match_events(
        self,
        match_id: int,
        after_seq: int,
        limit: int,
    ) -> list[dict[str, Any]]:
        """Fetch timeline events for a match ordered by seq."""
        pool = self._require_pool()
        rows = await pool.fetch(
            """
            SELECT event_id, seq, type, minute, team, player, reason, score, ts
            FROM match_events
            WHERE match_id = $1 AND seq > $2
            ORDER BY seq ASC
            LIMIT $3
            """,
            match_id,
            after_seq,
            limit,
        )
        events: list[dict[str, Any]] = []
        for r in rows:
            item: dict[str, Any] = {
                "event_id": r["event_id"],
                "seq": int(r["seq"]),
                "type": r["type"],
                "minute": int(r["minute"]),
                "score": r["score"],
                "ts": format_iso_utc(r["ts"]),
            }
            if r["team"] is not None:
                item["team"] = r["team"]
            if r["player"] is not None:
                item["player"] = r["player"]
            if r["reason"] is not None:
                item["reason"] = r["reason"]
            events.append(item)
        return events

    async def flush_match_snapshots(self, snapshots: list[dict[str, Any]]) -> None:
        """Persist coalesced match state snapshots to PostgreSQL."""
        if not snapshots:
            return
        pool = self._require_pool()
        records = [
            (
                int(s["match_id"]),
                str(s["score"]),
                int(s["minute"]),
                str(s["status"]),
                int(s["last_seq"]),
                int(s["yh"]),
                int(s["rh"]),
                int(s["ya"]),
                int(s["ra"]),
                parse_iso_utc(s["updated_at"]),
            )
            for s in snapshots
        ]
        await pool.executemany(
            """
            UPDATE matches
            SET score = $2,
                minute = $3,
                status = $4,
                last_seq = GREATEST(last_seq, $5),
                yellow_home = $6,
                red_home = $7,
                yellow_away = $8,
                red_away = $9,
                updated_at = $10
            WHERE match_id = $1
            """,
            records,
        )

    async def insert_match_events(self, events: list[dict[str, Any]]) -> None:
        """Batch-insert timeline events into match_events with idempotency."""
        if not events:
            return
        pool = self._require_pool()
        records = [
            (
                str(e["event_id"]),
                int(e["match_id"]),
                int(e["seq"]),
                str(e["type"]),
                int(e["minute"]),
                e.get("team"),
                e.get("player"),
                e.get("reason"),
                str(e["score"]),
                parse_iso_utc(e["ts"]),
            )
            for e in events
        ]
        await pool.executemany(
            """
            INSERT INTO match_events (
                event_id, match_id, seq, type, minute, team, player, reason, score, ts
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            ON CONFLICT (event_id) DO NOTHING
            """,
            records,
        )


db = Database()
