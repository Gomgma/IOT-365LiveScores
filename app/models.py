from datetime import datetime, timezone
import re
from typing import Any
import uuid


VALID_MATCH_STATUSES = {"SCHEDULED", "LIVE", "HALF_TIME", "FINISHED"}
VALID_EVENT_TYPES = {
    "KICKOFF",
    "GOAL",
    "YELLOW_CARD",
    "RED_CARD",
    "HALF_TIME",
    "SECOND_HALF",
    "FULL_TIME",
    "SCORE_UPDATE",
}
TEAM_REQUIRED_TYPES = {"GOAL", "YELLOW_CARD", "RED_CARD"}
VALID_TEAMS = {"home", "away"}
VALID_RED_REASONS = {"STRAIGHT_RED", "SECOND_YELLOW"}
SCORE_RE = re.compile(r"^\d+-\d+$")


class APIError(Exception):
    """Structured API error rendered in the fixed v1 error envelope."""

    def __init__(self, status_code: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message


def is_strict_int(value: Any) -> bool:
    """Return True if value is an int and not a bool."""
    return isinstance(value, int) and not isinstance(value, bool)


def parse_iso_utc(value: Any) -> datetime:
    """Parse an ISO 8601 timestamp string, treating naive timestamps as UTC."""
    if not isinstance(value, str) or not value.strip():
        raise ValueError("timestamp must be a non-empty ISO 8601 string")
    dt = datetime.fromisoformat(value.strip())
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def format_iso_utc(dt: datetime) -> str:
    """Format a datetime as ISO 8601 UTC with trailing 'Z'."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def now_utc() -> datetime:
    """Return current UTC datetime."""
    return datetime.now(timezone.utc)


def validate_match_create(payload: Any) -> tuple[int, str, str, datetime]:
    """Validate POST /matches request body."""
    if not isinstance(payload, dict):
        raise APIError(400, "INVALID_BODY", "request body must be a JSON object")

    match_id = payload.get("match_id")
    if not is_strict_int(match_id) or match_id <= 0:
        raise APIError(400, "VALIDATION_ERROR", "match_id must be a positive integer")

    home_team = payload.get("home_team")
    away_team = payload.get("away_team")
    if not isinstance(home_team, str) or not (1 <= len(home_team.strip()) <= 80):
        raise APIError(400, "VALIDATION_ERROR", "home_team must be a string (1-80 chars)")
    if not isinstance(away_team, str) or not (1 <= len(away_team.strip()) <= 80):
        raise APIError(400, "VALIDATION_ERROR", "away_team must be a string (1-80 chars)")

    start_time_raw = payload.get("start_time")
    try:
        start_time = parse_iso_utc(start_time_raw)
    except ValueError as exc:
        raise APIError(400, "VALIDATION_ERROR", f"invalid start_time: {exc}") from exc

    return match_id, home_team.strip(), away_team.strip(), start_time


def validate_event_dict(raw: Any) -> dict[str, Any]:
    """Validate and normalize an incoming event dictionary."""
    if not isinstance(raw, dict):
        raise APIError(422, "INVALID_EVENT", "event must be a JSON object")

    match_id = raw.get("match_id")
    if not is_strict_int(match_id) or match_id <= 0:
        raise APIError(422, "INVALID_EVENT", "match_id must be a positive integer")

    ev_type = raw.get("type")
    if ev_type is None:
        ev_type = "SCORE_UPDATE"
    if not isinstance(ev_type, str) or ev_type not in VALID_EVENT_TYPES:
        raise APIError(422, "INVALID_EVENT", f"unsupported event type: {ev_type!r}")

    score = raw.get("score")
    if not isinstance(score, str) or len(score) > 9 or not SCORE_RE.match(score):
        raise APIError(422, "INVALID_SCORE", "score must be in '<home>-<away>' format")

    minute = raw.get("minute")
    if not is_strict_int(minute) or not (0 <= minute <= 150):
        raise APIError(422, "INVALID_MINUTE", "minute must be an integer between 0 and 150")

    seq = raw.get("seq")
    if seq is not None:
        if not is_strict_int(seq) or seq < 1:
            raise APIError(422, "INVALID_SEQ", "seq must be an integer >= 1")

    team = raw.get("team")
    if ev_type in TEAM_REQUIRED_TYPES:
        if team not in VALID_TEAMS:
            raise APIError(422, "INVALID_TEAM", "team must be 'home' or 'away'")
    elif team is not None and team not in VALID_TEAMS:
        raise APIError(422, "INVALID_TEAM", "team must be 'home' or 'away'")

    player = raw.get("player")
    if player is not None:
        if not isinstance(player, str) or len(player) > 80:
            raise APIError(422, "INVALID_EVENT", "player must be a string up to 80 chars")

    reason = raw.get("reason")
    if reason is not None:
        if not isinstance(reason, str) or len(reason) > 24:
            raise APIError(422, "INVALID_EVENT", "reason must be a string up to 24 chars")
        if ev_type == "RED_CARD" and reason not in VALID_RED_REASONS:
            raise APIError(422, "INVALID_EVENT", "red card reason must be STRAIGHT_RED or SECOND_YELLOW")

    event_id = raw.get("event_id")
    if event_id is not None:
        if not isinstance(event_id, str) or not (1 <= len(event_id) <= 64):
            raise APIError(422, "INVALID_EVENT", "event_id must be a non-empty string up to 64 chars")
    elif ev_type != "SCORE_UPDATE":
        event_id = f"srv-{match_id}-{uuid.uuid4().hex[:16]}"

    ts_raw = raw.get("ts")
    if ts_raw is None:
        ts_str = format_iso_utc(now_utc())
    else:
        try:
            ts_str = format_iso_utc(parse_iso_utc(ts_raw))
        except ValueError as exc:
            raise APIError(422, "INVALID_EVENT", f"invalid ts: {exc}") from exc

    normalized: dict[str, Any] = {
        "match_id": match_id,
        "type": ev_type,
        "score": score,
        "minute": minute,
        "seq": seq,
        "ts": ts_str,
    }
    if event_id is not None:
        normalized["event_id"] = event_id
    if team is not None:
        normalized["team"] = team
    if player is not None:
        normalized["player"] = player
    if reason is not None:
        normalized["reason"] = reason
    return normalized


def build_score_view(match_id: int, data: dict[str, Any]) -> dict[str, Any]:
    """Build ScoreView dictionary from a Redis hash or DB record."""
    return {
        "match_id": int(match_id),
        "home_team": str(data["home_team"]),
        "away_team": str(data["away_team"]),
        "score": str(data.get("score", "0-0")),
        "minute": int(data.get("minute", 0)),
        "status": str(data.get("status", "SCHEDULED")),
    }


def build_match_view(match_id: int, data: dict[str, Any]) -> dict[str, Any]:
    """Build MatchView dictionary from a Redis hash or DB record."""
    view = build_score_view(match_id, data)
    start_time = data["start_time"]
    if isinstance(start_time, datetime):
        start_time = format_iso_utc(start_time)

    updated_at = data["updated_at"]
    if isinstance(updated_at, datetime):
        updated_at = format_iso_utc(updated_at)

    yh = int(data.get("yh", data.get("yellow_home", 0)))
    rh = int(data.get("rh", data.get("red_home", 0)))
    ya = int(data.get("ya", data.get("yellow_away", 0)))
    ra = int(data.get("ra", data.get("red_away", 0)))

    view.update(
        {
            "start_time": str(start_time),
            "cards": {
                "home": {"yellow": yh, "red": rh},
                "away": {"yellow": ya, "red": ra},
            },
            "updated_at": str(updated_at),
        }
    )
    return view


def build_timeline_event_dict(event: dict[str, Any]) -> dict[str, Any]:
    """Build canonical timeline event JSON object stored in Redis and returned by GET /events."""
    item: dict[str, Any] = {
        "event_id": event["event_id"],
        "seq": int(event["seq"]),
        "type": event["type"],
        "minute": int(event["minute"]),
        "score": event["score"],
        "ts": event["ts"],
    }
    if event.get("team") is not None:
        item["team"] = event["team"]
    if event.get("player") is not None:
        item["player"] = event["player"]
    if event.get("reason") is not None:
        item["reason"] = event["reason"]
    return item
