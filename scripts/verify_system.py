#!/usr/bin/env python3
"""Comprehensive end-to-end verification and load test for Live Score API."""

from concurrent.futures import ThreadPoolExecutor, as_completed
import http.client
import json
import os
import sys
import time
from typing import Any
from urllib.parse import urlparse

import redis

BASE_URL = os.getenv("API_BASE_URL", "http://127.0.0.1:8000/api/v1")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")


def _parse_base() -> tuple[str, int, str]:
    parsed = urlparse(BASE_URL)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 8000
    prefix = parsed.path.rstrip("/")
    return host, port, prefix


HOST, PORT, PREFIX = _parse_base()


def http_request(
    method: str,
    path: str,
    body: Any = None,
    raw_body: bytes | None = None,
    conn: http.client.HTTPConnection | None = None,
) -> tuple[int, dict[str, Any]]:
    own_conn = conn is None
    if conn is None:
        conn = http.client.HTTPConnection(HOST, PORT, timeout=30)
    try:
        headers = {"Content-Type": "application/json"}
        payload = raw_body
        if payload is None and body is not None:
            payload = json.dumps(body, separators=(",", ":")).encode("utf-8")
        conn.request(method, f"{PREFIX}{path}", body=payload, headers=headers)
        resp = conn.getresponse()
        data = resp.read()
        return resp.status, json.loads(data.decode("utf-8")) if data else {}
    finally:
        if own_conn:
            conn.close()


def assert_error_envelope(status: int, data: dict[str, Any], expected_status: int, expected_code: str) -> None:
    assert status == expected_status, f"Expected HTTP {expected_status}, got {status}: {data}"
    assert data.get("status") == "error", f"Missing error status envelope: {data}"
    assert data.get("code") == expected_code, f"Expected code {expected_code}, got {data}"
    assert isinstance(data.get("message"), str) and data["message"], f"Missing message: {data}"


def wait_for_consumer(expected_received: int, timeout: float = 15.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        st, stats = http_request("GET", "/stats")
        assert st == 200
        processed = stats["events_applied"] + stats["events_duplicate"] + stats["events_stale"]
        if stats["events_received"] >= expected_received and processed >= stats["events_received"]:
            return stats
        time.sleep(0.1)
    _, stats = http_request("GET", "/stats")
    raise AssertionError(f"Consumer did not drain in time: {stats}")


def test_health() -> None:
    st, data = http_request("GET", "/health")
    assert st == 200 and data.get("status") == "ok" and "time" in data, f"Health failed: {st} {data}"
    print("[PASS] Health check")


def test_matches_and_errors() -> int:
    run_base = int(time.time()) % 100000 * 100
    m1 = run_base + 1
    m2 = run_base + 2
    m3 = run_base + 3

    # Create matches
    for mid, h, a in [
        (m1, "Barcelona", "Real Madrid"),
        (m2, "Arsenal", "Chelsea"),
        (m3, "Liverpool", "Man City"),
    ]:
        st, data = http_request(
            "POST",
            "/matches",
            {"match_id": mid, "home_team": h, "away_team": a, "start_time": "2025-02-01T20:00:00"},
        )
        assert st == 201 and data == {"status": "created", "match_id": mid}, f"Create failed: {st} {data}"

    # 409 Conflict
    st, data = http_request(
        "POST",
        "/matches",
        {"match_id": m1, "home_team": "X", "away_team": "Y", "start_time": "2025-02-01T20:00:00Z"},
    )
    assert_error_envelope(st, data, 409, "MATCH_ALREADY_EXISTS")

    # 400 Invalid JSON & validation errors
    st, data = http_request("POST", "/matches", raw_body=b"{bad-json")
    assert_error_envelope(st, data, 400, "INVALID_JSON")

    st, data = http_request("POST", "/matches", {"match_id": -5, "home_team": "A", "away_team": "B", "start_time": "2025-02-01T20:00:00"})
    assert_error_envelope(st, data, 400, "VALIDATION_ERROR")

    st, data = http_request("GET", "/matches?status=invalid")
    assert_error_envelope(st, data, 400, "VALIDATION_ERROR")

    # 404 Not Found
    st, data = http_request("GET", f"/matches/{run_base + 999}/score")
    assert_error_envelope(st, data, 404, "MATCH_NOT_FOUND")

    st, data = http_request("GET", f"/matches/{run_base + 999}")
    assert_error_envelope(st, data, 404, "MATCH_NOT_FOUND")

    # List & pagination
    st, data = http_request("GET", "/matches?status=all&limit=2&offset=0")
    assert st == 200 and data["limit"] == 2 and data["offset"] == 0 and data["total"] >= 3
    assert len(data["matches"]) == 2
    assert data["matches"][0]["match_id"] < data["matches"][1]["match_id"]

    # 413 Batch too large
    big_batch = {"events": [{"match_id": m1, "score": "0-0", "minute": 1, "seq": i + 1} for i in range(5001)]}
    st, data = http_request("POST", "/events/batch", big_batch)
    assert_error_envelope(st, data, 413, "BATCH_TOO_LARGE")

    # 422 Event validation errors
    bad_events = [
        ({"match_id": m1, "score": "bad", "minute": 10, "seq": 1}, 422, "INVALID_SCORE"),
        ({"match_id": m1, "score": "1-0", "minute": 151, "seq": 1}, 422, "INVALID_MINUTE"),
        ({"match_id": m1, "type": "GOAL", "score": "1-0", "minute": 10, "seq": 1}, 422, "INVALID_TEAM"),
        ({"match_id": m1, "score": "1-0", "minute": 10, "seq": 0}, 422, "INVALID_SEQ"),
        ({"match_id": m1, "type": "UNKNOWN", "score": "1-0", "minute": 10, "seq": 1}, 422, "INVALID_EVENT"),
        ({"match_id": run_base + 999, "score": "1-0", "minute": 10, "seq": 1}, 404, "MATCH_NOT_FOUND"),
    ]
    for ev, exp_st, exp_code in bad_events:
        st, data = http_request("POST", "/events", ev)
        assert_error_envelope(st, data, exp_st, exp_code)

    print("[PASS] Match CRUD, listing/pagination, and all error responses (400/404/409/413/422)")
    return run_base


def test_event_rules_and_cache_fallback(run_base: int) -> None:
    m1 = run_base + 1
    m2 = run_base + 2
    r = redis.from_url(REDIS_URL, decode_responses=True)

    _, stats_before = http_request("GET", "/stats")
    base_received = stats_before["events_received"]

    events = [
        # 1. Kickoff (seq 1)
        {"event_id": f"{run_base}-1", "match_id": m1, "seq": 1, "type": "KICKOFF", "minute": 0, "score": "0-0"},
        # 2. Goal ahead (seq 20)
        {"event_id": f"{run_base}-20", "match_id": m1, "seq": 20, "type": "GOAL", "minute": 40, "score": "2-0", "team": "home", "player": "R. Silva"},
        # 3. Late SCORE_UPDATE (seq 10) -> must NOT revert score/minute (stale)
        {"match_id": m1, "seq": 10, "type": "SCORE_UPDATE", "minute": 20, "score": "1-0"},
        # 4. Late YELLOW_CARD (seq 12) -> must NOT revert score/minute, MUST count card & appear in timeline
        {"event_id": f"{run_base}-12", "match_id": m1, "seq": 12, "type": "YELLOW_CARD", "minute": 25, "score": "1-0", "team": "home", "player": "Gavi"},
        # 5. Duplicate YELLOW_CARD -> must NOT double-count
        {"event_id": f"{run_base}-12", "match_id": m1, "seq": 12, "type": "YELLOW_CARD", "minute": 25, "score": "1-0", "team": "home", "player": "Gavi"},
        # 6. SECOND_YELLOW RED_CARD on away -> increments away yellow AND away red
        {"event_id": f"{run_base}-30", "match_id": m1, "seq": 30, "type": "RED_CARD", "minute": 60, "score": "2-0", "team": "away", "player": "K. Torres", "reason": "SECOND_YELLOW"},
        # 7. HALF_TIME (seq 35) then late KICKOFF (seq 2) -> status remains HALF_TIME
        {"event_id": f"{run_base}-35", "match_id": m1, "seq": 35, "type": "HALF_TIME", "minute": 45, "score": "2-0"},
        {"event_id": f"{run_base}-2", "match_id": m1, "seq": 2, "type": "KICKOFF", "minute": 1, "score": "0-0"},
    ]

    for ev in events:
        st, data = http_request("POST", "/events", ev)
        assert st == 202 and data == {"status": "accepted"}, f"Ingest failed: {st} {data}"

    # Legacy minimal body (no type, no seq)
    st, data = http_request("POST", "/events", {"match_id": m1, "score": "3-0", "minute": 75})
    assert st == 202

    stats_after = wait_for_consumer(base_received + len(events) + 1)
    assert stats_after["events_duplicate"] > stats_before["events_duplicate"]
    assert stats_after["events_stale"] > stats_before["events_stale"]

    # Check MatchView
    st, mv = http_request("GET", f"/matches/{m1}")
    assert st == 200
    assert mv["score"] == "3-0", f"Expected score 3-0, got {mv}"
    assert mv["minute"] == 75, f"Expected minute 75, got {mv}"
    assert mv["status"] == "HALF_TIME", f"Expected HALF_TIME, got {mv}"
    assert mv["cards"]["home"] == {"yellow": 1, "red": 0}, f"Home cards wrong: {mv['cards']}"
    assert mv["cards"]["away"] == {"yellow": 1, "red": 1}, f"Away SECOND_YELLOW cards wrong: {mv['cards']}"

    # Check ?status=live includes HALF_TIME match
    st, live_list = http_request("GET", "/matches?status=live")
    assert st == 200
    assert any(m["match_id"] == m1 for m in live_list["matches"]), "HALF_TIME match missing from ?status=live"

    # Check timeline ordering & cursor pagination (no SCORE_UPDATEs!)
    st, tl = http_request("GET", f"/matches/{m1}/events?after_seq=0&limit=100")
    assert st == 200
    seqs = [e["seq"] for e in tl["events"]]
    assert seqs == [1, 2, 12, 20, 30, 35], f"Unexpected timeline seqs: {seqs}"
    assert all(e["type"] != "SCORE_UPDATE" for e in tl["events"])

    st, tl_after = http_request("GET", f"/matches/{m1}/events?after_seq=12&limit=2")
    assert st == 200 and [e["seq"] for e in tl_after["events"]] == [20, 30]

    # Finish match -> verify TTL & removal from matches:live
    st, _ = http_request(
        "POST",
        "/events",
        {"event_id": f"{run_base}-90", "match_id": m1, "seq": 90, "type": "FULL_TIME", "minute": 90, "score": "3-0"},
    )
    assert st == 202
    wait_for_consumer(stats_after["events_received"] + 1)
    assert not r.sismember("matches:live", str(m1)), "Finished match still in matches:live"
    ttl = r.ttl(f"match:{m1}")
    assert 0 < ttl <= 86400, f"Expected 24h TTL on finished match, got {ttl}"

    # Wait >1.2s for coalesced DB flush, then test Redis cache miss -> DB fallback repopulation
    time.sleep(1.3)
    r.delete(f"match:{m1}")
    assert r.exists(f"match:{m1}") == 0
    st, score_view = http_request("GET", f"/matches/{m1}/score")
    assert st == 200
    assert score_view["score"] == "3-0" and score_view["status"] == "FINISHED"
    assert r.exists(f"match:{m1}") == 1, "Redis hash was not repopulated on DB fallback"

    # Test partial batch with > 10 errors
    batch_events = [{"match_id": m2, "type": "KICKOFF", "score": "0-0", "minute": 0, "seq": 1, "event_id": f"{run_base}-m2-1"}]
    for i in range(12):
        batch_events.append({"match_id": m2, "score": "bad", "minute": 10, "seq": i + 2})
    batch_events.append({"match_id": m2, "type": "GOAL", "score": "1-0", "minute": 15, "seq": 20, "team": "home", "player": "Saka", "event_id": f"{run_base}-m2-20"})
    st, bresp = http_request("POST", "/events/batch", {"events": batch_events})
    assert st == 202
    assert bresp["accepted"] == 2 and bresp["rejected"] == 12, f"Unexpected batch counts: {bresp}"
    assert len(bresp["errors"]) == 10, f"Expected max 10 errors, got {len(bresp['errors'])}"
    assert bresp["errors"][0] == {"index": 1, "code": "INVALID_SCORE"}

    r.close()
    print("[PASS] Out-of-order seq, idempotency, SECOND_YELLOW, TTL, DB fallback, partial batch")


def test_concurrent_load(run_base: int) -> None:
    # Create 12 matches to spread across all 12 Kafka partitions
    match_ids = [run_base + 10 + i for i in range(12)]
    for mid in match_ids:
        st, _ = http_request(
            "POST",
            "/matches",
            {"match_id": mid, "home_team": f"Home{mid}", "away_team": f"Away{mid}", "start_time": "2025-02-01T20:00:00"},
        )
        assert st == 201

    _, stats_before = http_request("GET", "/stats")
    total_batches = 60
    batch_size = 1000  # 60,000 events total
    total_events = total_batches * batch_size

    def send_worker(batch_idx: int) -> int:
        conn = http.client.HTTPConnection(HOST, PORT, timeout=30)
        try:
            mid = match_ids[batch_idx % len(match_ids)]
            base_seq = (batch_idx // len(match_ids)) * batch_size + 1
            events = [
                {
                    "match_id": mid,
                    "type": "SCORE_UPDATE",
                    "score": f"{(base_seq + j) % 5}-0",
                    "minute": (base_seq + j) % 90,
                    "seq": base_seq + j,
                }
                for j in range(batch_size)
            ]
            st, resp = http_request("POST", "/events/batch", {"events": events}, conn=conn)
            assert st == 202 and resp["accepted"] == batch_size, f"Batch failed: {st} {resp}"
            return resp["accepted"]
        finally:
            conn.close()

    t0 = time.perf_counter()
    accepted_sum = 0
    with ThreadPoolExecutor(max_workers=12) as pool:
        futures = [pool.submit(send_worker, i) for i in range(total_batches)]
        for fut in as_completed(futures):
            accepted_sum += fut.result()
    ingest_elapsed = time.perf_counter() - t0
    assert accepted_sum == total_events

    expected_total_received = stats_before["events_received"] + total_events
    stats_after = wait_for_consumer(expected_total_received, timeout=30.0)
    total_elapsed = time.perf_counter() - t0

    processed = (
        stats_after["events_applied"]
        + stats_after["events_duplicate"]
        + stats_after["events_stale"]
    )
    assert stats_after["events_received"] == processed, (
        f"Lost events detected! received={stats_after['events_received']} != processed={processed} ({stats_after})"
    )

    ingest_eps = total_events / ingest_elapsed
    e2e_eps = total_events / total_elapsed
    print(
        f"[PASS] Concurrent load test: {total_events} events, 0 lost | "
        f"ingest={ingest_eps:,.0f} events/sec | e2e={e2e_eps:,.0f} events/sec | "
        f"server_reported={stats_after['events_per_sec']:,} events/sec"
    )


def main() -> int:
    test_health()
    run_base = test_matches_and_errors()
    test_event_rules_and_cache_fallback(run_base)
    test_concurrent_load(run_base)
    print("\nALL VERIFICATION CHECKS PASSED!")
    return 0


if __name__ == "__main__":
    sys.exit(main())
