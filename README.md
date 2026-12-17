# Real-Time Live Football Score System

A real-time live football score ingestion and query service built with **FastAPI**, **Apache Kafka** (KRaft mode, 12 partitions), **Redis** (atomic Lua state machine), and **PostgreSQL** (`asyncpg`).

## Project Structure

- `app/config.py`: Environment-based service configuration
- `app/models.py`: Request/event validation and `ScoreView` / `MatchView` builders
- `app/db.py`: Async PostgreSQL repository (`matches` and `match_events`)
- `app/redis_client.py`: Redis hash/set/zset store, atomic Lua event application, and stats counters
- `app/kafka_client.py`: `aiokafka` producer (`acks=1`, `linger_ms=5`, `compression_type="lz4"`) and topic provisioning
- `app/consumer.py`: Kafka consumer (`score-consumer`) with Redis pipelining and ~1s coalesced PostgreSQL flushing
- `app/routes.py`: All 9 `/api/v1` REST endpoints
- `app/main.py`: FastAPI application lifecycle, web dashboard serving (`/`), request counter middleware, and structured error handlers
- `app/static/`: Real-time Matchday Center GUI (`index.html`, `styles.css`, `app.js`) served at `/`
- `docker-compose.yml`: Redis, PostgreSQL (with `init.sql`), and Kafka (KRaft mode, 12 partitions)
- `init.sql`: PostgreSQL schema and indexes
- `scripts/verify_system.py`: Functional, edge-case, and concurrent batch load-test suite

## Running Locally

1. Start infrastructure services:
   ```bash
   docker-compose up -d
   ```

2. Create and activate `.venv`, then install dependencies:
   ```bash
   python -m venv .venv
   .venv\Scripts\activate
   pip install -r requirements.txt
   ```

3. Start the API, embedded Kafka consumer, and web GUI:
   ```bash
   uvicorn app.main:app --host 0.0.0.0 --port 8000
   ```
   Then open `http://localhost:8000` in your browser for the Live Scores GUI (or `http://localhost:8000/docs` for Swagger UI).

4. Run the verification and load-test suite:
   ```bash
   python scripts/verify_system.py
   ```
