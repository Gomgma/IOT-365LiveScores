CREATE TABLE IF NOT EXISTS matches (
    match_id    BIGINT PRIMARY KEY,
    home_team   VARCHAR(80) NOT NULL,
    away_team   VARCHAR(80) NOT NULL,
    start_time  TIMESTAMPTZ NOT NULL,
    score       VARCHAR(9)  NOT NULL DEFAULT '0-0',
    minute      SMALLINT    NOT NULL DEFAULT 0,
    status      VARCHAR(16) NOT NULL DEFAULT 'SCHEDULED'
                CHECK (status IN ('SCHEDULED', 'LIVE', 'HALF_TIME', 'FINISHED')),
    last_seq    BIGINT      NOT NULL DEFAULT 0,
    yellow_home SMALLINT    NOT NULL DEFAULT 0,
    red_home    SMALLINT    NOT NULL DEFAULT 0,
    yellow_away SMALLINT    NOT NULL DEFAULT 0,
    red_away    SMALLINT    NOT NULL DEFAULT 0,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_matches_status ON matches (status);

CREATE TABLE IF NOT EXISTS match_events (
    event_id  VARCHAR(64) PRIMARY KEY,
    match_id  BIGINT      NOT NULL REFERENCES matches(match_id),
    seq       BIGINT      NOT NULL,
    type      VARCHAR(16) NOT NULL,
    minute    SMALLINT    NOT NULL,
    team      VARCHAR(8)  NULL CHECK (team IN ('home', 'away')),
    player    VARCHAR(80) NULL,
    reason    VARCHAR(24) NULL,
    score     VARCHAR(9)  NOT NULL,
    ts        TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_match_events_match_seq ON match_events (match_id, seq);
