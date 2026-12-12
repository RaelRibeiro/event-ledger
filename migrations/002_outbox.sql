CREATE TABLE IF NOT EXISTS outbox (
    sequence INTEGER PRIMARY KEY,
    event_id TEXT NOT NULL UNIQUE REFERENCES events(id),
    acknowledged_at TEXT
);

CREATE INDEX IF NOT EXISTS outbox_pending ON outbox(sequence)
WHERE acknowledged_at IS NULL;
