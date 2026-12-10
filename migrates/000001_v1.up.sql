CREATE TABLE events (
    event_id TEXT PRIMARY KEY,
    trace_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    product_id TEXT NOT NULL,
    event_timestamp TIMESTAMPTZ NOT NULL,
    quantity INTEGER,
    new_stock INTEGER,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_events_product_id
    ON events(product_id);

CREATE INDEX idx_events_timestamp
    ON events(event_timestamp);