CREATE TABLE IF NOT EXISTS deliveries (
    delivery_id UUID PRIMARY KEY,
    idempotency_key VARCHAR(128) UNIQUE,
    payload CLOB NOT NULL,
    delivery_status VARCHAR(16) NOT NULL DEFAULT 'QUEUED',
    delivery_cycle INTEGER NOT NULL DEFAULT 1,
    attempts_in_cycle INTEGER NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMP WITH TIME ZONE,
    publication_pending BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS deliveries_pending
    ON deliveries(publication_pending, created_at);

CREATE TABLE IF NOT EXISTS delivery_attempts (
    delivery_id UUID NOT NULL REFERENCES deliveries(delivery_id),
    delivery_cycle INTEGER NOT NULL,
    attempt_number INTEGER NOT NULL,
    http_status INTEGER,
    transport_error VARCHAR(128),
    attempted_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (delivery_id, delivery_cycle, attempt_number)
);
