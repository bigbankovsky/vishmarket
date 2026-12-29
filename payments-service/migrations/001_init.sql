CREATE TABLE IF NOT EXISTS accounts (
    user_id VARCHAR(128) PRIMARY KEY,
    balance BIGINT NOT NULL DEFAULT 0 CHECK (balance >= 0),
    version BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS inbox_messages (
    message_id UUID PRIMARY KEY,
    order_id UUID NOT NULL,
    processed BOOLEAN NOT NULL DEFAULT FALSE,
    result_status VARCHAR(32) NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    processed_at TIMESTAMPTZ NULL
);

CREATE TABLE IF NOT EXISTS order_debit_ledger (
    order_id UUID PRIMARY KEY,
    user_id VARCHAR(128) NOT NULL,
    amount BIGINT NOT NULL,
    status VARCHAR(32) NOT NULL CHECK (status IN ('DEBITED', 'FAILED')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS outbox_events (
    event_id UUID PRIMARY KEY,
    aggregate_id UUID NOT NULL,
    event_type VARCHAR(64) NOT NULL,
    routing_key VARCHAR(64) NOT NULL,
    payload JSONB NOT NULL,
    published BOOLEAN NOT NULL DEFAULT FALSE,
    published_at TIMESTAMPTZ NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_payments_outbox_unpublished ON outbox_events (created_at) WHERE published = FALSE;
