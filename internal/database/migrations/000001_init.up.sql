CREATE TABLE IF NOT EXISTS rates (
    id UUID PRIMARY KEY,
    from_currency TEXT NOT NULL,
    to_currency TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('PROCESSING', 'DONE', 'FAILED')),
    value NUMERIC(20, 10),
    idempotency_key TEXT NOT NULL UNIQUE,
    updated_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_rates_currencies_done
    ON rates(from_currency, to_currency, updated_at DESC)
    WHERE status = 'DONE' AND updated_at IS NOT NULL;
