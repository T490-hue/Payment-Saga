-- Runs ONCE, on first start of an empty Postgres volume (docker-entrypoint-initdb.d).
-- One logical database per service. Services cannot join across them.
-- To re-run after changing this file:  docker compose down -v && docker compose up -d --build

CREATE DATABASE orchestrator_db;
CREATE DATABASE wallet_db;
CREATE DATABASE risk_db;
CREATE DATABASE notification_db;

-- ============================ orchestrator ============================
\connect orchestrator_db

CREATE TABLE sagas (
    id               UUID PRIMARY KEY,
    from_account_id  TEXT   NOT NULL,
    to_account_id    TEXT   NOT NULL,
    amount_cents     BIGINT NOT NULL CHECK (amount_cents > 0),
    currency         TEXT   NOT NULL,
    status           TEXT   NOT NULL CHECK (status IN
        ('started','reserved','risk_approved','committed','compensating','compensated','failed')),
    idempotency_key  TEXT   NOT NULL UNIQUE,   -- source of truth for idempotency
    request_hash     TEXT   NOT NULL,          -- detects key reuse with a different body
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- recovery worker scans only unfinished sagas
CREATE INDEX sagas_unfinished_idx ON sagas (updated_at)
    WHERE status NOT IN ('committed','compensated','failed');

-- transactional outbox: written in the SAME transaction as the terminal status change
CREATE TABLE outbox (
    id         BIGSERIAL PRIMARY KEY,
    event_type TEXT NOT NULL,
    payload    TEXT NOT NULL,
    published  BOOLEAN NOT NULL DEFAULT false,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE NOT published;

-- ============================== wallet ================================
\connect wallet_db

CREATE TABLE accounts (
    id              TEXT PRIMARY KEY,
    available_cents BIGINT NOT NULL DEFAULT 0 CHECK (available_cents >= 0),
    reserved_cents  BIGINT NOT NULL DEFAULT 0 CHECK (reserved_cents  >= 0)
);

CREATE TABLE reservations (
    saga_id       TEXT PRIMARY KEY,
    account_id    TEXT   NOT NULL REFERENCES accounts(id),
    to_account_id TEXT   NOT NULL REFERENCES accounts(id),
    amount        BIGINT NOT NULL CHECK (amount > 0),
    status        TEXT   NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','committed','released')),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX reservations_pending_idx ON reservations (saga_id) WHERE status = 'pending';

CREATE TABLE ledger_entries (
    id         BIGSERIAL PRIMARY KEY,
    saga_id    TEXT   NOT NULL,
    account_id TEXT   NOT NULL,
    amount     BIGINT NOT NULL,
    entry_type TEXT   NOT NULL CHECK (entry_type IN ('hold','commit_debit','commit_credit','release')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Seed total = 16,000,000 cents. scripts/verify-balances.sh checks against this.
INSERT INTO accounts (id, available_cents) VALUES
    ('alice', 5000000),
    ('bob',   5000000),
    ('carol', 1000000),
    ('fraud', 5000000);

-- =============================== risk =================================
\connect risk_db

CREATE TABLE risk_checks (
    id           BIGSERIAL PRIMARY KEY,
    saga_id      TEXT NOT NULL UNIQUE,         -- one decision per saga => idempotent
    amount       BIGINT NOT NULL,
    from_account TEXT NOT NULL,
    to_account   TEXT NOT NULL,
    approved     BOOLEAN NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ============================ notification ============================
\connect notification_db

CREATE TABLE notifications (
    id         BIGSERIAL PRIMARY KEY,
    saga_id    TEXT NOT NULL,
    event_type TEXT NOT NULL,
    payload    TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (saga_id, event_type)               -- de-duplicates redelivered events
);
