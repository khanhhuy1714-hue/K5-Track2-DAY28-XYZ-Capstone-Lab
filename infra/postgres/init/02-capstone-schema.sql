-- Capstone Day 28 · CRM, ERP, Serving schema & CDC Publication
-- Runs against database `capstone` after roles/databases are bootstrapped.
-- Idempotent: safe to re-run without destroying existing data.

\connect capstone

CREATE SCHEMA IF NOT EXISTS crm;
CREATE SCHEMA IF NOT EXISTS erp;
CREATE SCHEMA IF NOT EXISTS serving;

-- Source table: CRM Accounts
-- Note: Segment credit caps are intentionally enforced by the Silver ODCS Data Contract
-- (not as a Postgres CHECK constraint) so contract violation & quarantine tests can inject
-- out-of-bound credit_vnd rows via CDC.
CREATE TABLE IF NOT EXISTS crm.accounts (
    id           TEXT PRIMARY KEY,
    display_name TEXT NOT NULL,
    region       TEXT NOT NULL,
    segment      TEXT NOT NULL CHECK (segment IN ('sme', 'mid', 'enterprise')),
    status       TEXT NOT NULL CHECK (status IN ('active', 'paused', 'pending')),
    credit_vnd   BIGINT NOT NULL CHECK (credit_vnd >= 0),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Source table: ERP Orders
-- ON DELETE CASCADE ensures deleting an account emits cascading WAL deletes so Silver FK
-- integrity holds after account deletion.
CREATE TABLE IF NOT EXISTS erp.orders (
    id          TEXT PRIMARY KEY,
    account_id  TEXT NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
    amount_vnd  BIGINT NOT NULL CHECK (amount_vnd >= 0),
    status      TEXT NOT NULL CHECK (status IN ('draft', 'confirmed', 'paid')),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Source table: ERP Credit Requests
CREATE TABLE IF NOT EXISTS erp.credit_requests (
    id              TEXT PRIMARY KEY,
    account_id      TEXT NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
    requested_vnd   BIGINT NOT NULL CHECK (requested_vnd > 0),
    reason          TEXT NOT NULL,
    status          TEXT NOT NULL CHECK (status IN ('submitted', 'approved', 'rejected')),
    idempotency_key TEXT NOT NULL UNIQUE,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Serving table published atomically from Gold
CREATE TABLE IF NOT EXISTS serving.account_features (
    account_id                 TEXT PRIMARY KEY,
    display_name               TEXT NOT NULL,
    region                     TEXT NOT NULL,
    segment                    TEXT NOT NULL,
    status                     TEXT NOT NULL,
    credit_vnd                 BIGINT NOT NULL,
    confirmed_orders_count     INTEGER NOT NULL,
    confirmed_total_vnd        BIGINT NOT NULL,
    open_credit_requests_count INTEGER NOT NULL,
    gold_version               BIGINT NOT NULL,
    published_at               TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_orders_account_id ON erp.orders(account_id);
CREATE INDEX IF NOT EXISTS idx_credit_requests_account_id ON erp.credit_requests(account_id);
CREATE INDEX IF NOT EXISTS idx_serving_region ON serving.account_features(region);

-- Full replica identity ensures Debezium DELETE events include full row/key metadata
ALTER TABLE crm.accounts REPLICA IDENTITY FULL;
ALTER TABLE erp.orders REPLICA IDENTITY FULL;
ALTER TABLE erp.credit_requests REPLICA IDENTITY FULL;

-- Logical replication publication for Debezium
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'day28_publication') THEN
        CREATE PUBLICATION day28_publication
            FOR TABLE crm.accounts, erp.orders, erp.credit_requests;
    END IF;
END
$$;

-- Least-privilege grants (applied if roles exist)
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'cdc') THEN
        GRANT USAGE ON SCHEMA crm, erp TO cdc;
        GRANT SELECT ON ALL TABLES IN SCHEMA crm, erp TO cdc;
        ALTER DEFAULT PRIVILEGES IN SCHEMA crm GRANT SELECT ON TABLES TO cdc;
        ALTER DEFAULT PRIVILEGES IN SCHEMA erp GRANT SELECT ON TABLES TO cdc;
    END IF;

    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ingest') THEN
        GRANT USAGE ON SCHEMA serving TO ingest;
        GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA serving TO ingest;
        ALTER DEFAULT PRIVILEGES IN SCHEMA serving GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO ingest;
    END IF;

    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agent_app') THEN
        GRANT USAGE ON SCHEMA crm, erp, serving TO agent_app;
        GRANT SELECT ON ALL TABLES IN SCHEMA crm, erp, serving TO agent_app;
        GRANT INSERT ON erp.credit_requests TO agent_app;
    END IF;
END
$$;
