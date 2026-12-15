#!/usr/bin/env bash
set -euo pipefail
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<'SQL'
\getenv cdc CDC_PASSWORD
\getenv ingest INGEST_DB_PASSWORD
\getenv app APP_DB_PASSWORD
\getenv airflow AIRFLOW_DB_PASSWORD
\getenv litellm LITELLM_DB_PASSWORD
\getenv langfuse LANGFUSE_DB_PASSWORD
\getenv agent AGENT_DB_PASSWORD
CREATE ROLE cdc LOGIN REPLICATION PASSWORD :'cdc';
CREATE ROLE ingest LOGIN PASSWORD :'ingest';
CREATE ROLE agent_app LOGIN PASSWORD :'app';
CREATE ROLE airflow LOGIN PASSWORD :'airflow';
CREATE ROLE litellm LOGIN PASSWORD :'litellm';
CREATE ROLE langfuse LOGIN PASSWORD :'langfuse';
CREATE ROLE agent_state LOGIN PASSWORD :'agent';
CREATE DATABASE capstone;
CREATE DATABASE airflow OWNER airflow;
CREATE DATABASE litellm OWNER litellm;
CREATE DATABASE langfuse OWNER langfuse;
CREATE DATABASE agent OWNER agent_state;
REVOKE CONNECT ON DATABASE capstone, airflow, litellm, langfuse, agent FROM PUBLIC;
GRANT CONNECT ON DATABASE capstone TO cdc, ingest, agent_app;
\connect capstone
CREATE EXTENSION vector;
CREATE SCHEMA crm;
CREATE SCHEMA erp;
CREATE SCHEMA serving AUTHORIZATION ingest;
CREATE TABLE crm.accounts (
    id text PRIMARY KEY, display_name text NOT NULL,
    region text NOT NULL, segment text NOT NULL CHECK (segment IN ('sme','mid','enterprise')),
    status text NOT NULL CHECK (status IN ('active','paused','pending')),
    credit_vnd bigint NOT NULL CHECK (credit_vnd >= 0), updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE erp.orders (
    id text PRIMARY KEY, account_id text NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
    amount_vnd bigint NOT NULL CHECK (amount_vnd >= 0),
    status text NOT NULL CHECK (status IN ('draft','confirmed','paid')),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE erp.credit_requests (
    id text PRIMARY KEY, account_id text NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
    requested_vnd bigint NOT NULL CHECK (requested_vnd > 0), reason text NOT NULL,
    status text NOT NULL CHECK (status IN ('submitted','approved','rejected')),
    idempotency_key text NOT NULL UNIQUE, updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE serving.account_features (
    account_id text PRIMARY KEY, display_name text NOT NULL, region text NOT NULL, segment text NOT NULL,
    credit_vnd bigint NOT NULL, confirmed_order_count bigint NOT NULL, confirmed_total_vnd bigint NOT NULL,
    open_credit_requests bigint NOT NULL, gold_version bigint NOT NULL
);
ALTER TABLE serving.account_features OWNER TO ingest;
CREATE PUBLICATION day28_publication FOR TABLE crm.accounts, erp.orders, erp.credit_requests;
GRANT USAGE ON SCHEMA crm, erp TO cdc, agent_app;
GRANT SELECT ON crm.accounts, erp.orders, erp.credit_requests TO cdc, agent_app;
GRANT INSERT ON erp.credit_requests TO agent_app;
GRANT USAGE ON SCHEMA serving TO agent_app;
GRANT SELECT ON serving.account_features TO agent_app;
SQL
