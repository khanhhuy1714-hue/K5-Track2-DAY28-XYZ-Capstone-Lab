#!/usr/bin/env python3
"""Idempotent PostgreSQL seeder for Capstone Day 28 CRM/ERP tables.

Reads generated JSON files from --data-dir and upserts into:
  - crm.accounts
  - erp.orders
  - erp.credit_requests
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
from typing import Any


def _connect() -> Any:
    dsn = os.getenv("CAPSTONE_PG_DSN")
    host = os.getenv("PGHOST", "127.0.0.1")
    port = int(os.getenv("PGPORT", "5432"))
    dbname = os.getenv("PGDATABASE", "capstone")
    user = os.getenv("PGUSER", "postgres")
    password = os.getenv("PGPASSWORD") or os.getenv("PG_ADMIN_PASSWORD", "")

    try:
        import psycopg  # type: ignore

        if dsn:
            return psycopg.connect(dsn)
        return psycopg.connect(
            host=host,
            port=port,
            dbname=dbname,
            user=user,
            password=password,
        )
    except ImportError:
        import psycopg2  # type: ignore

        if dsn:
            return psycopg2.connect(dsn)
        return psycopg2.connect(
            host=host,
            port=port,
            dbname=dbname,
            user=user,
            password=password,
        )


def load_json(path: Path) -> list[dict[str, Any]]:
    return json.loads(path.read_text(encoding="utf-8"))


def seed_database(data_dir: Path, truncate: bool = False) -> dict[str, int]:
    accounts = load_json(data_dir / "accounts.json")
    orders = load_json(data_dir / "orders.json")
    credit_requests = load_json(data_dir / "credit_requests.json")

    with _connect() as conn:
        with conn.cursor() as cur:
            if truncate:
                cur.execute(
                    "TRUNCATE TABLE erp.credit_requests, erp.orders, crm.accounts RESTART IDENTITY CASCADE"
                )

            cur.executemany(
                """
                INSERT INTO crm.accounts (id, display_name, region, segment, status, credit_vnd, updated_at)
                VALUES (%(id)s, %(display_name)s, %(region)s, %(segment)s, %(status)s, %(credit_vnd)s, %(updated_at)s)
                ON CONFLICT (id) DO UPDATE SET
                    display_name = EXCLUDED.display_name,
                    region = EXCLUDED.region,
                    segment = EXCLUDED.segment,
                    status = EXCLUDED.status,
                    credit_vnd = EXCLUDED.credit_vnd,
                    updated_at = EXCLUDED.updated_at
                """,
                accounts,
            )

            cur.executemany(
                """
                INSERT INTO erp.orders (id, account_id, amount_vnd, status, updated_at)
                VALUES (%(id)s, %(account_id)s, %(amount_vnd)s, %(status)s, %(updated_at)s)
                ON CONFLICT (id) DO UPDATE SET
                    account_id = EXCLUDED.account_id,
                    amount_vnd = EXCLUDED.amount_vnd,
                    status = EXCLUDED.status,
                    updated_at = EXCLUDED.updated_at
                """,
                orders,
            )

            cur.executemany(
                """
                INSERT INTO erp.credit_requests (
                    id, account_id, requested_vnd, reason, status, idempotency_key, updated_at
                )
                VALUES (
                    %(id)s, %(account_id)s, %(requested_vnd)s, %(reason)s, %(status)s, %(idempotency_key)s, %(updated_at)s
                )
                ON CONFLICT (id) DO UPDATE SET
                    account_id = EXCLUDED.account_id,
                    requested_vnd = EXCLUDED.requested_vnd,
                    reason = EXCLUDED.reason,
                    status = EXCLUDED.status,
                    idempotency_key = EXCLUDED.idempotency_key,
                    updated_at = EXCLUDED.updated_at
                """,
                credit_requests,
            )
        conn.commit()

    return {
        "accounts": len(accounts),
        "orders": len(orders),
        "credit_requests": len(credit_requests),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Seed CRM/ERP tables in Postgres capstone database.")
    parser.add_argument("--data-dir", type=Path, default=Path(os.getenv("DATA_OUT_DIR", "data/generated")))
    parser.add_argument("--truncate", action="store_true", help="Truncate tables before loading (e.g. when changing seed).")
    args = parser.parse_args()

    counts = seed_database(args.data_dir, truncate=args.truncate)
    print(f"Seeded Postgres capstone: {json.dumps(counts)}")


if __name__ == "__main__":
    main()
