#!/usr/bin/env python3
"""Container entrypoint for deterministic data generation and Postgres seeding.

Usage:
  - `python seed.py` (used by `scripts/verify.py` CP2 determinism check):
    generates deterministic datasets into a temporary directory using DATA_SEED
    and prints canonical JSON checksums (idempotent, read-only safe).
  - `python seed.py --apply` (used by `seed-source` one-shot container):
    writes generated files to DATA_OUT_DIR and upserts CRM/ERP tables in Postgres.
"""

from __future__ import annotations

import argparse
import json
import os
import tempfile
from pathlib import Path

import generate_data
import seed_postgres


def main() -> None:
    parser = argparse.ArgumentParser(description="Deterministic seed runner for Capstone Day 28.")
    parser.add_argument("--seed", type=int, default=int(os.getenv("DATA_SEED", "28")))
    parser.add_argument("--out-dir", type=Path, default=Path(os.getenv("DATA_OUT_DIR", "/data/generated")))
    parser.add_argument("--apply", action="store_true", help="Write to --out-dir and bootstrap Postgres if empty.")
    parser.add_argument("--force", action="store_true", help="Explicitly overwrite existing CRM/ERP fixture rows.")
    parser.add_argument("--truncate", action="store_true", help="Truncate tables before seeding.")
    args = parser.parse_args()

    if args.apply:
        manifest = generate_data.generate_all(out_dir=args.out_dir, seed=args.seed)
        seed_postgres.seed_database(args.out_dir, truncate=args.truncate, force=args.force)
        print(json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True))
    else:
        with tempfile.TemporaryDirectory() as tmp:
            manifest = generate_data.generate_all(out_dir=Path(tmp), seed=args.seed)
            print(json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
