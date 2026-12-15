"""Unified Delta Lake & JSON object storage layer (MinIO S3 or local filesystem)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import boto3
import pyarrow as pa
from botocore.exceptions import ClientError
from deltalake import DeltaTable, write_deltalake

from app.config import Settings


class LakeStorage:
    """Reads/writes Delta tables and JSON artifacts to MinIO S3 or local directory."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._s3 = None
        if settings.is_s3:
            self._s3 = boto3.client(
                "s3",
                endpoint_url=settings.minio_endpoint,
                aws_access_key_id=settings.minio_access_key,
                aws_secret_access_key=settings.minio_secret_key,
                region_name=settings.minio_region,
            )
        else:
            Path(settings.lake_base_uri).mkdir(parents=True, exist_ok=True)

    @property
    def storage_options(self) -> dict[str, str] | None:
        if not self.settings.is_s3:
            return None
        return {
            "AWS_ENDPOINT_URL": self.settings.minio_endpoint,
            "AWS_ACCESS_KEY_ID": self.settings.minio_access_key,
            "AWS_SECRET_ACCESS_KEY": self.settings.minio_secret_key,
            "AWS_REGION": self.settings.minio_region,
            "AWS_ALLOW_HTTP": "true",
            "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
        }

    def table_uri(self, rel_path: str) -> str:
        clean = rel_path.strip("/")
        if self.settings.is_s3:
            return f"{self.settings.lake_base_uri}/{clean}"
        return str(Path(self.settings.lake_base_uri) / clean)

    def open_delta(self, rel_path: str, version: int | None = None) -> DeltaTable:
        uri = self.table_uri(rel_path)
        kwargs: dict[str, Any] = {}
        if self.storage_options is not None:
            kwargs["storage_options"] = self.storage_options
        if version is not None:
            kwargs["version"] = version
        return DeltaTable(uri, **kwargs)

    def table_exists(self, rel_path: str) -> bool:
        try:
            self.open_delta(rel_path)
            return True
        except Exception:
            return False

    def read_delta(self, rel_path: str, version: int | None = None) -> pa.Table:
        dt = self.open_delta(rel_path, version=version)
        return dt.to_pyarrow_table()

    def write_delta(self, rel_path: str, table: pa.Table, mode: str = "overwrite") -> int:
        uri = self.table_uri(rel_path)
        if not self.settings.is_s3:
            Path(uri).mkdir(parents=True, exist_ok=True)
        kwargs: dict[str, Any] = {
            "mode": mode,
            "schema_mode": "overwrite" if mode == "overwrite" else "merge",
        }
        if self.storage_options is not None:
            kwargs["storage_options"] = self.storage_options
        write_deltalake(uri, table, **kwargs)
        return self.open_delta(rel_path).version()

    def delta_info(self, rel_path: str) -> dict[str, Any]:
        if not self.table_exists(rel_path):
            return {"exists": False, "version": None, "rows": 0}
        dt = self.open_delta(rel_path)
        tbl = dt.to_pyarrow_table()
        return {"exists": True, "version": dt.version(), "rows": tbl.num_rows}

    def put_json(self, rel_path: str, payload: Any) -> str:
        clean = rel_path.strip("/")
        body = (json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode("utf-8")
        if self.settings.is_s3:
            assert self._s3 is not None
            self._s3.put_object(
                Bucket=self.settings.lake_bucket,
                Key=clean,
                Body=body,
                ContentType="application/json",
            )
            return f"s3://{self.settings.lake_bucket}/{clean}"
        dest = Path(self.settings.lake_base_uri) / clean
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(body)
        return str(dest)

    def get_json(self, rel_path: str) -> Any | None:
        clean = rel_path.strip("/")
        if self.settings.is_s3:
            assert self._s3 is not None
            try:
                resp = self._s3.get_object(Bucket=self.settings.lake_bucket, Key=clean)
                return json.loads(resp["Body"].read().decode("utf-8"))
            except ClientError as exc:
                code = exc.response.get("Error", {}).get("Code", "")
                if code in ("NoSuchKey", "404", "NotFound"):
                    return None
                raise
        dest = Path(self.settings.lake_base_uri) / clean
        if not dest.exists():
            return None
        return json.loads(dest.read_text(encoding="utf-8"))

    def list_json(self, prefix: str, limit: int = 50) -> list[dict[str, Any]]:
        clean_prefix = prefix.strip("/")
        if self.settings.is_s3:
            assert self._s3 is not None
            keys: list[str] = []
            paginator = self._s3.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=self.settings.lake_bucket, Prefix=clean_prefix):
                for obj in page.get("Contents", []):
                    key = obj["Key"]
                    if key.endswith(".json"):
                        keys.append(key)
            keys.sort(reverse=True)
            results: list[dict[str, Any]] = []
            for key in keys[:limit]:
                item = self.get_json(key)
                if item is not None:
                    results.append(item)
            return results

        root = Path(self.settings.lake_base_uri) / clean_prefix
        if not root.exists():
            return []
        files = sorted(root.rglob("*.json"), reverse=True)
        return [json.loads(p.read_text(encoding="utf-8")) for p in files[:limit]]
