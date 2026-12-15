"""Business handlers for mcp-data (CRM, ERP, Gold, Lineage, Dataset schemas)."""

from __future__ import annotations

import os
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Callable

from services.shared.auth import TokenClaims, require_tool_role
from services.shared.validators import (
    VALID_CREDIT_STATUS,
    VALID_ORDER_STATUS,
    VALID_SEGMENTS,
    ValidationError,
    validate_account_id,
)

DATASET_SCHEMAS: dict[str, dict[str, Any]] = {
    "crm.accounts": {
        "layer": "source",
        "columns": ["id", "display_name", "region", "segment", "status", "credit_vnd", "updated_at"],
        "description": "Danh sách khách hàng doanh nghiệp (CRM).",
        "constraints": "status in (active, paused, pending); segment in (sme, mid, enterprise); credit_vnd >= 0",
    },
    "erp.orders": {
        "layer": "source",
        "columns": ["id", "account_id", "amount_vnd", "status", "updated_at"],
        "description": "Đơn hàng của khách hàng (ERP). Chỉ analyst/admin được đọc.",
        "constraints": "status in (draft, confirmed, paid); amount_vnd >= 0",
    },
    "erp.credit_requests": {
        "layer": "source",
        "columns": ["id", "account_id", "requested_vnd", "reason", "status", "idempotency_key", "updated_at"],
        "description": "Yêu cầu điều chỉnh/nâng hạn mức tín dụng (ERP). Chỉ analyst/admin được đọc.",
        "constraints": "status in (submitted, approved, rejected); requested_vnd > 0",
    },
    "gold.account_facts": {
        "layer": "gold",
        "columns": ["account_id", "credit_vnd", "confirmed_orders", "confirmed_total_vnd", "open_credit_requests", "gold_version"],
        "description": "Tổng hợp theo khách hàng trên tầng Gold (Delta Lakehouse).",
    },
    "gold.region_summary": {
        "layer": "gold",
        "columns": ["region", "account_count", "total_credit_vnd", "confirmed_total_vnd"],
        "description": "Tổng hợp theo vùng miền trên tầng Gold (Delta Lakehouse).",
    },
    "docs": {
        "layer": "knowledge",
        "columns": ["doc_id", "title", "category", "min_role", "content"],
        "description": "Tài liệu chính sách nội bộ trên Qdrant (384 chiều, lọc theo vai trò).",
    },
}


def _serialize_row(row: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key, val in row.items():
        if isinstance(val, (datetime, date)):
            out[key] = val.isoformat()
        elif isinstance(val, Decimal):
            out[key] = int(val) if val == int(val) else float(val)
        else:
            out[key] = val
    return out


def _get_db_url() -> str:
    url = (
        os.environ.get("DATABASE_URL")
        or os.environ.get("APP_DSN")
        or os.environ.get("APP_DB_URL")
        or ""
    )
    if not url:
        raise RuntimeError("DATABASE_URL/APP_DSN is not configured for mcp-data.")
    return url


def _get_pipeline_config() -> tuple[str, dict[str, str]]:
    base_url = os.environ.get("PIPELINE_URL", "http://pipeline:8000").rstrip("/")
    token = os.environ.get("PIPELINE_TOKEN", "")
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    return base_url, headers


def _default_query_db(sql: str, params: tuple[Any, ...]) -> list[dict[str, Any]]:
    import psycopg
    from psycopg.rows import dict_row

    with psycopg.connect(_get_db_url(), row_factory=dict_row) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
    return [_serialize_row(dict(r)) for r in rows]


def _default_pipeline_get(path: str, params: dict[str, Any] | None = None) -> Any:
    import httpx

    base_url, headers = _get_pipeline_config()
    with httpx.Client(timeout=15.0) as client:
        resp = client.get(f"{base_url}{path}", headers=headers, params=params)
        resp.raise_for_status()
        return resp.json()


class McpDataHandlers:
    """Testable service methods for mcp-data."""

    def __init__(
        self,
        query_db: Callable[[str, tuple[Any, ...]], list[dict[str, Any]]] | None = None,
        pipeline_get: Callable[[str, dict[str, Any] | None], Any] | None = None,
    ) -> None:
        self._query_db = query_db or _default_query_db
        self._pipeline_get = pipeline_get or _default_pipeline_get

    def describe_dataset(self, claims: TokenClaims, name: str | None = None) -> dict[str, Any]:
        require_tool_role(claims.role, "describe_dataset")
        tables_meta: Any = None
        try:
            tables_meta = self._pipeline_get("/tables", None)
        except Exception:
            tables_meta = None

        if name:
            key = name.strip()
            if key not in DATASET_SCHEMAS:
                raise ValidationError(
                    f"Dataset '{key}' không tồn tại. Chọn một trong: {', '.join(DATASET_SCHEMAS)}."
                )
            return {
                "dataset": key,
                "schema": DATASET_SCHEMAS[key],
                "live_tables": tables_meta,
            }
        return {"datasets": DATASET_SCHEMAS, "live_tables": tables_meta}

    def read_crm(
        self,
        claims: TokenClaims,
        account_id: str | None = None,
        region: str | None = None,
        segment: str | None = None,
        limit: int = 20,
    ) -> dict[str, Any]:
        require_tool_role(claims.role, "read_crm")
        if limit < 1 or limit > 200:
            raise ValidationError("limit phải nằm trong khoảng 1..200.")

        clauses: list[str] = []
        params: list[Any] = []
        if account_id is not None:
            clauses.append("id = %s")
            params.append(validate_account_id(account_id))
        if region is not None:
            if not region.strip():
                raise ValidationError("region không được rỗng.")
            clauses.append("region = %s")
            params.append(region.strip())
        if segment is not None:
            seg = segment.strip().lower()
            if seg not in VALID_SEGMENTS:
                raise ValidationError(f"segment phải thuộc {sorted(VALID_SEGMENTS)}.")
            clauses.append("segment = %s")
            params.append(seg)

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = (
            "SELECT id, display_name, region, segment, status, credit_vnd, updated_at "
            f"FROM crm.accounts {where_sql} ORDER BY id ASC LIMIT %s"
        )
        params.append(int(limit))
        rows = self._query_db(sql, tuple(params))
        return {"source": "crm.accounts", "count": len(rows), "rows": rows}

    def read_erp(
        self,
        claims: TokenClaims,
        account_id: str | None = None,
        kind: str = "orders",
        status: str | None = None,
        limit: int = 20,
    ) -> dict[str, Any]:
        require_tool_role(claims.role, "read_erp")
        if limit < 1 or limit > 200:
            raise ValidationError("limit phải nằm trong khoảng 1..200.")
        clean_kind = (kind or "orders").strip().lower()
        if clean_kind not in {"orders", "credit_requests"}:
            raise ValidationError("kind phải là 'orders' hoặc 'credit_requests'.")

        clauses: list[str] = []
        params: list[Any] = []
        if account_id is not None:
            clauses.append("account_id = %s")
            params.append(validate_account_id(account_id))

        if status is not None:
            clean_status = status.strip().lower()
            valid_set = VALID_ORDER_STATUS if clean_kind == "orders" else VALID_CREDIT_STATUS
            if clean_status not in valid_set:
                raise ValidationError(f"status cho {clean_kind} phải thuộc {sorted(valid_set)}.")
            clauses.append("status = %s")
            params.append(clean_status)

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        if clean_kind == "orders":
            sql = (
                "SELECT id, account_id, amount_vnd, status, updated_at "
                f"FROM erp.orders {where_sql} ORDER BY updated_at DESC, id ASC LIMIT %s"
            )
        else:
            sql = (
                "SELECT id, account_id, requested_vnd, reason, status, idempotency_key, updated_at "
                f"FROM erp.credit_requests {where_sql} ORDER BY updated_at DESC, id ASC LIMIT %s"
            )
        params.append(int(limit))
        rows = self._query_db(sql, tuple(params))
        return {"source": f"erp.{clean_kind}", "count": len(rows), "rows": rows}

    def query_gold(
        self,
        claims: TokenClaims,
        view: str = "account_facts",
        account_id: str | None = None,
    ) -> dict[str, Any]:
        require_tool_role(claims.role, "query_gold")
        clean_view = (view or "account_facts").strip().lower()
        if clean_view not in {"account_facts", "region_summary"}:
            raise ValidationError("view phải là 'account_facts' hoặc 'region_summary'.")

        publication = self._pipeline_get("/publication", None)
        gold_version = publication.get("gold_version")

        if clean_view == "region_summary":
            summary = self._pipeline_get("/gold/region_summary", None)
            rows = summary.get("rows", summary) if isinstance(summary, dict) else summary
            return {
                "view": "region_summary",
                "gold_version": gold_version,
                "published_at": publication.get("published_at"),
                "rows": rows,
            }

        if account_id is not None:
            clean_acc = validate_account_id(account_id)
            fact = self._pipeline_get(f"/facts/{clean_acc}", None)
            if isinstance(fact, dict) and "gold_version" not in fact:
                fact["gold_version"] = gold_version
            return {
                "view": "account_facts",
                "gold_version": gold_version,
                "published_at": publication.get("published_at"),
                "fact": fact,
            }

        rows = self._query_db(
            "SELECT * FROM serving.account_features ORDER BY account_id ASC LIMIT %s",
            (50,),
        )
        return {
            "view": "account_facts",
            "gold_version": gold_version,
            "published_at": publication.get("published_at"),
            "count": len(rows),
            "rows": rows,
        }

    def get_lineage(self, claims: TokenClaims, limit: int = 10) -> dict[str, Any]:
        require_tool_role(claims.role, "get_lineage")
        if limit < 1 or limit > 100:
            raise ValidationError("limit phải nằm trong khoảng 1..100.")
        publication = self._pipeline_get("/publication", None)
        lineage = self._pipeline_get("/lineage/events", {"limit": int(limit)})
        events = lineage.get("events", lineage) if isinstance(lineage, dict) else lineage
        return {
            "gold_version": publication.get("gold_version"),
            "publication": publication,
            "events": events,
        }
