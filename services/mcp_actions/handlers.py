"""Business handlers for mcp-actions (idempotent ERP credit request creation)."""

from __future__ import annotations

import os
from typing import Any, Callable

from services.shared.auth import TokenClaims, require_tool_role
from services.shared.validators import (
    ValidationError,
    derive_request_id,
    validate_credit_request_args,
)


def _get_db_url() -> str:
    url = (
        os.environ.get("DATABASE_URL")
        or os.environ.get("APP_DSN")
        or os.environ.get("APP_DB_URL")
        or ""
    )
    if not url:
        raise RuntimeError("DATABASE_URL/APP_DSN is not configured for mcp-actions.")
    return url


def _default_insert_credit_request(
    account_id: str,
    requested_vnd: int,
    reason: str,
    idempotency_key: str,
    request_id: str,
) -> dict[str, Any]:
    import psycopg
    from psycopg.rows import dict_row

    with psycopg.connect(_get_db_url(), row_factory=dict_row) as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute("SELECT id FROM crm.accounts WHERE id = %s", (account_id,))
                if cur.fetchone() is None:
                    raise LookupError(f"Tài khoản {account_id} không tồn tại trong CRM.")

                cur.execute(
                    """
                    INSERT INTO erp.credit_requests
                        (id, account_id, requested_vnd, reason, status, idempotency_key, updated_at)
                    VALUES (%s, %s, %s, %s, 'submitted', %s, NOW())
                    ON CONFLICT (idempotency_key) DO NOTHING
                    RETURNING id, status
                    """,
                    (request_id, account_id, requested_vnd, reason, idempotency_key),
                )
                inserted = cur.fetchone()
                if inserted is not None:
                    return {
                        "request_id": inserted["id"],
                        "status": inserted["status"],
                        "created": True,
                        "idempotent_replay": False,
                    }

                cur.execute(
                    "SELECT id, status FROM erp.credit_requests WHERE idempotency_key = %s",
                    (idempotency_key,),
                )
                existing = cur.fetchone()
                if existing is None:  # pragma: no cover - defensive
                    raise RuntimeError("Idempotency conflict detected but row missing.")
                return {
                    "request_id": existing["id"],
                    "status": existing["status"],
                    "created": False,
                    "idempotent_replay": True,
                }


class McpActionsHandlers:
    """Testable service methods for mcp-actions."""

    def __init__(
        self,
        insert_fn: Callable[[str, int, str, str, str], dict[str, Any]] | None = None,
    ) -> None:
        self._insert = insert_fn or _default_insert_credit_request

    def create_credit_request(
        self,
        claims: TokenClaims,
        account_id: str,
        requested_vnd: int,
        reason: str,
        idempotency_key: str,
    ) -> dict[str, Any]:
        require_tool_role(claims.role, "create_credit_request")
        clean_acc, clean_vnd, clean_reason, clean_key = validate_credit_request_args(
            account_id=account_id,
            requested_vnd=requested_vnd,
            reason=reason,
            idempotency_key=idempotency_key,
        )
        if clean_key is None:  # pragma: no cover - enforced by validator when passed
            raise ValidationError("idempotency_key là bắt buộc.")

        request_id = derive_request_id(clean_key)
        return self._insert(clean_acc, clean_vnd, clean_reason, clean_key, request_id)
