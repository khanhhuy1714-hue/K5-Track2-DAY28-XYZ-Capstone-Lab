"""Business handlers for mcp-knowledge (LiteLLM embed -> Qdrant RBAC-filtered search)."""

from __future__ import annotations

import os
from typing import Any, Callable

from services.shared.auth import (
    TokenClaims,
    get_allowed_doc_min_roles,
    read_secret_or_file,
    require_tool_role,
)
from services.shared.validators import DOC_ID_RE, VALID_DOC_CATEGORIES, ValidationError

EMBEDDING_DIM = 384


def _default_embed(text: str) -> list[float]:
    import httpx

    litellm_url = os.environ.get("LITELLM_URL", "http://litellm:4000").rstrip("/")
    api_key = read_secret_or_file(
        "EMBED_KEY_FILE",
        "MCP_KNOWLEDGE_LITELLM_KEY",
        "LITELLM_API_KEY",
        "LITELLM_MASTER_KEY",
    )
    model = os.environ.get("EMBED_MODEL_ALIAS", "embed")
    headers = {"Content-Type": "application/json"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"

    with httpx.Client(timeout=30.0) as client:
        resp = client.post(
            f"{litellm_url}/v1/embeddings",
            headers=headers,
            json={"model": model, "input": [text]},
        )
        resp.raise_for_status()
        body = resp.json()

    data = body.get("data") or []
    if not data or not isinstance(data[0].get("embedding"), list):
        raise RuntimeError("LiteLLM embeddings response missing embedding vector.")
    vec = data[0]["embedding"]
    if len(vec) != EMBEDDING_DIM:
        raise ValueError(f"Expected {EMBEDDING_DIM}-dim embedding, got {len(vec)}.")
    return vec


def _default_qdrant_post(path: str, payload: dict[str, Any]) -> dict[str, Any]:
    import httpx

    qdrant_url = os.environ.get("QDRANT_URL", "http://qdrant:6333").rstrip("/")
    api_key = os.environ.get("QDRANT_API_KEY", "")
    headers = {"Content-Type": "application/json"}
    if api_key:
        headers["api-key"] = api_key

    with httpx.Client(timeout=15.0) as client:
        resp = client.post(f"{qdrant_url}{path}", headers=headers, json=payload)
        resp.raise_for_status()
        return resp.json()


class McpKnowledgeHandlers:
    """Testable service methods for mcp-knowledge."""

    def __init__(
        self,
        embed_fn: Callable[[str], list[float]] | None = None,
        qdrant_post: Callable[[str, dict[str, Any]], dict[str, Any]] | None = None,
        collection_name: str | None = None,
    ) -> None:
        self._embed = embed_fn or _default_embed
        self._qdrant_post = qdrant_post or _default_qdrant_post
        self._collection = collection_name or os.environ.get("QDRANT_COLLECTION", "docs")

    def search_documents(
        self,
        claims: TokenClaims,
        query: str,
        top_k: int = 4,
        category: str | None = None,
    ) -> dict[str, Any]:
        require_tool_role(claims.role, "search_documents")
        if not isinstance(query, str) or not query.strip() or len(query.strip()) > 1000:
            raise ValidationError("query phải là chuỗi 1..1000 ký tự.")
        if top_k < 1 or top_k > 20:
            raise ValidationError("top_k phải nằm trong khoảng 1..20.")

        clean_cat: str | None = None
        if category is not None and category.strip():
            clean_cat = category.strip().lower()
            if clean_cat not in VALID_DOC_CATEGORIES:
                raise ValidationError(
                    f"category phải thuộc {sorted(VALID_DOC_CATEGORIES)}."
                )

        allowed_min_roles = get_allowed_doc_min_roles(claims.role)
        vector = self._embed(query.strip())
        if len(vector) != EMBEDDING_DIM:
            raise ValueError(f"Expected {EMBEDDING_DIM}-dim embedding, got {len(vector)}.")

        must_filters: list[dict[str, Any]] = [
            {"key": "min_role", "match": {"any": allowed_min_roles}}
        ]
        if clean_cat is not None:
            must_filters.append({"key": "category", "match": {"value": clean_cat}})

        qdrant_req = {
            "vector": vector,
            "limit": int(top_k),
            "with_payload": True,
            "filter": {"must": must_filters},
        }
        raw = self._qdrant_post(
            f"/collections/{self._collection}/points/search",
            qdrant_req,
        )
        points = raw.get("result") or []

        docs: list[dict[str, Any]] = []
        for pt in points:
            payload = pt.get("payload") or {}
            doc_id = payload.get("doc_id") or payload.get("id") or str(pt.get("id", ""))
            docs.append(
                {
                    "doc_id": doc_id,
                    "title": payload.get("title", ""),
                    "category": payload.get("category", ""),
                    "min_role": payload.get("min_role", ""),
                    "score": round(float(pt.get("score", 0.0)), 4),
                    "content": payload.get("content", ""),
                }
            )
        return {"role": claims.role, "count": len(docs), "documents": docs}

    def get_document(self, claims: TokenClaims, doc_id: str) -> dict[str, Any]:
        require_tool_role(claims.role, "get_document")
        if not isinstance(doc_id, str) or not DOC_ID_RE.match(doc_id.strip()):
            raise ValidationError("doc_id không hợp lệ (ví dụ DOC-CREDIT-01).")
        clean_id = doc_id.strip()
        allowed_min_roles = get_allowed_doc_min_roles(claims.role)

        qdrant_req = {
            "limit": 1,
            "with_payload": True,
            "filter": {
                "must": [
                    {"key": "min_role", "match": {"any": allowed_min_roles}},
                    {
                        "should": [
                            {"key": "doc_id", "match": {"value": clean_id}},
                            {"key": "id", "match": {"value": clean_id}},
                        ]
                    },
                ]
            },
        }
        raw = self._qdrant_post(
            f"/collections/{self._collection}/points/scroll",
            qdrant_req,
        )
        result = raw.get("result")
        points = result.get("points", []) if isinstance(result, dict) else (result or [])
        if not points:
            raise LookupError(
                f"Không tìm thấy tài liệu '{clean_id}' hoặc vai trò '{claims.role}' không có quyền xem."
            )

        payload = points[0].get("payload") or {}
        doc = {
            "doc_id": payload.get("doc_id") or payload.get("id") or clean_id,
            "title": payload.get("title", ""),
            "category": payload.get("category", ""),
            "min_role": payload.get("min_role", ""),
            "content": payload.get("content", ""),
        }
        return {"document": doc, **doc}
