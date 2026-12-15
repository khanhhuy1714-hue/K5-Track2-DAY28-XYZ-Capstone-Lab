"""JWT issuance/verification, RBAC tool matrix, and secret redaction."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import re
import time
from dataclasses import dataclass
from typing import Any

try:
    import jwt as _pyjwt  # type: ignore[import-not-found]
except ImportError:  # pragma: no cover - stdlib fallback for minimal test envs
    _pyjwt = None

JWT_ISSUER = "vin-day28"
JWT_ALGORITHM = "HS256"

VALID_ROLES: frozenset[str] = frozenset({"viewer", "analyst", "admin", "research"})

TOOL_ROLES: dict[str, frozenset[str]] = {
    "describe_dataset": frozenset({"viewer", "analyst", "admin", "research"}),
    "read_crm": frozenset({"viewer", "analyst", "admin"}),
    "read_erp": frozenset({"analyst", "admin"}),
    "query_gold": frozenset({"viewer", "analyst", "admin"}),
    "get_lineage": frozenset({"viewer", "analyst", "admin"}),
    "search_documents": frozenset({"viewer", "analyst", "admin", "research"}),
    "get_document": frozenset({"viewer", "analyst", "admin", "research"}),
    "create_credit_request": frozenset({"analyst", "admin"}),
    "run_python": frozenset({"viewer", "analyst", "admin"}),
    "ask_research_agent": frozenset({"analyst", "admin"}),
}

KNOWN_TOOLS: frozenset[str] = frozenset(TOOL_ROLES.keys())

_SECRET_KEY_RE = re.compile(
    r"(password|passwd|secret|token|api[_-]?key|master[_-]?key|authorization|jwt)",
    re.IGNORECASE,
)
_SECRET_VALUE_PATTERNS = (
    re.compile(r"Bearer\s+[A-Za-z0-9\-._~+/]+=*", re.IGNORECASE),
    re.compile(r"sk-[A-Za-z0-9\-_]{8,}"),
    re.compile(r"eyJ[A-Za-z0-9_-]{8,}\.eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]+"),
)


class AuthError(Exception):
    """Raised when credentials or JWT authentication fail (HTTP 401)."""


class ForbiddenError(Exception):
    """Raised when an authenticated principal lacks permission (HTTP 403)."""


@dataclass(frozen=True, slots=True)
class TokenClaims:
    """Verified JWT claims for vin-day28."""

    sub: str
    role: str
    iat: int
    exp: int
    iss: str = JWT_ISSUER


def read_secret_or_file(file_env: str, *fallback_envs: str) -> str:
    """Read secret from a mounted key file (e.g. /run/agent/key) or fallback env vars."""
    file_path = os.environ.get(file_env, "").strip()
    if file_path and os.path.isfile(file_path):
        try:
            with open(file_path, "r", encoding="utf-8") as handle:
                val = handle.read().strip()
                if val:
                    return val
        except OSError:
            pass
    for env_name in fallback_envs:
        val = os.environ.get(env_name, "").strip()
        if val:
            return val
    return ""


def get_jwt_secret(secret: str | None = None) -> str:
    """Return the configured HS256 signing secret or raise AuthError."""
    resolved = secret if secret is not None else os.environ.get("JWT_SECRET", "")
    if not resolved or len(resolved) < 16:
        raise AuthError("JWT_SECRET is missing or too short (minimum 16 characters).")
    return resolved


def get_allowed_doc_min_roles(role: str) -> list[str]:
    """Return Qdrant min_role values permitted for the given caller role."""
    if role == "viewer":
        return ["viewer"]
    if role == "analyst":
        return ["viewer", "analyst"]
    if role == "admin":
        return ["viewer", "analyst", "admin"]
    if role == "research":
        raw = os.environ.get("RESEARCH_ALLOWED_MIN_ROLES", "viewer,analyst")
        allowed = [r.strip() for r in raw.split(",") if r.strip() in {"viewer", "analyst"}]
        return allowed or ["viewer", "analyst"]
    raise ForbiddenError(f"Unsupported role: {role}")


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64url_decode(segment: str) -> bytes:
    padding = "=" * (-len(segment) % 4)
    return base64.urlsafe_b64decode(segment + padding)


def issue_token(
    sub: str,
    role: str,
    ttl_seconds: int = 3600,
    secret: str | None = None,
    now: int | None = None,
) -> str:
    """Issue a signed HS256 JWT with iss, sub, role, iat, and exp."""
    if not sub or not isinstance(sub, str):
        raise ValueError("sub must be a non-empty string")
    if role not in VALID_ROLES:
        raise ValueError(f"Invalid role: {role}")
    if ttl_seconds <= 0:
        raise ValueError("ttl_seconds must be positive")

    signing_secret = get_jwt_secret(secret)
    issued_at = int(time.time()) if now is None else int(now)
    payload = {
        "iss": JWT_ISSUER,
        "sub": sub,
        "role": role,
        "iat": issued_at,
        "exp": issued_at + int(ttl_seconds),
    }

    if _pyjwt is not None:
        token = _pyjwt.encode(payload, signing_secret, algorithm=JWT_ALGORITHM)
        return token.decode("utf-8") if isinstance(token, bytes) else token

    header_b64 = _b64url_encode(
        json.dumps({"alg": JWT_ALGORITHM, "typ": "JWT"}, separators=(",", ":")).encode("utf-8")
    )
    payload_b64 = _b64url_encode(
        json.dumps(payload, separators=(",", ":")).encode("utf-8")
    )
    signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
    sig = hmac.new(signing_secret.encode("utf-8"), signing_input, hashlib.sha256).digest()
    return f"{header_b64}.{payload_b64}.{_b64url_encode(sig)}"


def verify_token(
    token: str,
    secret: str | None = None,
    now: int | None = None,
) -> TokenClaims:
    """Verify an HS256 JWT strictly rejecting alg=none, wrong issuer, or missing claims."""
    if not token or not isinstance(token, str):
        raise AuthError("Missing bearer token.")

    signing_secret = get_jwt_secret(secret)
    current_ts = int(time.time()) if now is None else int(now)

    parts = token.strip().split(".")
    if len(parts) != 3:
        raise AuthError("Malformed JWT.")

    try:
        header = json.loads(_b64url_decode(parts[0]))
    except Exception as exc:
        raise AuthError("Invalid JWT header.") from exc

    if not isinstance(header, dict) or header.get("alg") != JWT_ALGORITHM:
        raise AuthError("Unsupported JWT algorithm; HS256 is required.")

    if _pyjwt is not None and now is None:
        try:
            payload = _pyjwt.decode(
                token.strip(),
                signing_secret,
                algorithms=[JWT_ALGORITHM],
                issuer=JWT_ISSUER,
                options={"require": ["exp", "sub", "role", "iat", "iss"]},
            )
        except _pyjwt.PyJWTError as exc:
            raise AuthError(f"Invalid JWT: {exc}") from exc
    else:
        signing_input = f"{parts[0]}.{parts[1]}".encode("ascii")
        expected_sig = hmac.new(
            signing_secret.encode("utf-8"), signing_input, hashlib.sha256
        ).digest()
        try:
            provided_sig = _b64url_decode(parts[2])
        except Exception as exc:
            raise AuthError("Invalid JWT signature encoding.") from exc
        if not hmac.compare_digest(expected_sig, provided_sig):
            raise AuthError("Invalid JWT signature.")
        try:
            payload = json.loads(_b64url_decode(parts[1]))
        except Exception as exc:
            raise AuthError("Invalid JWT payload.") from exc
        if not isinstance(payload, dict):
            raise AuthError("Invalid JWT payload.")
        for required in ("exp", "sub", "role", "iat", "iss"):
            if required not in payload:
                raise AuthError(f"Missing required JWT claim: {required}")
        if payload.get("iss") != JWT_ISSUER:
            raise AuthError("Invalid JWT issuer.")

    sub = payload.get("sub")
    role = payload.get("role")
    iat = payload.get("iat")
    exp = payload.get("exp")

    if not isinstance(sub, str) or not sub.strip():
        raise AuthError("Invalid sub claim.")
    if not isinstance(iat, (int, float)) or not isinstance(exp, (int, float)):
        raise AuthError("Invalid timestamp claims.")
    if int(exp) <= current_ts:
        raise AuthError("JWT has expired.")
    if not isinstance(role, str) or role not in VALID_ROLES:
        raise ForbiddenError(f"Unknown role in JWT: {role!r}")

    return TokenClaims(
        sub=sub.strip(),
        role=role,
        iat=int(iat),
        exp=int(exp),
        iss=JWT_ISSUER,
    )


def extract_bearer_token(authorization: str | None) -> str:
    """Extract bearer token from Authorization header."""
    if not authorization or not isinstance(authorization, str):
        raise AuthError("Missing Authorization header.")
    scheme, _, token = authorization.strip().partition(" ")
    if scheme.lower() != "bearer" or not token.strip():
        raise AuthError("Authorization header must use Bearer scheme.")
    return token.strip()


def verify_service_token(authorization: str | None, expected_token: str) -> None:
    """Verify a static service bearer token using constant-time comparison."""
    if not expected_token:
        raise AuthError("Service token is not configured.")
    provided = extract_bearer_token(authorization)
    if not hmac.compare_digest(provided.encode("utf-8"), expected_token.encode("utf-8")):
        raise AuthError("Invalid service bearer token.")


def require_tool_role(role: str, tool_name: str) -> None:
    """Ensure the caller role is authorized to invoke the tool."""
    short_name = normalize_tool_name(tool_name)
    allowed = TOOL_ROLES.get(short_name)
    if allowed is None:
        raise ForbiddenError(f"Unknown tool: {tool_name}")
    if role not in allowed:
        raise ForbiddenError(f"Role '{role}' is not allowed to call '{short_name}'.")


def normalize_tool_name(name: str) -> str:
    """Strip LiteLLM/MCP server prefixes and return the canonical short tool name."""
    if not name:
        return ""
    candidate = name.strip()
    if candidate in KNOWN_TOOLS:
        return candidate
    for sep in ("__", "-", ".", "/"):
        if sep in candidate:
            tail = candidate.rsplit(sep, 1)[-1]
            if tail in KNOWN_TOOLS:
                return tail
    return candidate


def scrub_secrets(value: Any) -> Any:
    """Recursively redact sensitive keys and token/secret patterns for logs and traces."""
    if isinstance(value, dict):
        cleaned: dict[Any, Any] = {}
        for k, v in value.items():
            if isinstance(k, str) and _SECRET_KEY_RE.search(k):
                cleaned[k] = "***REDACTED***"
            else:
                cleaned[k] = scrub_secrets(v)
        return cleaned
    if isinstance(value, list):
        return [scrub_secrets(item) for item in value]
    if isinstance(value, tuple):
        return tuple(scrub_secrets(item) for item in value)
    if isinstance(value, str):
        redacted = value
        for pattern in _SECRET_VALUE_PATTERNS:
            redacted = pattern.sub("***REDACTED***", redacted)
        return redacted
    return value
