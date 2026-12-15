"""Langfuse tracing (v3 + v2 compatible) and W3C traceparent helpers."""

from __future__ import annotations

import logging
import os
import uuid
from contextlib import contextmanager
from typing import Any, Iterator

from services.shared.auth import scrub_secrets

logger = logging.getLogger(__name__)


def generate_traceparent(trace_id: str | None = None) -> str:
    """Generate a valid W3C traceparent header (`00-<32hex>-<16hex>-01`)."""
    tid = trace_id if trace_id and len(trace_id) == 32 else uuid.uuid4().hex
    span_id = uuid.uuid4().hex[:16]
    return f"00-{tid}-{span_id}-01"


def extract_trace_id(traceparent: str | None) -> str | None:
    """Extract 32-hex trace_id from a W3C traceparent string if valid."""
    if not traceparent:
        return None
    parts = traceparent.strip().split("-")
    if len(parts) != 4 or len(parts[1]) != 32:
        return None
    return parts[1]


def _build_langfuse_client() -> Any | None:
    """Initialize Langfuse client when credentials are configured, else return None."""
    pk = os.environ.get("LANGFUSE_PUBLIC_KEY", "").strip()
    sk = os.environ.get("LANGFUSE_SECRET_KEY", "").strip()
    host = (
        os.environ.get("LANGFUSE_HOST")
        or os.environ.get("LANGFUSE_BASE_URL")
        or ""
    ).strip()
    if not (pk and sk and host):
        return None
    try:
        from langfuse import Langfuse  # type: ignore[import-not-found]

        return Langfuse(public_key=pk, secret_key=sk, host=host)
    except Exception as exc:  # pragma: no cover - optional runtime dependency
        logger.warning("Langfuse initialization failed; tracing disabled: %s", exc)
        return None


class TraceSession:
    """Manages an `agent-chat` trace with child spans and W3C traceparent.

    Supports both Langfuse SDK v3 (`start_as_current_observation`) and v2 (`trace`/`span`).
    """

    def __init__(
        self,
        session_id: str,
        user_id: str,
        trace_name: str = "agent-chat",
        trace_id: str | None = None,
        client: Any | None = None,
    ) -> None:
        self.session_id = session_id
        self.user_id = user_id
        self.trace_name = trace_name
        self.trace_id = trace_id or uuid.uuid4().hex
        self.traceparent = generate_traceparent(self.trace_id)
        self._client = client if client is not None else _build_langfuse_client()
        self._v3_ctx: Any = None
        self._v3_root: Any = None
        self._v2_trace: Any = None

    def __enter__(self) -> "TraceSession":
        if self._client is None:
            return self
        try:
            if hasattr(self._client, "start_as_current_observation"):
                self._v3_ctx = self._client.start_as_current_observation(
                    name=self.trace_name,
                    as_type="span",
                )
                self._v3_root = self._v3_ctx.__enter__()
                if hasattr(self._v3_root, "update_trace"):
                    self._v3_root.update_trace(
                        name=self.trace_name,
                        session_id=self.session_id,
                        user_id=self.user_id,
                    )
            elif hasattr(self._client, "trace"):
                self._v2_trace = self._client.trace(
                    id=self.trace_id,
                    name=self.trace_name,
                    session_id=self.session_id,
                    user_id=self.user_id,
                )
        except Exception as exc:  # pragma: no cover
            logger.warning("Failed to enter Langfuse trace: %s", exc)
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if self._v3_ctx is not None:
            try:
                self._v3_ctx.__exit__(exc_type, exc, tb)
            except Exception as exc_exit:  # pragma: no cover
                logger.debug("Langfuse root exit error: %s", exc_exit)
            finally:
                self._v3_ctx = None
                self._v3_root = None

    @contextmanager
    def span(
        self,
        name: str,
        input_data: Any = None,
        metadata: dict[str, Any] | None = None,
        as_type: str = "span",
    ) -> Iterator[dict[str, Any]]:
        """Context manager recording a child span with automatic secret scrubbing."""
        state: dict[str, Any] = {"output": None, "level": "DEFAULT"}
        safe_in = scrub_secrets(input_data)
        safe_meta = scrub_secrets(metadata or {})

        if self._client is not None and hasattr(self._client, "start_as_current_observation"):
            obs_ctx = None
            obs = None
            try:
                obs_ctx = self._client.start_as_current_observation(
                    name=name,
                    as_type=as_type,
                    input=safe_in,
                    metadata=safe_meta,
                )
                obs = obs_ctx.__enter__()
            except Exception as exc:  # pragma: no cover
                logger.debug("Langfuse v3 span start error: %s", exc)
                obs_ctx = None
                obs = None
            try:
                yield state
            except Exception as exc:
                state["level"] = "ERROR"
                state["output"] = {"error": scrub_secrets(str(exc))}
                raise
            finally:
                if obs is not None:
                    try:
                        obs.update(
                            output=scrub_secrets(state.get("output")),
                            level=state.get("level", "DEFAULT"),
                        )
                    except Exception as exc:  # pragma: no cover
                        logger.debug("Langfuse v3 span update error: %s", exc)
                if obs_ctx is not None:
                    try:
                        obs_ctx.__exit__(None, None, None)
                    except Exception as exc:  # pragma: no cover
                        logger.debug("Langfuse v3 span exit error: %s", exc)
            return

        span_obj = None
        if self._v2_trace is not None:
            try:
                span_obj = self._v2_trace.span(
                    name=name,
                    input=safe_in,
                    metadata=safe_meta,
                )
            except Exception as exc:  # pragma: no cover
                logger.debug("Langfuse v2 span start error: %s", exc)
        try:
            yield state
        except Exception as exc:
            state["level"] = "ERROR"
            state["output"] = {"error": scrub_secrets(str(exc))}
            raise
        finally:
            if span_obj is not None:
                try:
                    span_obj.end(
                        output=scrub_secrets(state.get("output")),
                        level=state.get("level", "DEFAULT"),
                    )
                except Exception as exc:  # pragma: no cover
                    logger.debug("Langfuse v2 span end error: %s", exc)

    def finish(self, output_data: Any = None) -> None:
        """Finalize and flush the Langfuse trace."""
        safe_out = scrub_secrets(output_data)
        if self._v3_root is not None:
            try:
                if hasattr(self._v3_root, "update_trace"):
                    self._v3_root.update_trace(output=safe_out)
                elif hasattr(self._v3_root, "update"):
                    self._v3_root.update(output=safe_out)
            except Exception as exc:  # pragma: no cover
                logger.debug("Langfuse v3 trace update error: %s", exc)
        if self._v2_trace is not None:
            try:
                self._v2_trace.update(output=safe_out)
            except Exception as exc:  # pragma: no cover
                logger.debug("Langfuse v2 trace update error: %s", exc)
        if self._client is not None:
            try:
                self._client.flush()
            except Exception as exc:  # pragma: no cover
                logger.debug("Langfuse flush error: %s", exc)
