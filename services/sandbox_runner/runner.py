"""Core container execution logic for sandbox-runner."""

from __future__ import annotations

import os
import time
from typing import Any, Callable

from services.shared.validators import ValidationError

MAX_CODE_CHARS = 8000
MAX_STDOUT_CHARS = 4000
MAX_STDERR_CHARS = 2000


def _default_docker_client() -> Any:
    import docker  # type: ignore[import-not-found]

    return docker.from_env()


def _select_runtime(docker_info: dict[str, Any]) -> str:
    requested = os.environ.get("SANDBOX_RUNTIME", "").strip().lower()
    force_runc = os.environ.get("SANDBOX_FORCE_RUNC", "").strip().lower() in {"1", "true", "yes"}
    runtimes = docker_info.get("Runtimes") or {}
    if force_runc or requested == "runc":
        return "runc"
    if (requested == "runsc" or not requested) and "runsc" in runtimes:
        return "runsc"
    return "runc"


class SandboxRunner:
    """Runs untrusted Python code inside an ephemeral hardened container."""

    def __init__(
        self,
        docker_factory: Callable[[], Any] | None = None,
        image: str | None = None,
        timeout_seconds: float | None = None,
    ) -> None:
        self._docker_factory = docker_factory or _default_docker_client
        self.image = image or os.environ.get("SANDBOX_IMAGE", "python:3.12-slim")
        self.timeout_seconds = (
            float(timeout_seconds)
            if timeout_seconds is not None
            else float(os.environ.get("SANDBOX_TIMEOUT_SECONDS", "10"))
        )

    def probe(self) -> dict[str, Any]:
        """Inspect Docker daemon kernel and active sandbox runtime."""
        client = self._docker_factory()
        info = client.info()
        return {
            "kernel": info.get("KernelVersion", "unknown"),
            "runtime": _select_runtime(info),
            "image": self.image,
        }

    def run(self, code: str) -> dict[str, Any]:
        """Execute Python code in an isolated, network-disabled, read-only container."""
        if not isinstance(code, str) or not code or len(code) > MAX_CODE_CHARS:
            raise ValidationError(f"code phải có độ dài từ 1 đến {MAX_CODE_CHARS} ký tự.")

        client = self._docker_factory()
        info = client.info()
        selected_runtime = _select_runtime(info)

        create_kwargs: dict[str, Any] = {
            "image": self.image,
            "command": ["python", "-I", "-c", code],
            "network_mode": "none",
            "read_only": True,
            "cap_drop": ["ALL"],
            "security_opt": ["no-new-privileges:true"],
            "pids_limit": int(os.environ.get("SANDBOX_PIDS_LIMIT", "64")),
            "mem_limit": os.environ.get("SANDBOX_MEM_LIMIT", "128m"),
            "memswap_limit": os.environ.get("SANDBOX_MEM_LIMIT", "128m"),
            "nano_cpus": int(os.environ.get("SANDBOX_NANO_CPUS", "500000000")),
            "user": "65534:65534",
            "tmpfs": {"/tmp": "rw,noexec,nosuid,size=32m"},
            "detach": True,
        }
        runtimes = info.get("Runtimes") or {}
        if selected_runtime in runtimes or selected_runtime == "runsc":
            create_kwargs["runtime"] = selected_runtime

        container = client.containers.create(**create_kwargs)
        started_at = time.monotonic()
        timed_out = False
        exit_code = 1

        try:
            container.start()
            try:
                wait_res = container.wait(timeout=self.timeout_seconds)
                exit_code = int(wait_res.get("StatusCode", 1))
            except Exception as exc:
                # Timeout on wait() -> kill container and mark timed_out
                if "timeout" in type(exc).__name__.lower() or "timed out" in str(exc).lower() or isinstance(exc, TimeoutError):
                    timed_out = True
                    exit_code = 137
                    try:
                        container.kill()
                    except Exception:
                        pass
                else:
                    raise

            elapsed = round(time.monotonic() - started_at, 4)
            stdout_raw = container.logs(stdout=True, stderr=False)
            stderr_raw = container.logs(stdout=False, stderr=True)
            stdout = (
                stdout_raw.decode("utf-8", errors="replace")
                if isinstance(stdout_raw, (bytes, bytearray))
                else str(stdout_raw)
            )[:MAX_STDOUT_CHARS]
            stderr = (
                stderr_raw.decode("utf-8", errors="replace")
                if isinstance(stderr_raw, (bytes, bytearray))
                else str(stderr_raw)
            )[:MAX_STDERR_CHARS]

            container.reload()
            attrs = getattr(container, "attrs", {}) or {}
            oom_killed = bool((attrs.get("State") or {}).get("OOMKilled", False))
            actual_runtime = (attrs.get("HostConfig") or {}).get("Runtime") or selected_runtime

            return {
                "exit_code": exit_code,
                "timed_out": timed_out,
                "stdout": stdout,
                "stderr": stderr,
                "oom_killed": oom_killed,
                "runtime": actual_runtime,
                "seconds": elapsed,
            }
        finally:
            try:
                container.remove(force=True)
            except Exception:
                pass
