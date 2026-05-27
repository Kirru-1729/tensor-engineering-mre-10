"""FastAPI test server for MRE-10 — retry behavior demo."""
import asyncio
import time
from enum import Enum

import grpc
from fastapi import FastAPI
from pydantic import BaseModel

from mre_binding.deadline import DeadlineExpired
from mre_binding.retry import invoke_with_retry

app = FastAPI(title="MRE-10 Retry Tester")


# ── request / response models ─────────────────────────────────────────────────

class FailMode(str, Enum):
    none               = "none"               # always succeed
    unavailable        = "unavailable"        # UNAVAILABLE N times then succeed
    resource_exhausted = "resource_exhausted" # RESOURCE_EXHAUSTED N times then succeed
    internal           = "internal"           # INTERNAL N times then succeed
    unauthenticated    = "unauthenticated"    # UNAUTHENTICATED — triggers token refresh
    deadline_exceeded  = "deadline_exceeded"  # DEADLINE_EXCEEDED — no retry
    always_fail        = "always_fail"        # UNAVAILABLE every attempt — exhausts retries


class InvokeRequest(BaseModel):
    program: str = "mobius.tensor.p1_satya"
    fail_mode: FailMode = FailMode.none
    fail_times: int = 2          # how many times to fail before succeeding
    deadline_seconds: float = 10.0  # seconds from now


class InvokeResponse(BaseModel):
    success: bool
    status: str
    attempts: int
    retries: int
    total_ms: float
    error: str | None = None
    auth_refreshed: bool = False


# ── fake invoke function factory ──────────────────────────────────────────────

def make_fake_invoke(fail_mode: FailMode, fail_times: int):
    """Returns a fake invoke_fn that simulates different failure scenarios."""
    call_count = 0

    _code_map = {
        FailMode.unavailable:        grpc.StatusCode.UNAVAILABLE,
        FailMode.resource_exhausted: grpc.StatusCode.RESOURCE_EXHAUSTED,
        FailMode.internal:           grpc.StatusCode.INTERNAL,
        FailMode.unauthenticated:    grpc.StatusCode.UNAUTHENTICATED,
        FailMode.deadline_exceeded:  grpc.StatusCode.DEADLINE_EXCEEDED,
        FailMode.always_fail:        grpc.StatusCode.UNAVAILABLE,
    }

    class FakeRpcError(grpc.RpcError):
        def __init__(self, code):
            self._code = code
        def code(self):
            return self._code

    async def invoke_fn(req):
        nonlocal call_count
        call_count += 1
        await asyncio.sleep(0.01)  # simulate network latency

        if fail_mode == FailMode.none:
            return {"status": 0, "served_by": "tpu-worker-01"}

        if fail_mode == FailMode.always_fail:
            raise FakeRpcError(grpc.StatusCode.UNAVAILABLE)

        if call_count <= fail_times:
            raise FakeRpcError(_code_map[fail_mode])

        return {"status": 0, "served_by": "tpu-worker-01"}

    return invoke_fn, lambda: call_count


# ── endpoint ──────────────────────────────────────────────────────────────────

@app.post("/invoke", response_model=InvokeResponse)
async def invoke(req: InvokeRequest):
    deadline_nanos = time.time_ns() + int(req.deadline_seconds * 1e9)
    auth_refreshed = False

    def creds_refresh():
        nonlocal auth_refreshed
        auth_refreshed = True

    invoke_fn, get_call_count = make_fake_invoke(req.fail_mode, req.fail_times)

    start = time.monotonic()
    try:
        await invoke_with_retry(invoke_fn, req.program, deadline_nanos, creds_refresh)
        elapsed_ms = (time.monotonic() - start) * 1000
        attempts = get_call_count()
        return InvokeResponse(
            success=True,
            status="OK",
            attempts=attempts,
            retries=attempts - 1,
            total_ms=round(elapsed_ms, 2),
            auth_refreshed=auth_refreshed,
        )

    except DeadlineExpired as e:
        elapsed_ms = (time.monotonic() - start) * 1000
        attempts = get_call_count()
        return InvokeResponse(
            success=False,
            status="DEADLINE_EXPIRED",
            attempts=attempts,
            retries=attempts - 1,
            total_ms=round(elapsed_ms, 2),
            error=str(e),
            auth_refreshed=auth_refreshed,
        )

    except grpc.RpcError as e:
        elapsed_ms = (time.monotonic() - start) * 1000
        attempts = get_call_count()
        return InvokeResponse(
            success=False,
            status=e.code().name,
            attempts=attempts,
            retries=attempts - 1,
            total_ms=round(elapsed_ms, 2),
            error=f"gRPC error: {e.code().name}",
            auth_refreshed=auth_refreshed,
        )


@app.get("/health")
async def health():
    return {"status": "ok"}
