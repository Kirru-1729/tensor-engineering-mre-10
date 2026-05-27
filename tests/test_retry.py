"""Tests for MRE-10 — Transport-layer retry."""
import time
from unittest.mock import patch

import grpc
import pytest

from mre_binding.deadline import DeadlineExpired
from mre_binding.retry import invoke_with_retry

# ── helpers ──────────────────────────────────────────────────────────────────

def make_deadline(offset_seconds: float = 10.0) -> int:
    """Return a deadline unix nanoseconds offset_seconds from now."""
    return time.time_ns() + int(offset_seconds * 1e9)


class FakeRpcError(grpc.RpcError):
    def __init__(self, code: grpc.StatusCode):
        self._code = code

    def code(self) -> grpc.StatusCode:
        return self._code


def make_rpc_error(code: grpc.StatusCode) -> grpc.RpcError:
    return FakeRpcError(code)


class FakeResponse:
    status = 0


# ── success ───────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_success_on_first_attempt():
    async def invoke_fn(req):
        return FakeResponse()

    result = await invoke_with_retry(invoke_fn, "req", make_deadline(), lambda: None)
    assert result.status == 0


# ── retryable errors ──────────────────────────────────────────────────────────

@pytest.mark.asyncio
@pytest.mark.parametrize("code", [
    grpc.StatusCode.UNAVAILABLE,
    grpc.StatusCode.RESOURCE_EXHAUSTED,
    grpc.StatusCode.INTERNAL,
])
async def test_retries_on_transient_error(code):
    calls = []

    async def invoke_fn(req):
        calls.append(1)
        if len(calls) < 3:
            raise make_rpc_error(code)
        return FakeResponse()

    with patch("mre_binding.retry.asyncio.sleep"):
        result = await invoke_with_retry(invoke_fn, "req", make_deadline(), lambda: None)

    assert result.status == 0
    assert len(calls) == 3


@pytest.mark.asyncio
async def test_raises_after_max_attempts():
    async def invoke_fn(req):
        raise make_rpc_error(grpc.StatusCode.UNAVAILABLE)

    with patch("mre_binding.retry.asyncio.sleep"):
        with pytest.raises(grpc.RpcError) as exc_info:
            await invoke_with_retry(invoke_fn, "req", make_deadline(), lambda: None)

    assert exc_info.value.code() == grpc.StatusCode.UNAVAILABLE


# ── non-retryable errors ──────────────────────────────────────────────────────

@pytest.mark.asyncio
@pytest.mark.parametrize("code", [
    grpc.StatusCode.DEADLINE_EXCEEDED,
    grpc.StatusCode.CANCELLED,
    grpc.StatusCode.INVALID_ARGUMENT,
    grpc.StatusCode.NOT_FOUND,
    grpc.StatusCode.PERMISSION_DENIED,
])
async def test_no_retry_on_non_retryable(code):
    calls = []

    async def invoke_fn(req):
        calls.append(1)
        raise make_rpc_error(code)

    with pytest.raises(grpc.RpcError):
        await invoke_with_retry(invoke_fn, "req", make_deadline(), lambda: None)

    assert len(calls) == 1  # only 1 attempt, no retry


# ── auth refresh ──────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_auth_error_refreshes_and_retries_once():
    refresh_calls = []
    invoke_calls = []

    def refresh():
        refresh_calls.append(1)

    async def invoke_fn(req):
        invoke_calls.append(1)
        if len(invoke_calls) == 1:
            raise make_rpc_error(grpc.StatusCode.UNAUTHENTICATED)
        return FakeResponse()

    result = await invoke_with_retry(invoke_fn, "req", make_deadline(), refresh)

    assert result.status == 0
    assert len(refresh_calls) == 1
    assert len(invoke_calls) == 2


@pytest.mark.asyncio
async def test_auth_error_does_not_retry_twice():
    refresh_calls = []

    def refresh():
        refresh_calls.append(1)

    async def invoke_fn(req):
        raise make_rpc_error(grpc.StatusCode.UNAUTHENTICATED)

    with pytest.raises(grpc.RpcError) as exc_info:
        await invoke_with_retry(invoke_fn, "req", make_deadline(), refresh)

    assert exc_info.value.code() == grpc.StatusCode.UNAUTHENTICATED
    assert len(refresh_calls) == 1  # refreshed once, not more


# ── deadline ──────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_deadline_expired_mid_retry():
    calls = []

    async def invoke_fn(req):
        calls.append(1)
        raise make_rpc_error(grpc.StatusCode.UNAVAILABLE)

    # Deadline already in the past by the time 2nd attempt runs
    past_deadline = make_deadline(offset_seconds=-1)

    with patch("mre_binding.retry.asyncio.sleep"):
        with pytest.raises(DeadlineExpired):
            await invoke_with_retry(invoke_fn, "req", past_deadline, lambda: None)


# ── jitter ────────────────────────────────────────────────────────────────────

def test_jitter_within_25_percent():
    from mre_binding.retry import _jitter
    base = 0.150
    for _ in range(1000):
        result = _jitter(base)
        assert 0.75 * base <= result <= 1.25 * base
