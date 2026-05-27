# mre_binding/retry.py
#
# ─────────────────────────────────────────────────────────────
# MRE-10: Transport-layer retry
#
# WHAT IT DOES:
#   Wraps every invoke() call with bounded retry logic.
#   Retries only on transient errors (network blips, overload).
#   Surfaces permanent errors immediately (schema, auth fail).
#   Uses jittered exponential backoff between attempts.
#   Never retries past the original deadline.
#   Always reuses the same invocation_id on retry — server
#   deduplicates on it, so resubmit is safe (ABI Rule 7).
#
# WHY IT EXISTS:
#   Networks are unreliable. Load balancers restart.
#   TPU pods get preempted. Without retry, a single network
#   blip surfaces as an error to the canon.
#   With retry, transient failures are invisible.
#
# RETRY POLICY:
#   4 total attempts (1 original + 3 retries).
#   Backoff: 50ms → 150ms → 400ms (±25% jitter each).
#   UNAVAILABLE        → yes (transient LB / transport)
#   RESOURCE_EXHAUSTED → yes if retry-after hint present
#   UNAUTHENTICATED    → once (refresh creds via MRE-2, then retry)
#   INTERNAL (RST)     → yes
#   all others         → no (permanent error, surface immediately)
#
# INPUT:  invoke_fn, InvokeRequest, deadline_unix_nanos, creds_refresh_fn
# OUTPUT: InvokeResponse on success
# RAISES: last gRPC error after all retries exhausted,
#         or DeadlineExpired if deadline passes mid-retry
# ─────────────────────────────────────────────────────────────
from __future__ import annotations
import asyncio
import logging
import random
from typing import Callable, Awaitable

import grpc

from .deadline import DeadlineExpired, is_past

logger = logging.getLogger("mre.retry")

BACKOFF_MS = [50, 150, 400]
BACKOFF_JITTER_FRAC = 0.25

_RETRYABLE_CODES = {
    grpc.StatusCode.UNAVAILABLE,
    grpc.StatusCode.INTERNAL,
}
_ONCE_CODES = {grpc.StatusCode.UNAUTHENTICATED}


def next_backoff_ms(attempt: int) -> int:
    base   = BACKOFF_MS[min(attempt, len(BACKOFF_MS) - 1)]
    jitter = random.uniform(-BACKOFF_JITTER_FRAC, BACKOFF_JITTER_FRAC) * base
    return int(base + jitter)


def is_retryable(code: grpc.StatusCode, metadata=None) -> bool:
    if code in _RETRYABLE_CODES:
        return True
    if code == grpc.StatusCode.RESOURCE_EXHAUSTED:
        # Spec: only retry if server sent a retry-after-ms hint
        if metadata:
            for k, v in metadata:
                if k == "retry-after-ms":
                    return True
        return False
    return False


async def invoke_with_retry(
    invoke_fn: Callable[..., Awaitable],
    req,
    deadline_nanos: int,
    creds_refresh_fn: Callable | None = None,
    on_retry: Callable[[str, int, int], None] | None = None,
) -> object:
    """Call invoke_fn(req, deadline_nanos) with bounded retry.

    on_retry(code_name, attempt, backoff_ms) fires on each retry so the
    caller can log and record metrics without retry.py importing MetricsRegistry.
    """
    last_err = None
    unauthenticated_retried = False

    for attempt in range(len(BACKOFF_MS) + 1):
        try:
            return await invoke_fn(req, deadline_nanos)
        except grpc.aio.AioRpcError as e:
            last_err = e
            code = e.code()

            if code == grpc.StatusCode.UNAUTHENTICATED and not unauthenticated_retried:
                unauthenticated_retried = True
                if creds_refresh_fn:
                    try:
                        await asyncio.to_thread(creds_refresh_fn)
                        logger.info("Credentials refreshed on UNAUTHENTICATED")
                    except Exception as ref_exc:
                        logger.warning("Credential refresh failed: %s", ref_exc)
                if on_retry:
                    on_retry(code.name, attempt + 1, 0)
                continue  # retry immediately after refresh

            if not is_retryable(code, e.trailing_metadata()):
                raise

            if is_past(deadline_nanos):
                raise DeadlineExpired(req.invocation_id)

            wait_ms = next_backoff_ms(attempt)
            if on_retry:
                on_retry(code.name, attempt + 1, wait_ms)
            logger.info("Retry %d/%d after %d ms (code=%s)", attempt + 1,
                        len(BACKOFF_MS), wait_ms, code.name)
            await asyncio.sleep(wait_ms / 1000.0)

    raise last_err
