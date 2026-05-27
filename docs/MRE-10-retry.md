# MRE-10 — Transport-Layer Retry

**Jira:** TE-204  
**Branch:** `feature/TE-204-transport-layer-retry`  
**Status:** Implementation complete. Pending integration with MRE-8 (Ravindra) and MRE-9 (Ravindra).

---

## What This Does

Wraps every `invoke()` call to the Google Pathways TPU with bounded retry logic.
Without this, a single network blip surfaces as an error to the organism.
With this, transient failures are invisible — the organism never knows a retry happened.

---

## Files

```
mre_binding/
├── retry.py      — main implementation (invoke_with_retry)
└── deadline.py   — deadline utilities (is_past, DeadlineExpired)

tests/
└── test_retry.py — 14 unit tests, all passing
```

---

## Retry Policy

| gRPC Error | Action |
|---|---|
| `UNAVAILABLE` | Wait backoff → retry |
| `INTERNAL` (RST) | Wait backoff → retry |
| `RESOURCE_EXHAUSTED` | Retry only if server sends `retry-after-ms` header |
| `UNAUTHENTICATED` | Refresh credentials (MRE-2) → retry once |
| `DEADLINE_EXCEEDED` | Raise immediately, no retry |
| `CANCELLED` | Raise immediately, no retry |
| `INVALID_ARGUMENT` | Raise immediately, no retry |
| `NOT_FOUND` | Raise immediately, no retry |
| `PERMISSION_DENIED` | Raise immediately, no retry |

**Backoff schedule** (±25% jitter each):

| Attempt | Wait |
|---|---|
| 1st (original) | 0ms |
| 2nd (retry 1) | ~50ms |
| 3rd (retry 2) | ~150ms |
| 4th (retry 3) | ~400ms |

Max 4 total attempts. Deadline checked before each retry — never retries past original canon deadline. Same `invocation_id` reused on all retries (server deduplicates — ABI Rule 7).

---

## API

```python
from mre_binding.retry import invoke_with_retry

response = await invoke_with_retry(
    invoke_fn,           # stream.submit() from MRE-9 (Ravindra)
    req,                 # InvokeRequest proto
    deadline_unix_nanos, # original canon deadline as Unix nanoseconds
    creds_refresh_fn,    # credentials.refresh() from MRE-2 (Ashish)
    on_retry,            # optional callback(code_name, attempt, backoff_ms)
)
```

---

## Dependencies

| Story | Owner | Status | What it provides |
|---|---|---|---|
| MRE-8 | Ravindra | In Progress | `is_past(deadline_nanos)`, `DeadlineExpired` |
| MRE-9 | Ravindra | To Do | `invoke_fn` = `stream.submit()` |
| MRE-2 | Ashish | In Progress | `creds_refresh_fn` = `credentials.refresh()` |

Currently stubbed in `deadline.py` — swap with Ravindra's real implementation when ready.

---

## Tests

```bash
cd "Tensor engineering"
python3 -m pytest tests/test_retry.py -v
```

**14 tests covering:**
- Success on first attempt
- Retry on UNAVAILABLE, RESOURCE_EXHAUSTED, INTERNAL
- Exhausts max 4 attempts
- No retry on DEADLINE_EXCEEDED, CANCELLED, INVALID_ARGUMENT, NOT_FOUND, PERMISSION_DENIED
- Auth refresh + retry once on UNAUTHENTICATED
- Auth error doesn't retry twice
- DeadlineExpired raised mid-retry
- Jitter stays within ±25% bounds

---

## Integration Note

`retry.py` catches `grpc.aio.AioRpcError` — requires `grpc.aio.Channel` (async).
Matches MRE-4's channel setup. Do NOT use sync `grpc.Channel`.
