# MreBinding — Complete Design Document
## Pathways Binding for Mobius Tensor Execution

**Version:** 1.0  
**Status:** Implemented — all 11 stories complete  
**Code location:** `mre_binding/`  
**Entry point:** `MreBinding.invoke(CanonInvocation) → CanonResponse`

---

## 1. Purpose

MreBinding is the courier service between MobiusEngine (the organism) and Google Pathways TPU farm.

The organism holds 15+ tensor states (Satya, Noise, Perception, Knowledge, World, Survival, Temperament, Graph, Resilience, Rune, Ignition, SAI, Monet, Operational, Economic). When it needs to run a calculation on one of these tensors, it calls `MreBinding.invoke()`. MreBinding handles everything required to deliver that request to a TPU and return the result. It knows nothing about tensor mathematics.

```
MobiusEngine (organism)
        │
        │  invoke(program="mobius.tensor.p1_satya",
        │          inputs={"state": np.array([0.92, 0.87, 0.95, 0.88])},
        │          deadline_unix_nanos=...,
        │          invocation_id=b'\x00...',
        │          priority=3)
        ▼
   MreBinding
   (11 stories working together)
        │
        │  result: CanonResponse(
        │    outputs={"state": np.array([0.94, 0.89, 0.96, 0.91])},
        │    status=0, transport_micros=342, compute_micros=180
        │  )
        ▼
MobiusEngine receives new tensor state
```

---

## 2. The 11 Stories — Overview

Each story solves exactly one problem. Together they form a complete transport layer.

```
STARTUP (runs once at process start)
─────────────────────────────────────────────────────────────────────
MRE-1  config.py         Read Pathways server address from YAML
MRE-2  credentials.py    Load Google Cloud auth token
MRE-3  channel.py        Build mTLS certificate credentials
MRE-4  channel.py        Open persistent gRPC channel to Pathways
MRE-5  __init__.py       Create Pathways proto stub (language adapter)
MRE-7  handle_cache.py   Initialise content-addressed tensor cache
MRE-9  stream.py         Open bidirectional stream, start send/recv loops
MRE-11 observability.py  Start Prometheus server, initialise OTEL tracer


PER CALL (runs for every invoke())
─────────────────────────────────────────────────────────────────────
MRE-8  deadline.py       Check deadline not expired, compute timeout
MRE-6  marshal.py        Pack numpy inputs → proto bytes
MRE-7  handle_cache.py   Upload tensors once, reuse 32-byte handles
MRE-9  stream.py         Submit request, wait for matching response
MRE-10 retry.py          Retry on transient failures with backoff
MRE-6  marshal.py        Unpack proto bytes → numpy outputs
MRE-11 observability.py  Record metrics, emit trace span, write JSON log
```

---

## 3. Architecture Diagram

```
                        ┌──────────────────────────────────────────────┐
                        │              MreBinding                       │
                        │                                               │
  CanonInvocation ──────┤                                               │
  • program name        │  ┌─────────┐    ┌──────────┐    ┌─────────┐ │
  • input tensors       │  │  MRE-8  │    │  MRE-6   │    │  MRE-7  │ │
  • deadline nanos      │  │Deadline │───▶│ Marshal  │───▶│ Cache   │ │
  • invocation_id       │  │ check   │    │  (pack)  │    │(handles)│ │
  • priority            │  └─────────┘    └──────────┘    └────┬────┘ │
                        │                                       │       │
                        │  ┌──────────────────────────────────┐│       │
                        │  │         MRE-9 Stream             ││       │
                        │  │  ┌──────────┐  ┌──────────────┐  ◀┘       │
                        │  │  │ send loop│  │  recv loop   │  │        │
                        │  │  │ (queue)  │  │ (future map) │  │        │
                        │  └──┴────┬─────┴──┴──────┬───────┘──┘        │
                        │          │  MRE-10 Retry  │                   │
                        │          │  (wraps submit)│                   │
                        └──────────┼────────────────┼───────────────────┘
                                   │                │
                        ┌──────────▼────────────────▼───────────────────┐
                        │         gRPC Channel (MRE-4)                  │
                        │         mTLS secured (MRE-3)                  │
                        │         Auth token attached (MRE-2)           │
                        │         Address from config (MRE-1)           │
                        │         Proto format (MRE-5)                  │
                        └───────────────────────────────────────────────┘
                                            │
                                            ▼
                                  Google Pathways Server
                                  (TPU Farm)
                                  Runs compiled XLA binary
                                  Returns result bytes
```

---

## 4. Startup Sequence

`MreBinding.__init__()` and `MreBinding.start()` run once at process startup.

```
__init__() order:
─────────────────
1. configure_logging()        → MRE-11: structured JSON logs on stdout
2. init_tracing("mre-binding")→ MRE-11: OTEL tracer initialised
3. load_endpoint()            → MRE-1:  reads /etc/mre/pathways.yaml
4. load_credentials()         → MRE-2:  Google auth token loaded + refreshed
5. build_channel_credentials()→ MRE-3:  mTLS certs loaded from /var/run/secrets/
6. build_channel()            → MRE-4:  gRPC channel opened (host:port from MRE-1)
7. _make_stub()               → MRE-5:  Pathways proto stub created on channel
8. HandleCache(stub)          → MRE-7:  cache initialised (max 4096 entries)
9. InvokeStream(stub)         → MRE-9:  stream object created (not opened yet)
10. MetricsRegistry()         → MRE-11: Prometheus metrics registered

start() order:
──────────────
1. stream.open()              → MRE-9:  stream opened, credit window negotiated,
                                         send loop + recv loop tasks started
```

---

## 5. Per-Call Flow: invoke()

Every call to `invoke()` follows this exact sequence:

```
invoke(req: CanonInvocation)
│
├─ 1. MRE-11: start span "mre.invoke"
│
├─ 2. MRE-8: grpc_timeout_seconds(req.deadline_unix_nanos)
│      Input:  deadline as Unix nanoseconds (e.g. 1747600005000000000)
│      Output: float seconds remaining (e.g. 4.998)
│      Raises: DeadlineInPast → return _error_response(code=2) immediately
│              No network call is made if deadline already expired.
│
├─ 3. MRE-6: pack_inputs(req.inputs, self._cache)
│      Input:  dict[name → numpy array]
│              e.g. {"state": np.array([0.92, 0.87, 0.95, 0.88])}
│      Output: dict[name → TensorHandle or NamedTensor proto]
│      Process:
│        For each numpy array:
│          → MRE-7: content_hash(array) = SHA-256(dtype||shape||data)
│          → If hash in cache: return cached handle (32 bytes, no upload)
│          → If hash not in cache: upload array in 4MB chunks, cache handle
│        Returns handles or inline tensors ready for the wire
│
├─ 4. Build InvokeRequest proto (MRE-5 format)
│      Fields: invocation_id, program, inputs (handles), deadline, priority
│
├─ 5. MRE-10: invoke_with_retry(invoke_fn, req, deadline_nanos)
│      Wraps MRE-9 submit with retry logic:
│      ┌─────────────────────────────────────────┐
│      │  attempt 1: submit to stream            │
│      │    if OK → return result                │
│      │    if UNAVAILABLE → wait 50ms → retry   │
│      │    if RESOURCE_EXHAUSTED → wait 150ms   │
│      │    if UNAUTHENTICATED → refresh creds   │
│      │                         (MRE-2) → retry │
│      │    if INTERNAL (RST) → wait 400ms       │
│      │    if deadline expired → DeadlineExpired│
│      │    if other error → raise immediately   │
│      │  max 4 attempts total                   │
│      └─────────────────────────────────────────┘
│
├─ 6. MRE-9: stream.submit(grpc_req) → asyncio.Future
│      Input:  InvokeRequest proto
│      Output: Future[InvokeResponse]
│      Process:
│        → Check pending < credit_window (default 256), else block
│        → Put request in send queue
│        → Send loop picks it up and writes to gRPC stream
│        → Store Future in pending dict keyed by invocation_id
│        → Recv loop receives response, matches by invocation_id
│        → Future resolved with InvokeResponse
│      Note: all 15 tensor calls can be in-flight simultaneously
│
├─ 7. await Future → InvokeResponse arrives from TPU
│      Fields: invocation_id, outputs (proto tensors), status, compute_micros
│
├─ 8. MRE-6: unpack_outputs(resp.outputs)
│      Input:  dict[name → NamedTensor proto] (raw bytes from TPU)
│      Output: dict[name → numpy array]
│              e.g. {"state": np.array([0.94, 0.89, 0.96, 0.91])}
│
└─ 9. MRE-11: record metrics, log completion
       → invoke_latency, compute_micros, bytes_in, bytes_out
       → JSON log: invocation_id, program, status, timings, retries
       → Return CanonResponse to organism
```

---

## 6. Story-by-Story Reference

### MRE-1 — Endpoint Configuration
**File:** `config.py`  
**Runs:** Once at startup  

| | Detail |
|---|---|
| **Input** | `/etc/mre/pathways.yaml` or env vars `PATHWAYS_ENDPOINT`, `PATHWAYS_REGION`, `PATHWAYS_PROJECT`, `PATHWAYS_FLEET` |
| **Output** | `PathwaysEndpoint(endpoint, region, project, fleet)` |
| **Used by** | MRE-4 (build_channel needs the host:port) |
| **Raises** | `ConfigError` if endpoint missing or malformed |

```yaml
# /etc/mre/pathways.yaml
pathways:
  endpoint: pathways-prod.internal:8443
  region: us-central1
  project: my-ml-project-123
  fleet: prod-tpu-v5p
```

---

### MRE-2 — Authentication Credentials
**File:** `credentials.py`  
**Runs:** Once at startup. Force-refreshed on UNAUTHENTICATED error (MRE-10).

| | Detail |
|---|---|
| **Input** | GKE Workload Identity (prod) or `GOOGLE_APPLICATION_CREDENTIALS` JSON file (dev) |
| **Output** | `google.auth.credentials.Credentials` — bearer token attached to every gRPC call |
| **Used by** | MRE-3 (combined with mTLS certs), MRE-10 (refreshed on 401) |
| **Dev fallback** | `_NullCredentials` when google-auth not installed |

**IAM roles required on service account:**
- `roles/aiplatform.pathwaysUser` — submit tensor invocations
- `roles/aiplatform.pathwaysTensorWriter` — upload tensors (MRE-7)
- `roles/monitoring.metricWriter` — emit metrics (MRE-11)
- `roles/cloudtrace.agent` — emit traces (MRE-11)

---

### MRE-3 — mTLS Channel Credentials
**File:** `channel.py` (`build_channel_credentials`)  
**Runs:** Once at startup

| | Detail |
|---|---|
| **Input** | Credentials from MRE-2 + cert files from `/var/run/secrets/mre-binding/` |
| **Output** | `grpc.ChannelCredentials` (composite: SSL + auth token) |
| **Used by** | MRE-4 (passed to build_channel) |
| **Dev fallback** | Insecure channel if cert files absent |

**Cert files (mounted by cert-manager sidecar in GKE):**
```
/var/run/secrets/mre-binding/
  ca-bundle.crt  — trusted root CAs
  client.crt     — binding's certificate
  client.key     — binding's private key
```

---

### MRE-4 — Persistent gRPC Channel
**File:** `channel.py` (`build_channel`)  
**Runs:** Once at startup

| | Detail |
|---|---|
| **Input** | `PathwaysEndpoint` from MRE-1 + `ChannelCredentials` from MRE-3 |
| **Output** | `grpc.aio.Channel` — one persistent async channel, shared by all calls |
| **Used by** | MRE-5 (stub created on this channel), MRE-9 (stream opened on this channel) |

**Channel options:**
```python
keepalive_time_ms              = 10_000   # PING every 10s
keepalive_timeout_ms           = 20_000   # dead if no PONG in 20s
keepalive_permit_without_calls = 1        # PING even when idle
max_send_message_length        = 512 MiB
max_receive_message_length     = 512 MiB
enable_retries                 = 0        # MRE-10 handles retries
```

---

### MRE-5 — Pathways gRPC Stub
**File:** `__init__.py` (`_make_stub`)  
**Runs:** Once at startup

| | Detail |
|---|---|
| **Input** | `grpc.aio.Channel` from MRE-4 |
| **Output** | `PathwaysServiceStub` — Python object with typed RPC methods |
| **Used by** | MRE-7 (UploadTensor RPC), MRE-9 (InvokeStream RPC) |
| **Dev fallback** | `None` (offline mode, stream synthesises mock responses) |

The stub is generated from Pathways `.proto` files using `grpc_tools.protoc`. It translates Python method calls into binary protobuf messages.

---

### MRE-6 — Tensor Marshaling Shim
**File:** `marshal.py`  
**Runs:** Every call (both pack and unpack directions)

**Pack direction (inputs → wire):**

| | Detail |
|---|---|
| **Input** | `dict[str, numpy.ndarray]` — your tensor states |
| **Output** | `dict[str, NamedTensor]` — proto messages with dtype, shape, bytes |
| **Example** | `{"state": np.array([0.92, 0.87, 0.95, 0.88], dtype=float64)}` → proto with `dtype=DT_F64, shape=[4], data=<32 bytes>` |

**Unpack direction (wire → outputs):**

| | Detail |
|---|---|
| **Input** | `dict[str, NamedTensor]` — proto messages from TPU result |
| **Output** | `dict[str, numpy.ndarray]` — your updated tensor states |
| **Example** | proto `dtype=DT_F64, shape=[4], data=<32 bytes>` → `np.array([0.94, 0.89, 0.96, 0.91])` |

**Dtype mapping:**
```
numpy float64  ↔  DT_F64
numpy float32  ↔  DT_F32
numpy bfloat16 ↔  DT_BF16
numpy int32    ↔  DT_I32
numpy bool     ↔  DT_BOOL
```

**Invariant enforced both directions:**  
`len(data) == prod(shape) × sizeof(dtype)` — raises `MarshalError` if violated.

---

### MRE-7 — Tensor Handle Cache
**File:** `handle_cache.py`  
**Runs:** Every call (cache lookup + conditional upload)

| | Detail |
|---|---|
| **Input** | `name: str` + `numpy.ndarray` |
| **Output** | `TensorHandle(hash: bytes[32], dtype, shape)` |
| **Cache key** | `SHA-256(dtype_string + \x00 + shape_bytes + \x00 + raw_data)` |
| **Used by** | MRE-6 `pack_inputs()` calls this for each input tensor |

**Cache flow:**
```
content_hash(array)
      │
      ├─ hash IN cache AND not stale → return cached handle (no upload)
      │
      └─ hash NOT in cache (or stale):
              → upload array to Pathways in 4MB chunks
              → receive TensorHandle from server
              → store in LRU cache
              → return handle
```

**Eviction rules:**
- LRU when entries > 4096
- Stale after 1 hour of no use
- Server NOT_FOUND → evict locally and re-upload

---

### MRE-8 — Deadline Handling
**File:** `deadline.py`  
**Runs:** Every call (first check, before any network call)

| | Detail |
|---|---|
| **Input** | `deadline_unix_nanos: int` — Unix timestamp in nanoseconds |
| **Output** | `float` — seconds remaining from now |
| **Raises** | `DeadlineInPast` if already expired (no network call made) |
| **Also raises** | `DeadlineExpired` during MRE-10 retry loop if deadline passes mid-retry |

```python
deadline_unix_nanos = 1747600005000000000
now_nanos           = 1747600000002000000
remaining           = 4.998 seconds         # passed as timeout= to gRPC
```

---

### MRE-9 — Bidirectional Streaming
**File:** `stream.py`  
**Runs:** Opened once at startup. `submit()` called every invoke.

| | Detail |
|---|---|
| **Input** | `InvokeRequest(invocation_id, program, inputs, deadline_nanos, priority)` |
| **Output** | `asyncio.Future[InvokeResponse]` — resolves when TPU sends matching response |
| **Concurrency** | Up to `credit_window` (default 256) requests in-flight simultaneously |

**Internal architecture:**
```
submit(req)
  │
  ├─ Check: len(pending) < credit_window, else block
  ├─ Create Future, store in pending[invocation_id]
  ├─ Put req in send_queue
  └─ Return Future

Send loop (background task):
  dequeue from send_queue → write to gRPC stream → repeat

Recv loop (background task):
  read from gRPC stream → match invocation_id in pending
  → fut.set_result(InvokeResponse) → Future resolves in caller
```

On stream failure: all pending futures fail with `TransportReset`.  
Same `invocation_id` reused on retry — Pathways server deduplicates.

---

### MRE-10 — Transport Retry
**File:** `retry.py`  
**Runs:** Every call (wraps MRE-9 submit)

| | Detail |
|---|---|
| **Input** | `invoke_fn`, `InvokeRequest`, `deadline_unix_nanos`, `creds_refresh_fn` |
| **Output** | `InvokeResponse` on success |
| **Raises** | Last gRPC error after 4 attempts, or `DeadlineExpired` |

**Retry decision table:**
```
gRPC Status Code        Retry?   Action
──────────────────────────────────────────────────────
UNAVAILABLE             YES      wait backoff → retry
RESOURCE_EXHAUSTED      YES      wait backoff → retry
UNAUTHENTICATED         ONCE     call creds.refresh() → retry immediately
INTERNAL (RST)          YES      wait backoff → retry
DEADLINE_EXCEEDED       NO       surface immediately
INVALID_ARGUMENT        NO       surface immediately
NOT_FOUND               NO       surface immediately
any other               NO       surface immediately
```

**Backoff schedule:**
```
Attempt 1 (original):  no wait
Attempt 2 (retry 1):   wait 50ms  ± 25% jitter
Attempt 3 (retry 2):   wait 150ms ± 25% jitter
Attempt 4 (retry 3):   wait 400ms ± 25% jitter
→ if still failing: raise last error
```

Before every retry: check `is_past(deadline_nanos)` → if expired, raise `DeadlineExpired`.

---

### MRE-11 — Observability
**File:** `observability.py`  
**Runs:** Wraps every call. Metrics server started once at startup.

| | Detail |
|---|---|
| **Input** | Timing and status from all other stories |
| **Output** | Prometheus metrics on `:9090/metrics`, OTEL spans to OTLP endpoint, JSON to stdout |

**Prometheus metrics:**
```
mre_invoke_latency_seconds{program, status}      histogram
mre_invoke_compute_micros{program}               histogram
mre_invoke_bytes_in_total{program}               counter
mre_invoke_bytes_out_total{program}              counter
mre_invoke_total{program, status}                counter
mre_transport_errors_total{code, retried}        counter
mre_retries_total{code}                          counter
mre_handle_cache_hits_total                      counter
mre_handle_cache_misses_total                    counter
mre_handle_cache_size                            gauge
mre_stream_credit_window                         gauge
mre_stream_inflight                              gauge
mre_channel_state{state}                         gauge
mre_cert_expiry_seconds{cert}                    gauge
```

**JSON log per call:**
```json
{
  "ts": "2026-05-21T10:00:00.000Z",
  "level": "INFO",
  "event": "mre.invoke.complete",
  "invocation_id": "a1b2c3d4...",
  "program": "mobius.tensor.p1_satya",
  "status": "OK",
  "transport_micros": 342,
  "compute_micros": 180,
  "bytes_in": 32,
  "bytes_out": 32,
  "retries": 0,
  "served_by": "tpu-worker-07"
}
```

---

## 7. Data Flow — Connections Between Stories

```
MRE-1 ──────────────────────────────────────────▶ MRE-4
(endpoint: host:port)                              (build_channel needs address)

MRE-2 ──────────────────────────────────────────▶ MRE-3
(credentials: token)                               (combined with mTLS certs)

MRE-3 ──────────────────────────────────────────▶ MRE-4
(channel_credentials: SSL + token)                 (secure_channel needs this)

MRE-4 ──────────────────────────────────────────▶ MRE-5
(channel: grpc.aio.Channel)                        (stub created on channel)

MRE-5 ──────────────────────────────────────────▶ MRE-7
(stub: PathwaysServiceStub)                        (UploadTensor RPC)

MRE-5 ──────────────────────────────────────────▶ MRE-9
(stub: PathwaysServiceStub)                        (InvokeStream RPC)

MRE-7 ◀──────────────────────────────────────── MRE-6
(get_or_upload called during pack)                 (marshal calls cache per tensor)

MRE-8 ──────────────────────────────────────────▶ MRE-9
(timeout_seconds: float)                           (passed as gRPC timeout)

MRE-8 ──────────────────────────────────────────▶ MRE-10
(is_past(deadline): bool)                          (checked before each retry)

MRE-9 ──────────────────────────────────────────▶ MRE-10
(submit() is the fn that retry wraps)              (retry calls submit up to 4×)

MRE-2 ──────────────────────────────────────────▶ MRE-10
(creds.refresh())                                  (called on UNAUTHENTICATED)

MRE-11 wraps everything — reads timing/status from all stories
```

---

## 8. File Structure

```
mre_binding/
├── __init__.py       MreBinding class — assembles all 11 stories
│                     CanonInvocation + CanonResponse dataclasses
├── config.py         MRE-1: PathwaysEndpoint, load_endpoint()
├── credentials.py    MRE-2: load_credentials(), _NullCredentials
├── channel.py        MRE-3+4: build_channel_credentials(), build_channel()
├── marshal.py        MRE-6: pack_tensor(), unpack_tensor(), pack_inputs()
├── handle_cache.py   MRE-7: HandleCache, content_hash(), CachedHandle
├── deadline.py       MRE-8: grpc_timeout_seconds(), DeadlineInPast, DeadlineExpired
├── stream.py         MRE-9: InvokeStream, InvokeRequest, InvokeResponse
├── retry.py          MRE-10: invoke_with_retry(), is_retryable()
└── observability.py  MRE-11: MetricsRegistry, configure_logging(), init_tracing(), span()
```

---

## 9. Environment Variables

| Variable | Used by | Default | Description |
|----------|---------|---------|-------------|
| `PATHWAYS_ENDPOINT` | MRE-1 | — | Override host:port |
| `PATHWAYS_REGION` | MRE-1 | — | Override GCP region |
| `PATHWAYS_PROJECT` | MRE-1 | — | Override GCP project |
| `PATHWAYS_FLEET` | MRE-1 | — | Override fleet name |
| `GOOGLE_APPLICATION_CREDENTIALS` | MRE-2 | — | Path to service account JSON (dev only) |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | MRE-11 | — | OTLP collector address (empty = no traces) |
| `ABI_PORT` | main.py | 8443 | gRPC server listen port |
| `ABI_WORKERS` | main.py | 8 | Thread pool workers |
| `METRICS_PORT` | main.py | 9090 | Prometheus HTTP port (0 = disabled) |

---

## 10. Offline / Dev Mode

Every story has a graceful fallback when running without Pathways credentials or infrastructure:

| Story | Dev fallback |
|-------|-------------|
| MRE-1 | Uses `localhost:8080` if no YAML found |
| MRE-2 | `_NullCredentials` (simulated token) |
| MRE-3 | Insecure channel if cert files absent |
| MRE-5 | `stub = None` (proto stubs not installed) |
| MRE-7 | Local handle (no upload) when stub is None |
| MRE-9 | Synthesises mock `InvokeResponse(status=0, served_by="offline")` |

In offline mode `invoke()` completes successfully with empty outputs and `served_by="offline"`. All metrics, logs, and traces still work normally.

---

## 11. Key Contracts

1. **MreBinding never interprets tensor values.** It sees bytes and names only.
2. **The organism owns the routing decision.** It names which kernel to call and which adapter (Rule 5 of ABI spec).
3. **Same `invocation_id` is reused on retry.** Pathways server deduplicates on it — safe to retry.
4. **Deadline is never extended.** Retries must complete within the original deadline.
5. **Pack and unpack are lossless.** `unpack(pack(array)) == array` for all supported dtypes. Enforced by byte-length invariant assertion.
6. **Credit window is the backpressure mechanism.** If credit exhausted, `submit()` blocks — never drops requests silently.
