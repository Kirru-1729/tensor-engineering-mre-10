# mre_binding/__init__.py
#
# ─────────────────────────────────────────────────────────────
# THE COMPLETE MRE BINDING
# All 11 stories assembled into one class.
#
# WHAT IT DOES:
#   Wires MRE-1 through MRE-11 into a single MreBinding class
#   with one entry point: invoke(CanonInvocation) → CanonResponse.
#   The canon calls invoke() — everything else is internal.
#
# WHY IT EXISTS:
#   The canon should not know about credentials, channels,
#   streaming, retries, caching, or metrics.
#   MreBinding hides all 11 transport concerns behind one method.
#
# STORY → CLASS MEMBER MAP:
#   MRE-1  self._endpoint     PathwaysEndpoint (server address)
#   MRE-2  self._creds        Google Cloud credentials
#   MRE-3  self._chan_creds   mTLS channel credentials
#   MRE-4  self._channel      gRPC channel with keepalive
#   MRE-5  self._stub         Pathways gRPC stub (proto-generated)
#   MRE-6  pack_inputs / unpack_outputs  (marshaling shim)
#   MRE-7  self._cache        HandleCache (content-addressed)
#   MRE-8  grpc_timeout_seconds(deadline)
#   MRE-9  self._stream       InvokeStream (bidirectional)
#   MRE-10 invoke_with_retry  (transport retry)
#   MRE-11 self._metrics      MetricsRegistry (Prometheus + OTEL + logs)
#
# INPUT:
#   CanonInvocation(program, inputs, deadline_unix_nanos,
#                   invocation_id, priority)
#
# OUTPUT:
#   CanonResponse(invocation_id, outputs, status,
#                 transport_micros, compute_micros, served_by)
# ─────────────────────────────────────────────────────────────
from __future__ import annotations
import time
import logging
from dataclasses import dataclass

import numpy as np

from .config      import load_endpoint
from .credentials import load_credentials
from .channel     import build_channel, build_channel_credentials
from .marshal     import pack_inputs, unpack_outputs
from .handle_cache import HandleCache
from .deadline    import grpc_timeout_seconds, DeadlineInPast, DeadlineExpired
from .stream      import InvokeStream, InvokeRequest, InvokeResponse
from .retry       import invoke_with_retry
from .observability import MetricsRegistry, configure_logging, init_tracing, span

logger = logging.getLogger("mre.binding")


@dataclass
class CanonInvocation:
    """Shape defined by the organism/canon — organism owns this contract."""
    program:              str
    inputs:               dict[str, np.ndarray | object]
    deadline_unix_nanos:  int
    invocation_id:        bytes   # 16 bytes
    priority:             int     = 3  # PRIORITY_NORMAL


@dataclass
class CanonResponse:
    invocation_id:   bytes
    outputs:         dict[str, np.ndarray]
    status:          int   # 0 = OK, nonzero = transport error
    transport_micros: int
    compute_micros:  int
    served_by:       str


class MreBinding:
    """The wire between the canon's semantic call and a TPU farm.

    Usage:
        binding = MreBinding()
        await binding.start()
        response = await binding.invoke(req)
        await binding.close()
    """

    def __init__(self, config_path: str | None = None):
        configure_logging()
        init_tracing("mre-binding")

        # MRE-1: endpoint
        self._endpoint   = load_endpoint(config_path)

        # MRE-2: credentials
        self._creds      = load_credentials()

        # MRE-3+4: channel
        self._chan_creds  = build_channel_credentials(self._creds)
        self._channel    = build_channel(self._endpoint, self._chan_creds)

        # MRE-5: stub (Pathways gRPC stub)
        # In production: PathwaysServiceStub(self._channel)
        # Here we use a duck-typed stub that routes through our own ABI server
        self._stub       = _make_stub(self._channel)

        # MRE-7: handle cache
        self._cache      = HandleCache(self._stub)

        # MRE-9: stream
        self._stream     = InvokeStream(self._stub)

        # MRE-11: metrics
        self._metrics    = MetricsRegistry()

        self._closed     = False

    async def start(self) -> None:
        await self._stream.open()
        logger.info("MreBinding started → %s", self._endpoint.endpoint)

    async def close(self) -> None:
        await self._stream.close()
        await self._channel.close(grace=30.0)
        self._closed = True
        logger.info("MreBinding closed")

    async def invoke(self, req: CanonInvocation) -> CanonResponse:
        """The single method the canon calls — MRE-1 through 11 orchestrated here."""
        t_start = time.time()
        bytes_in = sum(
            v.nbytes if isinstance(v, np.ndarray) else 0
            for v in req.inputs.values()
        )
        deadline_ms = (req.deadline_unix_nanos - time.time_ns()) / 1e6

        # MRE-11: log invoke start (spec event: mre.invoke.start)
        self._metrics.log_invoke_start(
            req.invocation_id, req.program, deadline_ms
        )

        lane_count = len(req.inputs)

        with span("mre.invoke",
                  **{"mre.program":        req.program,
                     "mre.invocation_id":  req.invocation_id.hex(),
                     "mre.priority":       req.priority,
                     "mre.lane_count":     lane_count,
                     "mre.deadline_ms":    deadline_ms}):

            # MRE-6: marshal inputs → handles
            with span("mre.marshal_inputs"):
                try:
                    inputs = await pack_inputs(req.inputs, self._cache)
                except Exception as exc:
                    logger.error("marshal_inputs failed: %s", exc)
                    return _error_response(req, 1)

            # MRE-8: deadline validation — raises DeadlineInPast if already expired
            try:
                grpc_timeout_seconds(req.deadline_unix_nanos)
            except DeadlineInPast as exc:
                logger.warning("deadline in past: %s", exc)
                return _error_response(req, 2)

            grpc_req = InvokeRequest(
                invocation_id = req.invocation_id,
                program       = req.program,
                inputs        = inputs,
                deadline_nanos = req.deadline_unix_nanos,
                priority      = req.priority,
            )

            # MRE-9 + MRE-10: stream submit with retry
            retries = 0
            with span("mre.grpc_call",
                      **{"mre.deadline_ms": (req.deadline_unix_nanos - time.time_ns()) / 1e6}):
                try:
                    async def _invoke(r, dl):
                        fut = await self._stream.submit(r)
                        return await fut

                    def _on_retry(code_name: str, attempt: int, backoff_ms: int):
                        nonlocal retries
                        retries += 1
                        self._metrics.record_retry(code_name)
                        self._metrics.record_error(code_name, retried=True)
                        self._metrics.log_invoke_retry(
                            req.invocation_id, attempt, code_name, backoff_ms
                        )

                    resp: InvokeResponse = await invoke_with_retry(
                        _invoke,
                        grpc_req,
                        req.deadline_unix_nanos,
                        creds_refresh_fn=lambda: self._creds.refresh(None),
                        on_retry=_on_retry,
                    )
                except (DeadlineExpired, Exception) as exc:
                    logger.error("grpc_call failed: %s", exc)
                    self._metrics.log_invoke_error(
                        req.invocation_id, req.program,
                        type(exc).__name__, retries > 0
                    )
                    return _error_response(req, 3)

            # MRE-6: unmarshal outputs
            with span("mre.unmarshal_outputs"):
                try:
                    outputs = unpack_outputs(resp.outputs) if resp.outputs else {}
                except Exception as exc:
                    logger.warning("unmarshal failed: %s", exc)
                    outputs = {}

        t_end = time.time()
        transport_us = int((t_end - t_start) * 1e6)
        bytes_out = sum(v.nbytes for v in outputs.values())

        # MRE-11: metrics + log
        status_str = "OK" if resp.status == 0 else f"ERR_{resp.status}"
        self._metrics.record_invoke(
            req.program, status_str,
            t_end - t_start, resp.compute_micros, bytes_in, bytes_out
        )
        # Capture trace_id from active OTEL span if available
        try:
            from opentelemetry import trace as _otel
            ctx = _otel.get_current_span().get_span_context()
            trace_id = format(ctx.trace_id, "032x") if ctx.is_valid else ""
        except Exception:
            trace_id = ""

        self._metrics.log_invoke_complete(
            req.invocation_id, req.program, status_str,
            transport_us, resp.compute_micros, bytes_in, bytes_out,
            retries, resp.served_by, trace_id,
        )
        self._metrics.update_cache_stats(self._cache.pop_stats_delta())
        self._metrics.update_stream_stats(
            self._stream.credit_window(), len(self._stream._pending)
        )

        return CanonResponse(
            invocation_id    = resp.invocation_id,
            outputs          = outputs,
            status           = resp.status,
            transport_micros = transport_us,
            compute_micros   = resp.compute_micros,
            served_by        = resp.served_by,
        )


def _error_response(req: CanonInvocation, code: int) -> CanonResponse:
    return CanonResponse(
        invocation_id=req.invocation_id,
        outputs={}, status=code,
        transport_micros=0, compute_micros=0, served_by="",
    )


def _make_stub(channel):
    """Create Pathways stub. Falls back to None (offline) if proto stubs absent."""
    try:
        # Attempt to import Pathways proto stubs (MRE-5 vendored stubs)
        from pathways.v1 import service_pb2_grpc
        return service_pb2_grpc.PathwaysServiceStub(channel)
    except ImportError:
        logger.info("Pathways proto stubs not found (MRE-5 not provisioned) — offline mode")
        return None
