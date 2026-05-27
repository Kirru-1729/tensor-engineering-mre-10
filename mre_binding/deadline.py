# mre_binding/deadline.py
#
# ─────────────────────────────────────────────────────────────
# MRE-8: Deadline + cancellation wiring
#
# WHAT IT DOES:
#   Converts the canon's deadline_unix_nanos (an integer like
#   1747600005000000000) into a gRPC timeout in seconds (float).
#   If the deadline is already in the past, raises immediately —
#   no network call is made.
#
# WHY IT EXISTS:
#   The canon works in nanoseconds (Unix timestamps).
#   gRPC works in seconds (relative timeout from now).
#   Someone must convert between the two.
#   If the deadline is expired before the call starts, there is
#   no point making a network call at all.
#
# INPUT:
#   deadline_unix_nanos : int — Unix timestamp in nanoseconds
#                         e.g. 1747600005000000000
#
# OUTPUT:
#   float — seconds remaining from now until deadline
#   e.g. 4.998 (meaning "you have 4.998 seconds to complete")
#   Passed as timeout= to every gRPC stub call.
#
# RAISES:
#   DeadlineInPast    — if deadline already expired (no call made)
#   DeadlineExpired   — if deadline expires during MRE-10 retry loop
# ─────────────────────────────────────────────────────────────
from __future__ import annotations
import time


class DeadlineInPast(Exception):
    def __init__(self, deadline_nanos: int):
        remaining_ms = (deadline_nanos - time.time_ns()) / 1e6
        super().__init__(f"deadline is {abs(remaining_ms):.1f} ms in the past")
        self.deadline_nanos = deadline_nanos


class DeadlineExpired(Exception):
    def __init__(self, invocation_id: bytes):
        super().__init__(f"deadline expired during retry for {invocation_id.hex()}")
        self.invocation_id = invocation_id


def grpc_timeout_seconds(deadline_unix_nanos: int) -> float:
    """Convert absolute deadline nanos to a grpc timeout (seconds from now)."""
    remaining = deadline_unix_nanos - time.time_ns()
    if remaining <= 0:
        raise DeadlineInPast(deadline_unix_nanos)
    return remaining / 1e9


def deadline_remaining_ms(deadline_unix_nanos: int) -> float:
    return (deadline_unix_nanos - time.time_ns()) / 1e6


def is_past(deadline_unix_nanos: int) -> bool:
    return time.time_ns() >= deadline_unix_nanos
