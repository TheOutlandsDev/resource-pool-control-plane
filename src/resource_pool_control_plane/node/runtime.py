"""Original runtime report types used by the local status API."""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum

from pydantic import BaseModel


class ConnectionState(StrEnum):
    """Controller connectivity as observed by the supervised runtime."""

    DISABLED = "disabled"
    DISCONNECTED = "disconnected"
    BACKOFF = "backoff"
    CONNECTED = "connected"


class RuntimeReport(BaseModel):
    """Non-secret local status suitable for a later loopback readiness API."""

    observed_at: datetime
    connection: ConnectionState
    consecutive_connection_failures: int
    next_connection_attempt_at: datetime | None
    accepted_lease_ids: tuple[str, ...] = ()
    completed_lease_ids: tuple[str, ...] = ()
    errors: tuple[str, ...] = ()
