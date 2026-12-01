"""Versioned, transport-neutral contracts for a resource-pool node agent."""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum

from pydantic import BaseModel, Field, field_validator, model_validator

PROTOCOL_VERSION = "outlands.node.v1alpha1"


class NodeLifecycle(StrEnum):
    """Local scheduling state; controller reachability is reported separately."""

    STARTING = "starting"
    READY = "ready"
    DEGRADED = "degraded"
    DRAINING = "draining"


class DisconnectPolicy(StrEnum):
    """Action requested if a running lease loses controller authority."""

    CONTINUE = "continue"
    CHECKPOINT = "checkpoint"
    TERMINATE = "terminate"


class LeaseStatus(StrEnum):
    """Node-local lease states.

    Expired running leases retain their reservation until an executor confirms
    the required action. This prevents unsafe duplicate execution.
    """

    ACCEPTED = "accepted"
    RUNNING = "running"
    ORPHANED = "orphaned"
    CHECKPOINT_REQUIRED = "checkpoint_required"
    STOP_REQUIRED = "stop_required"
    RELEASED = "released"
    EXPIRED = "expired"

    @property
    def consumes_capacity(self) -> bool:
        """Return whether the lease must still be treated as allocated."""
        return self in {
            LeaseStatus.ACCEPTED,
            LeaseStatus.RUNNING,
            LeaseStatus.ORPHANED,
            LeaseStatus.CHECKPOINT_REQUIRED,
            LeaseStatus.STOP_REQUIRED,
        }


class GpuDevice(BaseModel):
    """Stable GPU identity and placement-relevant inventory."""

    device_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    memory_bytes: int = Field(ge=0)


class NodeInventory(BaseModel):
    """One bounded observation of local hardware and host pressure."""

    captured_at: datetime
    boot_id: str = Field(min_length=1)
    hostname: str = Field(min_length=1)
    cpu_threads: int = Field(ge=1)
    memory_bytes: int = Field(ge=1)
    memory_available_bytes: int = Field(ge=0)
    load_1m: float = Field(ge=0)
    gpus: tuple[GpuDevice, ...] = ()


class NodeHealth(BaseModel):
    """Admission health, deliberately separate from basic liveness."""

    ready_for_new_work: bool
    reasons: tuple[str, ...] = ()


class NodeCapacity(BaseModel):
    """Schedulable, committed, and currently available node resources."""

    cpu_threads_schedulable: int = Field(ge=0)
    cpu_threads_committed: int = Field(ge=0)
    cpu_threads_available: int = Field(ge=0)
    memory_bytes_schedulable: int = Field(ge=0)
    memory_bytes_committed: int = Field(ge=0)
    memory_bytes_available: int = Field(ge=0)
    gpu_ids_schedulable: tuple[str, ...] = ()
    gpu_ids_committed: tuple[str, ...] = ()
    gpu_ids_available: tuple[str, ...] = ()


class LeaseCommand(BaseModel):
    """A fenced, idempotent assignment proposed by a future controller."""

    command_id: str = Field(min_length=1, max_length=128)
    lease_id: str = Field(min_length=1, max_length=128)
    workload_id: str = Field(min_length=1, max_length=128)
    fence_scope: str = Field(min_length=1, max_length=128)
    fencing_token: int = Field(ge=1)
    cpu_threads: int = Field(default=0, ge=0)
    memory_bytes: int = Field(default=0, ge=0)
    gpu_ids: tuple[str, ...] = ()
    expires_at: datetime
    disconnect_policy: DisconnectPolicy = DisconnectPolicy.TERMINATE

    @field_validator("gpu_ids")
    @classmethod
    def gpu_ids_must_be_unique(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        """Reject ambiguous requests for the same exclusive device twice."""
        if len(value) != len(set(value)):
            raise ValueError("gpu_ids must be unique")
        if any(not item for item in value):
            raise ValueError("gpu_ids cannot contain empty identifiers")
        return value

    @model_validator(mode="after")
    def require_a_resource(self) -> LeaseCommand:
        """Prevent leases that reserve nothing."""
        if self.cpu_threads == 0 and self.memory_bytes == 0 and not self.gpu_ids:
            raise ValueError("a lease must request at least one resource")
        if self.expires_at.tzinfo is None:
            raise ValueError("expires_at must include a timezone")
        return self


class LeaseRecord(BaseModel):
    """Durable node-side representation of an accepted assignment."""

    command_id: str
    lease_id: str
    workload_id: str
    fence_scope: str
    fencing_token: int
    cpu_threads: int
    memory_bytes: int
    gpu_ids: tuple[str, ...]
    issued_at: datetime
    expires_at: datetime
    disconnect_policy: DisconnectPolicy
    status: LeaseStatus
    status_reason: str | None = None


class NodeIdentity(BaseModel):
    """Stable local identity; certificate identity is added at enrollment."""

    node_id: str = Field(min_length=1)
    created_at: datetime


class NodeSnapshot(BaseModel):
    """Heartbeat payload that can later be signed and sent to Command and Control."""

    protocol_version: str = PROTOCOL_VERSION
    sequence: int = Field(ge=1)
    observed_at: datetime
    identity: NodeIdentity
    lifecycle: NodeLifecycle
    drain_reason: str | None = None
    inventory: NodeInventory
    health: NodeHealth
    capacity: NodeCapacity
    leases: tuple[LeaseRecord, ...]
