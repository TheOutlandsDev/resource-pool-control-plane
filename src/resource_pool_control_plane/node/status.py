"""Read-only loopback status and isolated Prometheus metrics for the node runtime."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from threading import Event, Lock
from typing import Protocol

from fastapi import FastAPI, Response
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Gauge, generate_latest
from pydantic import BaseModel

from resource_pool_control_plane.node.contracts import LeaseStatus, NodeLifecycle, NodeSnapshot
from resource_pool_control_plane.node.runtime import ConnectionState, RuntimeReport
from resource_pool_control_plane.node.service import NodeAgent


class ServiceNotifier(Protocol):
    """Minimal system supervisor notification boundary."""

    def ready(self) -> None:
        """Report that the read-only status listener completed startup."""
        ...

    def stopping(self) -> None:
        """Report intentional shutdown."""
        ...


class NullNotifier:
    """No-op notifier used outside a systemd service."""

    def ready(self) -> None:
        """Do nothing."""

    def stopping(self) -> None:
        """Do nothing."""


class NodeStatusResponse(BaseModel):
    """Non-secret local diagnostic view."""

    runtime: RuntimeReport | None
    node: NodeSnapshot


class RuntimeStatusStore:
    """Thread-safe latest report plus a private Prometheus registry."""

    def __init__(self) -> None:
        self._lock = Lock()
        self._latest: RuntimeReport | None = None
        self.first_report = Event()
        self.registry = CollectorRegistry(auto_describe=True)
        self.connection = Gauge(
            "outlands_node_controller_connection",
            "One-hot controller connection state.",
            ("state",),
            registry=self.registry,
        )
        self.connection_failures = Gauge(
            "outlands_node_controller_consecutive_failures",
            "Consecutive controller exchange failures.",
            registry=self.registry,
        )
        self.runtime_errors = Gauge(
            "outlands_node_runtime_last_error_count",
            "Bounded errors reported by the latest runtime cycle.",
            registry=self.registry,
        )
        self.lifecycle = Gauge(
            "outlands_node_lifecycle",
            "One-hot local node lifecycle state.",
            ("state",),
            registry=self.registry,
        )
        self.ready_for_new_work = Gauge(
            "outlands_node_ready_for_new_work",
            "Whether local admission policy currently permits new work.",
            registry=self.registry,
        )
        self.cpu_threads = Gauge(
            "outlands_node_cpu_threads",
            "Node CPU thread capacity by schedulable, committed, and available kind.",
            ("kind",),
            registry=self.registry,
        )
        self.memory_bytes = Gauge(
            "outlands_node_memory_bytes",
            "Node memory capacity by schedulable, committed, and available kind.",
            ("kind",),
            registry=self.registry,
        )
        self.leases = Gauge(
            "outlands_node_leases",
            "Current node-local leases by bounded lifecycle status.",
            ("status",),
            registry=self.registry,
        )
        self.cycle_assignments = Gauge(
            "outlands_node_runtime_cycle_assignments",
            "Assignments accepted or completed during the latest runtime cycle.",
            ("event",),
            registry=self.registry,
        )
        self.host_load_1m = Gauge(
            "outlands_node_host_load_1m",
            "One-minute host load observed by the admission inventory probe.",
            registry=self.registry,
        )
        self.host_memory_available_bytes = Gauge(
            "outlands_node_host_memory_available_bytes",
            "Host memory available to the operating system.",
            registry=self.registry,
        )
        self.last_report_timestamp = Gauge(
            "outlands_node_runtime_last_report_timestamp_seconds",
            "Unix timestamp of the latest complete runtime report.",
            registry=self.registry,
        )
        for connection_state in ConnectionState:
            self.connection.labels(connection_state).set(0)
        for lifecycle_state in NodeLifecycle:
            self.lifecycle.labels(lifecycle_state).set(0)
        for kind in ("schedulable", "committed", "available"):
            self.cpu_threads.labels(kind).set(0)
            self.memory_bytes.labels(kind).set(0)
        for lease_state in LeaseStatus:
            self.leases.labels(lease_state).set(0)
        for event in ("accepted", "completed"):
            self.cycle_assignments.labels(event).set(0)

    def publish(self, report: RuntimeReport, snapshot: NodeSnapshot) -> None:
        """Publish one complete runtime report and matching bounded node snapshot."""
        with self._lock:
            self._latest = report.model_copy(deep=True)
        for connection_state in ConnectionState:
            self.connection.labels(connection_state).set(int(connection_state is report.connection))
        for lifecycle_state in NodeLifecycle:
            self.lifecycle.labels(lifecycle_state).set(int(lifecycle_state is snapshot.lifecycle))
        self.connection_failures.set(report.consecutive_connection_failures)
        self.runtime_errors.set(len(report.errors))
        self.ready_for_new_work.set(
            int(snapshot.lifecycle is NodeLifecycle.READY and snapshot.health.ready_for_new_work)
        )
        capacity = snapshot.capacity
        for kind, value in (
            ("schedulable", capacity.cpu_threads_schedulable),
            ("committed", capacity.cpu_threads_committed),
            ("available", capacity.cpu_threads_available),
        ):
            self.cpu_threads.labels(kind).set(value)
        for kind, value in (
            ("schedulable", capacity.memory_bytes_schedulable),
            ("committed", capacity.memory_bytes_committed),
            ("available", capacity.memory_bytes_available),
        ):
            self.memory_bytes.labels(kind).set(value)
        lease_counts = dict.fromkeys(LeaseStatus, 0)
        for lease in snapshot.leases:
            lease_counts[lease.status] += 1
        for lease_state, value in lease_counts.items():
            self.leases.labels(lease_state).set(value)
        self.cycle_assignments.labels("accepted").set(len(report.accepted_lease_ids))
        self.cycle_assignments.labels("completed").set(len(report.completed_lease_ids))
        self.host_load_1m.set(snapshot.inventory.load_1m)
        self.host_memory_available_bytes.set(snapshot.inventory.memory_available_bytes)
        self.last_report_timestamp.set(report.observed_at.timestamp())
        self.first_report.set()

    def latest(self) -> RuntimeReport | None:
        """Return a defensive copy of the latest report."""
        with self._lock:
            return None if self._latest is None else self._latest.model_copy(deep=True)

    def metrics(self) -> bytes:
        """Render only node-runtime metrics, without process-wide global collectors."""
        return generate_latest(self.registry)


def create_status_app(
    agent: NodeAgent,
    status: RuntimeStatusStore,
    *,
    notifier: ServiceNotifier | None = None,
) -> FastAPI:
    """Create an observation-only app intended to bind exclusively to loopback."""
    supervisor = notifier or NullNotifier()

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        supervisor.ready()
        yield
        supervisor.stopping()

    app = FastAPI(
        title="Outlands node local status",
        version="0.1.0",
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        lifespan=lifespan,
    )

    @app.get("/healthz")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz")
    async def readiness() -> Response:
        report = status.latest()
        snapshot = agent.snapshot()
        reasons: list[str] = []
        if report is None:
            reasons.append("runtime_not_started")
        elif report.connection is ConnectionState.DISABLED:
            reasons.append("controller_disabled")
        elif report.connection is not ConnectionState.CONNECTED:
            reasons.append("controller_disconnected")
        if snapshot.lifecycle is not NodeLifecycle.READY:
            reasons.append(f"node_{snapshot.lifecycle}")
        payload = {"ready": not reasons, "reasons": reasons}
        return JSONResponse(payload, status_code=200 if not reasons else 503)

    @app.get("/node/v1/status", response_model=NodeStatusResponse)
    async def node_status() -> NodeStatusResponse:
        return NodeStatusResponse(runtime=status.latest(), node=agent.snapshot())

    @app.get("/metrics")
    async def metrics() -> Response:
        return Response(status.metrics(), media_type=CONTENT_TYPE_LATEST)

    return app
