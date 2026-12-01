"""Node-agent orchestration independent of controller transport and executors."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime

from resource_pool_control_plane.node.contracts import (
    LeaseCommand,
    LeaseRecord,
    NodeCapacity,
    NodeInventory,
    NodeLifecycle,
    NodeSnapshot,
)
from resource_pool_control_plane.node.errors import AdmissionRejectedError
from resource_pool_control_plane.node.inventory import (
    AdmissionPolicy,
    InventoryProbe,
    evaluate_health,
)
from resource_pool_control_plane.node.repository import NodeRepository


class NodeAgent:
    """Safe local authority for inventory, admission, fencing, and recovery state."""

    def __init__(
        self,
        repository: NodeRepository,
        inventory: InventoryProbe,
        *,
        policy: AdmissionPolicy | None = None,
        clock: Callable[[], datetime] | None = None,
        proposed_node_id: str | None = None,
    ) -> None:
        self.repository = repository
        self.inventory = inventory
        self.policy = policy or AdmissionPolicy()
        self.clock = clock or (lambda: datetime.now(tz=UTC))
        self.repository.initialize(proposed_node_id, now=self.clock())

    def snapshot(self) -> NodeSnapshot:
        """Build the future heartbeat payload and reconcile expired authority."""
        now = self.clock()
        self.repository.reconcile_expired(now=now)
        observed = self.inventory.collect()
        health = evaluate_health(observed, self.policy)
        leases = self.repository.list_leases(consuming_only=True)
        capacity = self._capacity(observed, leases)
        draining, drain_reason = self.repository.drain_state()
        lifecycle = (
            NodeLifecycle.DRAINING
            if draining
            else NodeLifecycle.READY
            if health.ready_for_new_work
            else NodeLifecycle.DEGRADED
        )
        return NodeSnapshot(
            sequence=self.repository.next_heartbeat_sequence(),
            observed_at=now,
            identity=self.repository.identity(),
            lifecycle=lifecycle,
            drain_reason=drain_reason,
            inventory=observed,
            health=health,
            capacity=capacity,
            leases=leases,
        )

    def accept(self, command: LeaseCommand) -> LeaseRecord:
        """Accept a controller assignment only when local safety checks pass."""
        now = self.clock()
        self.repository.reconcile_expired(now=now)
        replay = self.repository.replay(command)
        if replay is not None:
            return replay
        observed = self.inventory.collect()
        health = evaluate_health(observed, self.policy)
        if not health.ready_for_new_work:
            raise AdmissionRejectedError(
                "node_degraded", f"new work blocked by: {','.join(health.reasons)}"
            )
        capacity = self._capacity(observed, self.repository.list_leases(consuming_only=True))
        # The repository repeats committed-resource arithmetic inside an
        # IMMEDIATE transaction. Adding committed capacity here converts the
        # dynamic available-memory gate into a safe total limit for that check.
        dynamic_memory_limit = capacity.memory_bytes_available + capacity.memory_bytes_committed
        return self.repository.accept(
            command,
            cpu_limit=capacity.cpu_threads_schedulable,
            memory_limit=dynamic_memory_limit,
            gpu_ids=frozenset(capacity.gpu_ids_schedulable),
            now=now,
        )

    def activate(self, lease_id: str, fencing_token: int) -> LeaseRecord:
        """Confirm that an allowlisted executor started a lease."""
        return self.repository.activate(lease_id, fencing_token, now=self.clock())

    def release(self, lease_id: str, fencing_token: int, reason: str) -> LeaseRecord:
        """Free resources after an executor confirms the workload stopped."""
        return self.repository.release(lease_id, fencing_token, reason, now=self.clock())

    def drain(self, reason: str) -> NodeSnapshot:
        """Block new assignments without interrupting current work."""
        self.repository.set_draining(True, reason, now=self.clock())
        return self.snapshot()

    def resume(self) -> NodeSnapshot:
        """Re-enable admission after an operator or local policy clears a drain."""
        self.repository.set_draining(False, None, now=self.clock())
        return self.snapshot()

    def reconcile(self) -> tuple[LeaseRecord, ...]:
        """Return lease actions caused by expired controller authority."""
        return self.repository.reconcile_expired(now=self.clock())

    def _capacity(
        self,
        inventory: NodeInventory,
        leases: tuple[LeaseRecord, ...],
    ) -> NodeCapacity:
        schedulable_cpu = max(0, inventory.cpu_threads - self.policy.reserved_cpu_threads)
        schedulable_memory = max(0, inventory.memory_bytes - self.policy.reserved_memory_bytes)
        committed_cpu = sum(lease.cpu_threads for lease in leases)
        committed_memory = sum(lease.memory_bytes for lease in leases)
        committed_gpus = tuple(sorted(gpu_id for lease in leases for gpu_id in lease.gpu_ids))
        schedulable_gpus = tuple(sorted(device.device_id for device in inventory.gpus))
        arithmetic_memory_available = max(0, schedulable_memory - committed_memory)
        observed_memory_available = max(
            0, inventory.memory_available_bytes - self.policy.minimum_available_memory_bytes
        )
        return NodeCapacity(
            cpu_threads_schedulable=schedulable_cpu,
            cpu_threads_committed=committed_cpu,
            cpu_threads_available=max(0, schedulable_cpu - committed_cpu),
            memory_bytes_schedulable=schedulable_memory,
            memory_bytes_committed=committed_memory,
            memory_bytes_available=min(arithmetic_memory_available, observed_memory_available),
            gpu_ids_schedulable=schedulable_gpus,
            gpu_ids_committed=committed_gpus,
            gpu_ids_available=tuple(
                gpu_id for gpu_id in schedulable_gpus if gpu_id not in committed_gpus
            ),
        )
