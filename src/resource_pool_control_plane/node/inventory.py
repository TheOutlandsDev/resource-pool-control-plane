"""Fictional inventory and the original resource admission policy."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

from resource_pool_control_plane.node.contracts import NodeHealth, NodeInventory

GIB = 1024**3


class InventoryProbe(Protocol):
    """Boundary for hardware observation; it never mutates host configuration."""

    def collect(self) -> NodeInventory:
        """Collect one inventory snapshot."""
        ...


@dataclass(frozen=True, slots=True)
class AdmissionPolicy:
    """Host protection reserved before pooled work is admitted."""

    reserved_cpu_threads: int = 4
    reserved_memory_bytes: int = 16 * GIB
    minimum_available_memory_bytes: int = 8 * GIB
    maximum_load_per_thread: float = 1.5

    def __post_init__(self) -> None:
        if self.reserved_cpu_threads < 0:
            raise ValueError("reserved_cpu_threads cannot be negative")
        if self.reserved_memory_bytes < 0 or self.minimum_available_memory_bytes < 0:
            raise ValueError("memory protection values cannot be negative")
        if self.maximum_load_per_thread <= 0:
            raise ValueError("maximum_load_per_thread must be positive")


class StaticInventoryProbe:
    """Deterministic probe for tests and the future local node simulator."""

    def __init__(self, inventory: NodeInventory) -> None:
        self.inventory = inventory

    def collect(self) -> NodeInventory:
        """Return the configured immutable Pydantic value."""
        return self.inventory.model_copy(deep=True)


def evaluate_health(inventory: NodeInventory, policy: AdmissionPolicy) -> NodeHealth:
    """Gate only new work when the host needs safety headroom."""
    reasons: list[str] = []
    if inventory.memory_available_bytes < policy.minimum_available_memory_bytes:
        reasons.append("memory_pressure")
    if inventory.load_1m > inventory.cpu_threads * policy.maximum_load_per_thread:
        reasons.append("load_pressure")
    return NodeHealth(ready_for_new_work=not reasons, reasons=tuple(reasons))
