"""Replay one seeded lease and drain through the original admission and status code."""

import asyncio
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory


def block_host_operations(event, args):
    if event in {
        "socket.bind", "socket.connect", "socket.getaddrinfo", "socket.gethostname",
        "socket.gethostbyname", "socket.gethostbyaddr", "subprocess.Popen", "os.system",
    }:
        raise PermissionError(f"Fixture replay blocked {event}")
    if event == "open" and isinstance(args[0], (str, bytes)):
        path = os.fsdecode(args[0])
        if path.startswith(("/proc/", "/sys/", "/dev/nvidia", "/dev/dri/")):
            raise PermissionError("Fixture replay blocked an operating-system inventory read")


if __name__ == "__main__":
    # The Prometheus library's global process collector tries /proc/stat on import.
    sys.addaudithook(block_host_operations)
    os.environ.pop("PROMETHEUS_MULTIPROC_DIR", None)
    os.environ.pop("prometheus_multiproc_dir", None)

from httpx2 import ASGITransport, AsyncClient
from prometheus_client.parser import text_string_to_metric_families

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "src"))

from resource_pool_control_plane.node.contracts import LeaseCommand, NodeInventory, NodeSnapshot
from resource_pool_control_plane.node.errors import AdmissionRejectedError
from resource_pool_control_plane.node.inventory import StaticInventoryProbe
from resource_pool_control_plane.node.repository import NodeRepository
from resource_pool_control_plane.node.runtime import ConnectionState, RuntimeReport
from resource_pool_control_plane.node.service import NodeAgent
from resource_pool_control_plane.node.status import RuntimeStatusStore, create_status_app


async def observe(
    client: AsyncClient, status: RuntimeStatusStore, report: RuntimeReport, snapshot: NodeSnapshot
):
    status.publish(report, snapshot)
    health = await client.get("/healthz")
    ready = await client.get("/readyz")
    metrics = await client.get("/metrics")
    metrics.raise_for_status()
    [ready_metric] = [
        sample.value
        for family in text_string_to_metric_families(metrics.text)
        for sample in family.samples
        if sample.name == "outlands_node_ready_for_new_work"
    ]
    return {
        "lifecycle": snapshot.lifecycle.value,
        "health_status": health.status_code,
        "health_body": health.json(),
        "readiness_status": ready.status_code,
        "readiness_body": ready.json(),
        "ready_for_new_work_metric": ready_metric,
    }


async def replay(fixture):
    if fixture["schema_version"] != 1 or fixture["synthetic_fixture"] is not True:
        raise ValueError("Expected the authored synthetic fixture")
    inventory = NodeInventory.model_validate(fixture["inventory"])
    first = LeaseCommand.model_validate(fixture["first_lease"])
    second = LeaseCommand.model_validate(fixture["second_lease"])
    now = inventory.captured_at
    report = RuntimeReport(
        observed_at=now,
        connection=ConnectionState.CONNECTED,
        consecutive_connection_failures=0,
        next_connection_attempt_at=None,
    )

    with TemporaryDirectory(prefix="resource-pool-replay-") as work:
        database = Path(work) / "fictional-node.sqlite3"
        node = NodeAgent(
            NodeRepository(database),
            StaticInventoryProbe(inventory),
            clock=lambda: now,
            proposed_node_id=fixture["node_id"],
        )
        status = RuntimeStatusStore()
        transport = ASGITransport(app=create_status_app(node, status))
        async with AsyncClient(
            transport=transport, base_url="http://replay.example.invalid", trust_env=False
        ) as client:
            accepted = node.accept(first)
            before = await observe(client, status, report, node.snapshot())
            drained = node.drain(fixture["drain_reason"])
            during = await observe(client, status, report, drained)
            preserved = drained.leases == (accepted,) and (
                NodeRepository(database).lease(first.lease_id) == accepted
            )
            duplicate = node.accept(first)
            try:
                node.accept(second)
            except AdmissionRejectedError as error:
                rejection = error.code
            else:
                rejection = None
            second_absent = node.repository.lease(second.lease_id) is None
            after = await observe(client, status, report, node.resume())
            second_accepted = node.accept(second)
            return {
                "schema_version": 1,
                "fixture_id": fixture["fixture_id"],
                "synthetic_fixture": True,
                "first_lease_state": accepted.status.value,
                "before_drain": before,
                "during_drain": during,
                "first_lease_preserved_during_drain": preserved,
                "same_command_returns_same_lease": duplicate == accepted,
                "reserved_during_drain": {
                    "cpu_threads": drained.capacity.cpu_threads_committed,
                    "memory_bytes": drained.capacity.memory_bytes_committed,
                    "gpu_ids": list(drained.capacity.gpu_ids_committed),
                },
                "new_lease_rejection": rejection,
                "new_lease_absent_after_rejection": second_absent,
                "after_resume": after,
                "second_lease_state_after_resume": second_accepted.status.value,
                "first_lease_preserved_after_resume": node.repository.lease(first.lease_id) == accepted,
            }


def main():
    fixtures = ROOT / "fixtures"
    fixture = json.loads((fixtures / "lease-drain.json").read_text(encoding="utf-8"))
    expected = json.loads((fixtures / "lease-drain.expected.json").read_text(encoding="utf-8"))
    actual = asyncio.run(replay(fixture))
    print(json.dumps(actual, indent=2))
    if actual != expected:
        print("Replay differs from the frozen expected result.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
