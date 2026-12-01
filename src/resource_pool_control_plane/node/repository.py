"""SQLite persistence for node identity, fencing, leases, and local audit events."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

from resource_pool_control_plane.node.contracts import (
    DisconnectPolicy,
    LeaseCommand,
    LeaseRecord,
    LeaseStatus,
    NodeIdentity,
)
from resource_pool_control_plane.node.errors import (
    AdmissionRejectedError,
    IdempotencyConflictError,
    InvalidTransitionError,
    StaleFencingTokenError,
)

CONSUMING_STATUSES = (
    LeaseStatus.ACCEPTED,
    LeaseStatus.RUNNING,
    LeaseStatus.ORPHANED,
    LeaseStatus.CHECKPOINT_REQUIRED,
    LeaseStatus.STOP_REQUIRED,
)


def utc_now() -> datetime:
    """Return an aware UTC clock value."""
    return datetime.now(tz=UTC)


def _iso(value: datetime) -> str:
    return value.astimezone(UTC).isoformat()


def _parse_time(value: str) -> datetime:
    return datetime.fromisoformat(value).astimezone(UTC)


def _command_hash(command: LeaseCommand) -> str:
    payload = json.dumps(command.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode()).hexdigest()


class NodeRepository:
    """Small durable store with atomic admission and monotonic fencing."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def _connect(self) -> sqlite3.Connection:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(self.path, timeout=5.0)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("PRAGMA synchronous=FULL")
        return connection

    def initialize(
        self, proposed_node_id: str | None = None, *, now: datetime | None = None
    ) -> NodeIdentity:
        """Create the schema and one stable node identity if absent."""
        observed_at = now or utc_now()
        node_id = proposed_node_id or f"node-{uuid4()}"
        if not node_id.strip():
            raise ValueError("proposed_node_id cannot be empty")
        with self._connect() as connection:
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS node_identity (
                    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                    node_id TEXT NOT NULL UNIQUE,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS node_state (
                    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                    draining INTEGER NOT NULL DEFAULT 0 CHECK (draining IN (0, 1)),
                    drain_reason TEXT
                );
                CREATE TABLE IF NOT EXISTS agent_counters (
                    name TEXT PRIMARY KEY,
                    value INTEGER NOT NULL CHECK (value >= 0)
                );
                CREATE TABLE IF NOT EXISTS fence_watermarks (
                    fence_scope TEXT PRIMARY KEY,
                    fencing_token INTEGER NOT NULL CHECK (fencing_token >= 1)
                );
                CREATE TABLE IF NOT EXISTS leases (
                    lease_id TEXT PRIMARY KEY,
                    command_id TEXT NOT NULL UNIQUE,
                    command_hash TEXT NOT NULL,
                    workload_id TEXT NOT NULL,
                    fence_scope TEXT NOT NULL,
                    fencing_token INTEGER NOT NULL,
                    cpu_threads INTEGER NOT NULL CHECK (cpu_threads >= 0),
                    memory_bytes INTEGER NOT NULL CHECK (memory_bytes >= 0),
                    gpu_ids_json TEXT NOT NULL,
                    issued_at TEXT NOT NULL,
                    expires_at TEXT NOT NULL,
                    disconnect_policy TEXT NOT NULL,
                    status TEXT NOT NULL,
                    status_reason TEXT
                );
                CREATE TABLE IF NOT EXISTS node_events (
                    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                    occurred_at TEXT NOT NULL,
                    action TEXT NOT NULL,
                    subject_id TEXT NOT NULL,
                    outcome TEXT NOT NULL,
                    reason_code TEXT
                );
                """
            )
            connection.execute(
                """
                INSERT OR IGNORE INTO node_identity(singleton, node_id, created_at)
                VALUES(1, ?, ?)
                """,
                (node_id, _iso(observed_at)),
            )
            connection.execute("INSERT OR IGNORE INTO node_state(singleton) VALUES(1)")
            connection.execute(
                "INSERT OR IGNORE INTO agent_counters(name, value) VALUES('heartbeat_sequence', 0)"
            )
            row = connection.execute(
                "SELECT node_id, created_at FROM node_identity WHERE singleton=1"
            ).fetchone()
        if row is None:  # pragma: no cover - SQLite invariant
            raise RuntimeError("node identity initialization failed")
        return NodeIdentity(
            node_id=str(row["node_id"]), created_at=_parse_time(str(row["created_at"]))
        )

    def identity(self) -> NodeIdentity:
        """Load the already initialized identity."""
        try:
            with self._connect() as connection:
                row = connection.execute(
                    "SELECT node_id, created_at FROM node_identity WHERE singleton=1"
                ).fetchone()
        except sqlite3.OperationalError as exc:
            raise RuntimeError("node repository has not been initialized") from exc
        if row is None:
            raise RuntimeError("node repository has not been initialized")
        return NodeIdentity(
            node_id=str(row["node_id"]), created_at=_parse_time(str(row["created_at"]))
        )

    def next_heartbeat_sequence(self) -> int:
        """Advance the durable heartbeat sequence."""
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            connection.execute(
                "UPDATE agent_counters SET value=value+1 WHERE name='heartbeat_sequence'"
            )
            row = connection.execute(
                "SELECT value FROM agent_counters WHERE name='heartbeat_sequence'"
            ).fetchone()
        if row is None:  # pragma: no cover - schema invariant
            raise RuntimeError("heartbeat counter is unavailable")
        return int(row["value"])

    def set_draining(
        self, draining: bool, reason: str | None, *, now: datetime | None = None
    ) -> None:
        """Atomically enable or clear the local admission drain."""
        if draining and (reason is None or not reason.strip()):
            raise ValueError("draining requires a reason")
        observed_at = now or utc_now()
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            connection.execute(
                "UPDATE node_state SET draining=?, drain_reason=? WHERE singleton=1",
                (int(draining), reason if draining else None),
            )
            self._append_event(
                connection,
                observed_at,
                "drain" if draining else "resume",
                "node",
                "accepted",
                reason,
            )

    def drain_state(self) -> tuple[bool, str | None]:
        """Return whether admission is drained and its bounded reason."""
        with self._connect() as connection:
            row = connection.execute(
                "SELECT draining, drain_reason FROM node_state WHERE singleton=1"
            ).fetchone()
        if row is None:  # pragma: no cover - schema invariant
            raise RuntimeError("node state is unavailable")
        reason = None if row["drain_reason"] is None else str(row["drain_reason"])
        return bool(row["draining"]), reason

    def replay(self, command: LeaseCommand) -> LeaseRecord | None:
        """Return an exact prior command result or reject command-ID reuse."""
        with self._connect() as connection:
            row = connection.execute(
                "SELECT * FROM leases WHERE command_id=?", (command.command_id,)
            ).fetchone()
        if row is None:
            return None
        if str(row["command_hash"]) != _command_hash(command):
            raise IdempotencyConflictError
        return self._row_to_lease(row)

    def accept(
        self,
        command: LeaseCommand,
        *,
        cpu_limit: int,
        memory_limit: int,
        gpu_ids: frozenset[str],
        now: datetime | None = None,
    ) -> LeaseRecord:
        """Atomically validate fencing, idempotency, and available capacity."""
        observed_at = now or utc_now()
        payload_hash = _command_hash(command)
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            duplicate = connection.execute(
                "SELECT * FROM leases WHERE command_id=?", (command.command_id,)
            ).fetchone()
            if duplicate is not None:
                if str(duplicate["command_hash"]) != payload_hash:
                    raise IdempotencyConflictError
                return self._row_to_lease(duplicate)

            state = connection.execute(
                "SELECT draining FROM node_state WHERE singleton=1"
            ).fetchone()
            if state is None:  # pragma: no cover - schema invariant
                raise RuntimeError("node state is unavailable")
            if bool(state["draining"]):
                raise AdmissionRejectedError("node_draining", "node is not accepting new work")
            if command.expires_at <= observed_at:
                raise AdmissionRejectedError("lease_expired", "assignment already expired")

            watermark = connection.execute(
                "SELECT fencing_token FROM fence_watermarks WHERE fence_scope=?",
                (command.fence_scope,),
            ).fetchone()
            if watermark is not None and command.fencing_token <= int(watermark["fencing_token"]):
                raise StaleFencingTokenError

            active = self._active_rows(connection)
            committed_cpu = sum(int(row["cpu_threads"]) for row in active)
            committed_memory = sum(int(row["memory_bytes"]) for row in active)
            committed_gpus = {
                str(gpu_id) for row in active for gpu_id in json.loads(str(row["gpu_ids_json"]))
            }
            if committed_cpu + command.cpu_threads > cpu_limit:
                raise AdmissionRejectedError(
                    "insufficient_cpu", "CPU headroom or capacity would be exceeded"
                )
            if committed_memory + command.memory_bytes > memory_limit:
                raise AdmissionRejectedError(
                    "insufficient_memory", "memory headroom or capacity would be exceeded"
                )
            requested_gpus = set(command.gpu_ids)
            if not requested_gpus.issubset(gpu_ids):
                raise AdmissionRejectedError(
                    "unknown_gpu", "assignment requests an unavailable GPU"
                )
            if requested_gpus & committed_gpus:
                raise AdmissionRejectedError(
                    "gpu_in_use", "assignment requests an already leased GPU"
                )

            issued_at = _iso(observed_at)
            try:
                connection.execute(
                    """
                    INSERT INTO leases(
                        lease_id, command_id, command_hash, workload_id, fence_scope,
                        fencing_token, cpu_threads, memory_bytes, gpu_ids_json, issued_at,
                        expires_at, disconnect_policy, status
                    ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        command.lease_id,
                        command.command_id,
                        payload_hash,
                        command.workload_id,
                        command.fence_scope,
                        command.fencing_token,
                        command.cpu_threads,
                        command.memory_bytes,
                        json.dumps(command.gpu_ids, separators=(",", ":")),
                        issued_at,
                        _iso(command.expires_at),
                        command.disconnect_policy,
                        LeaseStatus.ACCEPTED,
                    ),
                )
            except sqlite3.IntegrityError as exc:
                raise AdmissionRejectedError(
                    "lease_id_conflict", "lease_id is already in use"
                ) from exc
            connection.execute(
                """
                INSERT INTO fence_watermarks(fence_scope, fencing_token) VALUES(?, ?)
                ON CONFLICT(fence_scope) DO UPDATE SET fencing_token=excluded.fencing_token
                """,
                (command.fence_scope, command.fencing_token),
            )
            self._append_event(
                connection, observed_at, "lease.accept", command.lease_id, "accepted", None
            )
            row = connection.execute(
                "SELECT * FROM leases WHERE lease_id=?", (command.lease_id,)
            ).fetchone()
        if row is None:  # pragma: no cover - transaction invariant
            raise RuntimeError("accepted lease was not persisted")
        return self._row_to_lease(row)

    def activate(
        self, lease_id: str, fencing_token: int, *, now: datetime | None = None
    ) -> LeaseRecord:
        """Mark an accepted assignment running after its executor starts."""
        return self._transition(
            lease_id,
            fencing_token,
            allowed=(LeaseStatus.ACCEPTED,),
            target=LeaseStatus.RUNNING,
            reason=None,
            action="lease.activate",
            idempotent=(LeaseStatus.RUNNING,),
            now=now,
        )

    def release(
        self,
        lease_id: str,
        fencing_token: int,
        reason: str,
        *,
        now: datetime | None = None,
    ) -> LeaseRecord:
        """Release capacity only after the local executor confirms completion."""
        if not reason.strip():
            raise ValueError("release requires a reason")
        return self._transition(
            lease_id,
            fencing_token,
            allowed=CONSUMING_STATUSES,
            target=LeaseStatus.RELEASED,
            reason=reason,
            action="lease.release",
            idempotent=(LeaseStatus.RELEASED,),
            now=now,
        )

    def reconcile_expired(self, *, now: datetime | None = None) -> tuple[LeaseRecord, ...]:
        """Apply conservative disconnect states to expired accepted/running leases."""
        observed_at = now or utc_now()
        changed: list[LeaseRecord] = []
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            rows = connection.execute(
                "SELECT * FROM leases WHERE expires_at<=? AND status IN (?, ?)",
                (_iso(observed_at), LeaseStatus.ACCEPTED, LeaseStatus.RUNNING),
            ).fetchall()
            for row in rows:
                current = LeaseStatus(str(row["status"]))
                if current is LeaseStatus.ACCEPTED:
                    target = LeaseStatus.EXPIRED
                else:
                    policy = DisconnectPolicy(str(row["disconnect_policy"]))
                    target = {
                        DisconnectPolicy.CONTINUE: LeaseStatus.ORPHANED,
                        DisconnectPolicy.CHECKPOINT: LeaseStatus.CHECKPOINT_REQUIRED,
                        DisconnectPolicy.TERMINATE: LeaseStatus.STOP_REQUIRED,
                    }[policy]
                reason = "controller_lease_expired"
                connection.execute(
                    "UPDATE leases SET status=?, status_reason=? WHERE lease_id=?",
                    (target, reason, row["lease_id"]),
                )
                self._append_event(
                    connection,
                    observed_at,
                    "lease.expire",
                    str(row["lease_id"]),
                    str(target),
                    reason,
                )
                updated = connection.execute(
                    "SELECT * FROM leases WHERE lease_id=?", (row["lease_id"],)
                ).fetchone()
                if updated is not None:
                    changed.append(self._row_to_lease(updated))
        return tuple(changed)

    def list_leases(self, *, consuming_only: bool = False) -> tuple[LeaseRecord, ...]:
        """List durable leases in issuance order."""
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT * FROM leases ORDER BY issued_at, lease_id"
            ).fetchall()
        records = tuple(self._row_to_lease(row) for row in rows)
        if consuming_only:
            return tuple(record for record in records if record.status.consumes_capacity)
        return records

    def lease(self, lease_id: str) -> LeaseRecord | None:
        """Load one lease for executor reconciliation."""
        with self._connect() as connection:
            row = connection.execute(
                "SELECT * FROM leases WHERE lease_id=?", (lease_id,)
            ).fetchone()
        return None if row is None else self._row_to_lease(row)

    def event_count(self) -> int:
        """Return the number of append-only local audit events."""
        with self._connect() as connection:
            row = connection.execute("SELECT COUNT(*) AS count FROM node_events").fetchone()
        return 0 if row is None else int(row["count"])

    def _transition(
        self,
        lease_id: str,
        fencing_token: int,
        *,
        allowed: tuple[LeaseStatus, ...],
        target: LeaseStatus,
        reason: str | None,
        action: str,
        idempotent: tuple[LeaseStatus, ...],
        now: datetime | None,
    ) -> LeaseRecord:
        observed_at = now or utc_now()
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT * FROM leases WHERE lease_id=?", (lease_id,)
            ).fetchone()
            if row is None:
                raise InvalidTransitionError("lease does not exist")
            if int(row["fencing_token"]) != fencing_token:
                raise StaleFencingTokenError
            current = LeaseStatus(str(row["status"]))
            if current in idempotent:
                return self._row_to_lease(row)
            if current not in allowed:
                raise InvalidTransitionError(f"cannot transition lease from {current} to {target}")
            connection.execute(
                "UPDATE leases SET status=?, status_reason=? WHERE lease_id=?",
                (target, reason, lease_id),
            )
            self._append_event(connection, observed_at, action, lease_id, "accepted", reason)
            updated = connection.execute(
                "SELECT * FROM leases WHERE lease_id=?", (lease_id,)
            ).fetchone()
        if updated is None:  # pragma: no cover - transaction invariant
            raise RuntimeError("lease transition was not persisted")
        return self._row_to_lease(updated)

    @staticmethod
    def _active_rows(connection: sqlite3.Connection) -> list[sqlite3.Row]:
        placeholders = ",".join("?" for _ in CONSUMING_STATUSES)
        return connection.execute(
            f"SELECT * FROM leases WHERE status IN ({placeholders})",
            tuple(str(status) for status in CONSUMING_STATUSES),
        ).fetchall()

    @staticmethod
    def _append_event(
        connection: sqlite3.Connection,
        occurred_at: datetime,
        action: str,
        subject_id: str,
        outcome: str,
        reason_code: str | None,
    ) -> None:
        connection.execute(
            """
            INSERT INTO node_events(occurred_at, action, subject_id, outcome, reason_code)
            VALUES(?, ?, ?, ?, ?)
            """,
            (_iso(occurred_at), action, subject_id, outcome, reason_code),
        )

    @staticmethod
    def _row_to_lease(row: sqlite3.Row) -> LeaseRecord:
        raw_gpus: Any = json.loads(str(row["gpu_ids_json"]))
        if not isinstance(raw_gpus, list) or not all(isinstance(item, str) for item in raw_gpus):
            raise RuntimeError("stored GPU inventory is invalid")
        return LeaseRecord(
            command_id=str(row["command_id"]),
            lease_id=str(row["lease_id"]),
            workload_id=str(row["workload_id"]),
            fence_scope=str(row["fence_scope"]),
            fencing_token=int(row["fencing_token"]),
            cpu_threads=int(row["cpu_threads"]),
            memory_bytes=int(row["memory_bytes"]),
            gpu_ids=tuple(raw_gpus),
            issued_at=_parse_time(str(row["issued_at"])),
            expires_at=_parse_time(str(row["expires_at"])),
            disconnect_policy=DisconnectPolicy(str(row["disconnect_policy"])),
            status=LeaseStatus(str(row["status"])),
            status_reason=None if row["status_reason"] is None else str(row["status_reason"]),
        )
