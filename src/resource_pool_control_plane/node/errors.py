"""Typed errors at the node/control boundary."""

from __future__ import annotations


class NodeAgentError(RuntimeError):
    """Base class for bounded node-agent failures."""


class AdmissionRejectedError(NodeAgentError):
    """A proposed assignment was safely rejected."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


class IdempotencyConflictError(AdmissionRejectedError):
    """A command ID was reused with different content."""

    def __init__(self) -> None:
        super().__init__("idempotency_conflict", "command_id was reused with a different payload")


class StaleFencingTokenError(AdmissionRejectedError):
    """A controller attempted to reuse superseded authority."""

    def __init__(self) -> None:
        super().__init__(
            "stale_fencing_token", "fencing token is not newer than the local watermark"
        )


class InvalidTransitionError(NodeAgentError):
    """A lease lifecycle operation was not valid for its current state."""
