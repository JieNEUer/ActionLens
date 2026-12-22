from __future__ import annotations

import asyncio
import concurrent.futures
import json
from typing import Any

from pydantic import ValidationError

from .models import ErrorRecord


class SideEffectUncertainError(RuntimeError):
    """The external side effect may have completed but cannot be confirmed."""


class NoSideEffectError(RuntimeError):
    """Trusted handler declaration that this failed attempt applied no effect.

    Raise only after confirming the provider did not apply the operation.
    """


class WorkerCapacityExceeded(NoSideEffectError):
    """All timeout workers are occupied. No handler was submitted."""


class RemoteToolExecutionError(RuntimeError):
    """A remote runner reported a terminal failure without a local traceback."""

    def __init__(self, message: str, *, evidence: Any = None) -> None:
        super().__init__(message)
        self.evidence = evidence


def classify_exception(exc: BaseException) -> ErrorRecord:
    if isinstance(exc, WorkerCapacityExceeded):
        return ErrorRecord(taxonomy="WorkerCapacityExceeded", message=str(exc),
                           type_name=type(exc).__name__, retryable=True)
    if isinstance(exc, NoSideEffectError):
        return ErrorRecord(taxonomy="NoSideEffect", message=str(exc), type_name=type(exc).__name__, retryable=True)
    if isinstance(exc, asyncio.CancelledError):
        return ErrorRecord(taxonomy="Cancelled", message="Tool invocation cancelled by its host.", type_name="CancelledError", retryable=True)
    if isinstance(exc, SideEffectUncertainError):
        return ErrorRecord(
            taxonomy="SideEffectUncertain",
            message=str(exc) or "External side effect completion is uncertain.",
            type_name=type(exc).__name__,
            retryable=False,
        )
    if isinstance(exc, (TimeoutError, asyncio.TimeoutError, concurrent.futures.TimeoutError)):
        return ErrorRecord(
            taxonomy="Timeout",
            message=str(exc) or "Tool execution timed out.",
            type_name=type(exc).__name__,
            retryable=True,
        )
    # Pydantic v2's ValidationError is a ValueError subclass. It must be
    # checked first or callers receive the wrong recovery guidance.
    if isinstance(exc, ValidationError):
        return ErrorRecord(
            taxonomy="ValidationError",
            message=str(exc),
            type_name=type(exc).__name__,
            retryable=True,
        )
    if isinstance(exc, RemoteToolExecutionError):
        return ErrorRecord(
            taxonomy="RemoteExecutionError",
            message=str(exc) or "Remote tool execution failed.",
            type_name=type(exc).__name__,
            retryable=True,
        )
    if isinstance(exc, (json.JSONDecodeError, ValueError)):
        return ErrorRecord(
            taxonomy="FormatError",
            message=str(exc),
            type_name=type(exc).__name__,
            retryable=True,
        )
    if isinstance(exc, PermissionError):
        return ErrorRecord(
            taxonomy="PermissionDenied",
            message=str(exc),
            type_name=type(exc).__name__,
            retryable=False,
        )
    return ErrorRecord(
        taxonomy="UnknownError",
        message=str(exc),
        type_name=type(exc).__name__,
        retryable=False,
    )


def recovery_hint(error: ErrorRecord) -> str:
    hints: dict[str, str] = {
        "WorkerCapacityExceeded": "The handler was not dispatched. Back off before retrying the same operation key.",
        "NoSideEffect": "The trusted handler confirmed no effect was applied. Retry with the same operation key after resolving the failure.",
        "Cancelled": "The host cancelled this read operation. Resume according to the host's retry policy.",
        "Timeout": "Tool execution timed out. Do not immediately retry expensive calls; narrow the input or use an alternative tool.",
        "FormatError": "Tool returned or received an incorrectly formatted value. Correct the format and retry; do not repeat a successful write.",
        "ValidationError": "Tool argument validation failed. Correct the arguments based on the error and retry.",
        "PermissionDenied": "Permission denied. Do not bypass access controls; request authorization from the user or switch to a read-only approach.",
        "UnknownError": "An unclassified tool error occurred. Stop conservatively or request human assistance.",
        "SideEffectUncertain": "The external side effect may have completed. Query the business system or request human confirmation first; do not auto-retry.",
        "RemoteExecutionError": "The remote runner reported a failure. Inspect its job status or retry a read-only operation when appropriate.",
    }
    return hints.get(error.taxonomy, hints["UnknownError"])
