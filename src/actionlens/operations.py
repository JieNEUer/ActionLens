"""Host-owned operations bridges. All decisions use the repository's guarded transitions."""

from __future__ import annotations

import threading
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Literal, Protocol

from .models import TrajectoryEvent


class ExpirySweeper:
    def __init__(self, repository, *, limit=100, interval_sec=5, artifact_store=None):
        if min(limit, interval_sec) <= 0:
            raise ValueError("invalid sweep bounds")
        self.repository, self.limit, self.interval = repository, limit, interval_sec
        self.artifact_store = artifact_store
        self._stop = threading.Event()
        self.last_error = None
        self.worker = threading.Thread(
            target=self._run, name="actionlens-expiry", daemon=True
        )

    def sweep(self):
        n = self.repository.expire_due_tickets(limit=self.limit)
        if hasattr(self.repository, "cleanup_quotas"):
            self.repository.cleanup_quotas(limit=self.limit)
        if self.artifact_store:
            self.artifact_store.gc(limit=self.limit)
        return n

    def _run(self):
        while not self._stop.is_set():
            try:
                self.sweep()
                self.last_error = None
            except Exception as exc:
                self.last_error = type(exc).__name__
            self._stop.wait(self.interval)

    def start(self):
        self.worker.start()

    def close(self):
        self._stop.set()
        if self.worker.is_alive():
            self.worker.join()


class GovernanceNotifier(Protocol):
    def notify(
        self, kind: str, event: TrajectoryEvent, *, delivery_id: str
    ) -> None: ...


class ReconciliationDispatchHook(Protocol):
    def dispatch(self, event: TrajectoryEvent, *, delivery_id: str) -> None: ...


class OperationsSink:
    def __init__(
        self,
        notifier: GovernanceNotifier,
        reconciliation_hook: ReconciliationDispatchHook | None = None,
    ):
        self.notifier = notifier
        self.hook = reconciliation_hook

    def deliver_record(self, record):
        e = record.event
        kind = {
            "approval.pending": "APPROVAL_REQUESTED",
            "approval.reminder": "APPROVAL_REMINDER",
            "approval.expired": "APPROVAL_EXPIRED",
            "ledger.reconciled": "RECONCILIATION_COMPLETED",
        }.get(e.event_type)
        if (
            e.metadata.get("output", {}).get("status") == "UNCERTAIN"
            or e.event_type == "ledger.uncertain"
        ):
            kind = "UNCERTAIN_RAISED"
        if kind:
            self.notifier.notify(kind, e, delivery_id=record.delivery_id)
            if kind == "UNCERTAIN_RAISED" and self.hook:
                self.hook.dispatch(e, delivery_id=record.delivery_id)


def remind(lens, ticket_id):
    ticket = lens.get_ticket(ticket_id)
    if not ticket or ticket.status != "PENDING":
        return False
    lens.repository.enqueue_event(lens._make_ticket_event(ticket, "approval.reminder"))
    return True


@dataclass(frozen=True)
class AuthenticatedDecision:
    ticket_id: str
    actor: str
    action: Literal["APPROVE", "DENY"]
    expires_at: datetime


class ApprovalCallbackHandler:
    """Verifier authenticates the full payload and authorizes the actor for this ticket."""

    def __init__(self, lens, verify):
        if not lens.repository:
            raise ValueError("transactional repository required")
        self.lens, self.verify = lens, verify

    def __call__(self, payload, *, ticket_id):
        decision = self.verify(payload)
        if (
            not isinstance(decision, AuthenticatedDecision)
            or not decision.actor.strip()
            or decision.ticket_id != ticket_id
            or decision.expires_at <= datetime.now(timezone.utc)
        ):
            raise PermissionError("invalid approval callback")
        # A ticket can transition out of PENDING only once, across all replicas.
        if decision.action == "APPROVE":
            return self.lens.approve(ticket_id=ticket_id, approved_by=decision.actor)
        if decision.action == "DENY":
            return self.lens.deny(ticket_id=ticket_id, decided_by=decision.actor)
        raise PermissionError("unknown decision")
