from __future__ import annotations

import inspect
from datetime import datetime, timezone
from typing import Any

from pydantic import ValidationError

from .context import make_generated_context
from .models import ApprovalResolution, ApprovalTicket, ToolCallContext, TrajectoryEvent
from .redaction import redact_value


class ApprovalCoordinator:
    def approve(
        self,
        *,
        ticket_id: str | None = None,
        key: str | None = None,
        approved_by: str | None = None,
        decision_note: str | None = None,
        modified_args: dict[str, Any] | None = None,
    ) -> bool:
        if ticket_id is None and key is not None:
            record = self.ledger.get(key)
            if record is not None and record.ticket_id:
                ticket_id = record.ticket_id
        if ticket_id is not None:
            current = self.ticket_store.get(ticket_id)
            if current is None:
                return False
            if current.status == "EXPIRED":
                if self.repository is not None:
                    event = self._make_ticket_event(current, "approval.expired")
                    self.repository.expire_ticket(ticket_id, event=event)
                    self.dispatch_outbox()
                elif current.idempotency_key:
                    self.ledger.fail(current.idempotency_key)
                    self._emit_ticket_event(current, "approval.expired")
                return False
            if current.status != "PENDING":
                return False
            self._validate_approval_args(current, modified_args)
            runtime = self._runtimes.get(current.tool_name)
            ticket_context = self._context_from_ticket(current)
            safe_note = redact_value(
                decision_note,
                patterns=[r"sk-[A-Za-z0-9_-]+", r"(?i)bearer\s+\S+"],
            )
            if runtime is not None:
                safe_note = runtime.redact(safe_note, ticket_context)
            if self.repository is not None:
                proposed = current.model_copy(
                    update={
                        "status": "APPROVED",
                        "approved_by": approved_by,
                        "decision_note": safe_note,
                        "modified_args": modified_args,
                        "approved_at": datetime.now(timezone.utc),
                    }
                )
                event = self._make_ticket_event(proposed, "approval.approved")
                ticket = self.repository.decide_approval(
                    ticket_id,
                    status="APPROVED",
                    approved_by=approved_by,
                    decision_note=safe_note,
                    modified_args=modified_args,
                    event=event,
                )
                if ticket is None:
                    return False
                self.accounting.hold(
                    ticket_context, current, release=True, repository=self.repository
                )
                self.dispatch_outbox()
                return True
            ticket = self.ticket_store.approve(
                ticket_id,
                approved_by=approved_by,
                decision_note=safe_note,
                modified_args=modified_args,
            )
            if ticket is not None and ticket.status != "APPROVED":
                return False
            key = (
                ticket.idempotency_key
                if ticket is not None
                else self._ticket_key(ticket_id)
            )
        if key is None:
            return False
        approved = self.ledger.approve(key) is not None
        if approved and ticket_id is not None and ticket is not None:
            self._emit_ticket_event(ticket, "approval.approved")
        return approved

    def deny(
        self,
        *,
        ticket_id: str,
        decision_note: str | None = None,
        decided_by: str | None = None,
    ) -> bool:
        current = self.ticket_store.get(ticket_id)
        if current is None or current.status != "PENDING":
            return False
        runtime = self._runtimes.get(current.tool_name)
        context = self._context_from_ticket(current)
        safe_note = redact_value(
            decision_note,
            patterns=[r"sk-[A-Za-z0-9_-]+", r"(?i)bearer\s+\S+"],
        )
        if runtime is not None:
            safe_note = runtime.redact(safe_note, context)
        if self.repository is not None:
            proposed = current.model_copy(
                update={
                    "status": "DENIED",
                    "decision_note": safe_note,
                    "approved_by": decided_by,
                }
            )
            event = self._make_ticket_event(proposed, "approval.denied")
            ticket = self.repository.decide_approval(
                ticket_id,
                status="DENIED",
                approved_by=decided_by,
                decision_note=safe_note,
                modified_args=None,
                event=event,
            )
            if ticket is None:
                return False
            self.accounting.hold(
                context, current, release=True, repository=self.repository
            )
            self.dispatch_outbox()
            return True
        ticket = self.ticket_store.deny(ticket_id, decision_note=safe_note)
        if ticket is None or ticket.status != "DENIED":
            return False
        if ticket.idempotency_key:
            self.ledger.fail(ticket.idempotency_key)
        self._emit_ticket_event(ticket, "approval.denied")
        return True

    def get_ticket(self, ticket_id: str) -> ApprovalTicket | None:
        return self.ticket_store.get(ticket_id)

    def tickets(self, *, status: str | None = None) -> list[ApprovalTicket]:
        return self.ticket_store.list(status=status)

    def _resolve_sync_approval(
        self, ticket: ApprovalTicket, context: ToolCallContext
    ) -> ApprovalResolution:
        resolver = self.approval_resolver
        if resolver is None:
            return ApprovalResolution(action="PENDING")
        try:
            raw_resolution = resolver(ticket, context)
            if inspect.isawaitable(raw_resolution):
                raise TypeError("approval_resolver must be synchronous")
            if raw_resolution is None:
                resolution = ApprovalResolution(action="PENDING")
            elif isinstance(raw_resolution, bool):
                resolution = ApprovalResolution(
                    action="APPROVE" if raw_resolution else "DENY"
                )
            else:
                resolution = ApprovalResolution.model_validate(raw_resolution)
        except Exception as exc:  # noqa: BLE001 - an approval failure must fail closed.
            self._emit(
                context=context,
                event_type="approval.resolver_failed",
                phase="PRE_FLIGHT",
                metadata={"resolver_error_type": type(exc).__name__},
            )
            return ApprovalResolution(action="PENDING")

        if resolution.action == "APPROVE":
            try:
                approved = self.approve(
                    ticket_id=ticket.ticket_id,
                    approved_by=resolution.approved_by,
                    decision_note=resolution.decision_note,
                    modified_args=resolution.modified_args,
                )
            except Exception as exc:  # noqa: BLE001 - invalid resolver output stays pending.
                self._emit(
                    context=context,
                    event_type="approval.resolver_failed",
                    phase="PRE_FLIGHT",
                    metadata={"resolver_error_type": type(exc).__name__},
                )
                return ApprovalResolution(action="PENDING")
            return resolution if approved else ApprovalResolution(action="PENDING")
        if resolution.action == "DENY":
            denied = self.deny(
                ticket_id=ticket.ticket_id,
                decision_note=resolution.decision_note,
            )
            return resolution if denied else ApprovalResolution(action="PENDING")
        return resolution

    def _validate_approval_args(
        self, ticket: ApprovalTicket, modified_args: dict[str, Any] | None
    ) -> None:
        if modified_args is None:
            return
        runtime = self._runtimes.get(ticket.tool_name)
        if runtime is not None:
            runtime.validate_modified_args(modified_args)
            return
        allowed = set(ticket.metadata.get("allowed_args", ticket.safe_args))
        unknown = set(modified_args) - allowed
        if unknown:
            raise ValueError(
                f"modified_args contains unknown parameters: {', '.join(sorted(unknown))}"
            )

    def _emit_ticket_event(self, ticket: ApprovalTicket, event_type: str) -> None:
        self._deliver_event(self._make_ticket_event(ticket, event_type))

    def _make_ticket_event(
        self, ticket: ApprovalTicket, event_type: str
    ) -> TrajectoryEvent:
        context = self._context_from_ticket(ticket)
        metadata = {
            "ticket_id": ticket.ticket_id,
            "status": ticket.status,
            "approved_by": ticket.approved_by,
            "decision_note": ticket.decision_note,
        }
        runtime = self._runtimes.get(ticket.tool_name)
        if runtime is not None:
            metadata = runtime.redact(metadata, context)
        else:
            metadata = redact_value(
                metadata,
                keys=["password", "token", "secret", "authorization"],
            )
        return self._make_event(
            context=context,
            event_type=event_type,
            phase="PRE_FLIGHT",
            metadata=metadata,
        )

    def _context_from_ticket(self, ticket: ApprovalTicket) -> ToolCallContext:
        try:
            return ToolCallContext.model_validate(ticket.metadata.get("context", {}))
        except (ValidationError, TypeError):
            return make_generated_context(self.project, ticket.tool_name)
