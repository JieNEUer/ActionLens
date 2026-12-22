from __future__ import annotations

import threading
import time
from contextlib import suppress
from dataclasses import dataclass, field

from .artifacts import ArtifactPolicyError
from .policy import BudgetPolicy
from .quota import QuotaExceeded, scope_of


@dataclass
class _Usage:
    tokens: list = field(default_factory=list)
    size: int = 0
    due: float = 0
    lost: bool = False
    lock: threading.Lock = field(default_factory=threading.Lock)


class Accounting:
    """One renewal loop per active runtime, independent of tool idempotency."""

    def __init__(self, policies):
        self.budgets = [p for p in policies if isinstance(p, BudgetPolicy)]
        self.active = {}
        self.condition = threading.Condition()
        self.worker = None
        self.closed = False

    def hold(self, context, ticket, *, release=False, repository=None):
        for p in self.budgets:
            if p.backend is repository and hasattr(repository, "_ticket_hold"):
                continue
            if hasattr(p.backend, "hold_ttl"):
                if release:
                    p.backend.release_hold(
                        scope_of(context),
                        budget_id=p.budget_id,
                        hold_id=ticket.ticket_id,
                    )
                else:
                    p.backend.hold_ttl(
                        scope_of(context),
                        budget_id=p.budget_id,
                        hold_id=ticket.ticket_id,
                        until=ticket.expires_at,
                    )

    def start(self, context, spec):
        if not self.budgets:
            return
        usage = _Usage()
        try:
            for p in self.budgets:
                token = p.reserve(spec, context)
                if token:
                    usage.tokens.append((p, token))
            if not usage.tokens:
                return
            usage.due = (
                time.monotonic()
                + min(p.reservation_lease_sec for p, t in usage.tokens) / 3
            )
            with self.condition:
                if self.closed:
                    raise RuntimeError("Accounting closed")
                self.active[id(context)] = usage
                if not self.worker:
                    self.worker = threading.Thread(
                        target=self._renew, daemon=True, name="actionlens-quota"
                    )
                    self.worker.start()
                self.condition.notify_all()
        except BaseException:
            self._release(usage.tokens, "admission failed")
            raise

    def _renew(self):
        while True:
            with self.condition:
                if not self.active or self.closed:
                    self.worker = None
                    return
                usage = min(self.active.values(), key=lambda u: u.due)
                delay = usage.due - time.monotonic()
                if delay > 0:
                    self.condition.wait(delay)
                    continue
            with usage.lock:
                usage.due = (
                    time.monotonic()
                    + min(p.reservation_lease_sec for p, t in usage.tokens) / 3
                )
                try:
                    for p, t in usage.tokens:
                        p.backend.extend(t)
                except Exception:
                    usage.lost = True

    def grow(self, context, size):
        usage = self.active.get(id(context))
        if usage:
            with usage.lock:
                try:
                    for p, t in usage.tokens:
                        if p.max_bytes_per_run is not None:
                            p.backend.extend(t, bytes_delta=size)
                    usage.size += size
                except QuotaExceeded as exc:
                    raise ArtifactPolicyError("artifact byte budget exceeded") from exc

    def finish(self, context, *, commit=False):
        with self.condition:
            usage = self.active.pop(id(context), None)
            if not usage:
                return
            self.condition.notify_all()
        with usage.lock:
            pending = list(usage.tokens)
            try:
                if commit:
                    if usage.lost:
                        raise QuotaExceeded("renewal failed")
                    while pending:
                        p, t = pending[0]
                        p.backend.commit(
                            t,
                            actual_bytes=usage.size
                            if p.max_bytes_per_run is not None
                            else 0,
                            actual_cost_micros=context.actual_cost_micros,
                        )
                        pending.pop(0)
            finally:
                self._release(pending, "not committed")

    @staticmethod
    def _release(tokens, reason):
        for p, t in tokens:
            # Leases recover an unavailable backend. Cleanup must not mask the tool outcome.
            with suppress(Exception):
                p.backend.release(t, reason=reason)

    def close(self):
        with self.condition:
            self.closed = True
            self.condition.notify_all()
