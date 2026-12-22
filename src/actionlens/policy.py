from __future__ import annotations

import copy
import math
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Protocol

from .models import PolicyDecision, ToolCallContext, ToolSpec
from .quota import MemoryQuotaStore, QuotaExceeded, UnifiedQuotaStore, scope_of


class Policy(Protocol):
    def decide(
        self,
        *,
        spec: ToolSpec,
        args: dict[str, Any],
        context: ToolCallContext,
    ) -> PolicyDecision: ...


class DistributedBudgetStore(Protocol):
    """Charge a call and return the post-charge (run, tool) attempt counts."""

    def charge_call(
        self,
        scope: tuple[str, str, str | None, str],
        tool: str,
        *,
        budget_id: str,
        idle_ttl_sec: float,
    ) -> tuple[int, int]: ...

    def reset_budget(
        self,
        *,
        project: str,
        run_id: str,
        budget_id: str,
        context: ToolCallContext | None,
    ) -> None: ...


@dataclass(frozen=True)
class BudgetPolicy:
    max_calls_per_run: int | None = None
    max_calls_per_tool_per_run: int | None = None
    max_tracked_runs: int = 10_000
    store: DistributedBudgetStore | UnifiedQuotaStore | None = None
    idle_ttl_sec: float | None = None
    budget_id: str = "default"

    max_bytes_per_run: int | None = None
    max_cost_micros: int | None = None
    max_concurrency: int | None = None
    reservation_lease_sec: float = 60.0

    def __post_init__(self) -> None:
        if (
            not math.isfinite(self.reservation_lease_sec)
            or self.reservation_lease_sec <= 0
        ):
            raise ValueError("reservation_lease_sec must be finite and positive")
        if self.max_tracked_runs <= 0:
            raise ValueError("max_tracked_runs must be positive")
        if self.store is not None and self.idle_ttl_sec is None:
            raise ValueError("a distributed budget requires an explicit idle_ttl_sec")
        if self.idle_ttl_sec is not None and (
            not math.isfinite(self.idle_ttl_sec) or self.idle_ttl_sec <= 0
        ):
            raise ValueError("idle_ttl_sec must be finite and positive")
        object.__setattr__(
            self,
            "backend",
            self.store
            or MemoryQuotaStore(self.max_tracked_runs, lambda: time.monotonic()),
        )
        if not hasattr(self.backend, "reserve") and any(
            v is not None
            for v in (
                self.max_bytes_per_run,
                self.max_cost_micros,
                self.max_concurrency,
            )
        ):
            raise ValueError("extended budgets require a UnifiedQuotaStore")

    def reserve(self, spec, context):
        key = scope_of(context)
        if not hasattr(self.backend, "reserve"):
            # 1.x third-party attempt counters cannot roll back charges.
            total, tool_total = self.backend.charge_call(
                key, spec.name, budget_id=self.budget_id, idle_ttl_sec=self.idle_ttl_sec
            )
            if self.max_calls_per_run is not None and total > self.max_calls_per_run:
                raise QuotaExceeded("run")
            if (
                self.max_calls_per_tool_per_run is not None
                and tool_total > self.max_calls_per_tool_per_run
            ):
                raise QuotaExceeded("tool_run")
            return None
        return self.backend.reserve(
            key,
            budget_id=self.budget_id,
            tool=spec.name,
            calls=1,
            cost_micros=spec.cost_micros,
            concurrency_slot=True,
            reservation_lease_sec=self.reservation_lease_sec,
            idle_ttl_sec=self.idle_ttl_sec or 1e12,
            max_calls=self.max_calls_per_run,
            max_tool_calls=self.max_calls_per_tool_per_run,
            max_bytes=self.max_bytes_per_run,
            max_cost_micros=self.max_cost_micros,
            max_concurrency=self.max_concurrency,
        )

    def decide(
        self, *, spec: ToolSpec, args: dict[str, Any], context: ToolCallContext
    ) -> PolicyDecision:
        try:
            reservation = self.reserve(spec, context)
            if reservation:
                self.backend.commit(reservation)
        except QuotaExceeded as exc:
            return PolicyDecision(
                action="DENY",
                reason="Budget exceeded.",
                metadata={"taxonomy": "BudgetExceeded", "scope": str(exc)},
            )
        return PolicyDecision(action="ALLOW", reason="Budget available.")

    def reset_run(
        self, *, project: str, run_id: str, context: ToolCallContext | None = None
    ) -> None:
        self.backend.reset_budget(
            project=project, run_id=run_id, budget_id=self.budget_id, context=context
        )

    @property
    def tracked_run_count(self) -> int:
        return self.backend.count if self.store is None else 0


class PolicyChain:
    def __init__(self, policies: list[Policy] | None = None):
        self.policies = policies or []

    def decide(
        self,
        *,
        spec: ToolSpec,
        args: dict[str, Any],
        context: ToolCallContext,
        validate_patch: Callable[[dict[str, Any]], dict[str, Any] | None] | None = None,
        on_decision: Callable[[PolicyDecision], None] | None = None,
        charge_budget: bool = True,
    ) -> tuple[PolicyDecision, dict[str, Any]]:
        current_args = dict(args)
        final = PolicyDecision(action="ALLOW", reason="No policy denied execution.")
        for policy in self.policies:
            if not charge_budget and isinstance(policy, BudgetPolicy):
                continue
            decision = policy.decide(
                spec=spec, args=copy.deepcopy(current_args), context=context
            )
            if on_decision is not None:
                on_decision(decision)
            if decision.action == "MODIFY_ARGS" and decision.modified_args is not None:
                effective = None
                if validate_patch is not None:
                    effective = validate_patch(decision.modified_args)
                if effective is None:
                    current_args.update(decision.modified_args)
                else:
                    current_args = effective
                final = decision
                continue
            if decision.action != "ALLOW":
                return decision, current_args
            if final.action != "MODIFY_ARGS":
                final = decision
        return final, current_args
