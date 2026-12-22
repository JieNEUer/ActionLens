from __future__ import annotations

import copy
import math
import time
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass
from threading import RLock
from typing import Any, Protocol

from .models import PolicyDecision, ToolCallContext, ToolSpec


class Policy(Protocol):
    def decide(
        self,
        *,
        spec: ToolSpec,
        args: dict[str, Any],
        context: ToolCallContext,
    ) -> PolicyDecision:
        ...


class DistributedBudgetStore(Protocol):
    """Charge a call and return the post-charge (run, tool) attempt counts."""

    def charge_call(
        self, scope: tuple[str, str, str | None, str], tool: str, *,
        budget_id: str, idle_ttl_sec: float,
    ) -> tuple[int, int]: ...

    def reset_budget(
        self, *, project: str, run_id: str, budget_id: str, context: ToolCallContext | None,
    ) -> None: ...


@dataclass(frozen=True)
class BudgetPolicy:
    max_calls_per_run: int | None = None
    max_calls_per_tool_per_run: int | None = None
    max_tracked_runs: int = 10_000
    store: DistributedBudgetStore | None = None
    idle_ttl_sec: float | None = None
    budget_id: str = "default"

    def __post_init__(self) -> None:
        if self.max_tracked_runs <= 0:
            raise ValueError("max_tracked_runs must be positive")
        if self.store is not None and self.idle_ttl_sec is None:
            raise ValueError("a distributed budget requires an explicit idle_ttl_sec")
        if self.idle_ttl_sec is not None and (
            not math.isfinite(self.idle_ttl_sec) or self.idle_ttl_sec <= 0
        ):
            raise ValueError("idle_ttl_sec must be finite and positive")
        object.__setattr__(self, "_runs", OrderedDict())
        object.__setattr__(self, "_lock", RLock())

    def _expire(self, now: float) -> None:
        if self.idle_ttl_sec is None:
            return
        while self._runs:
            last_seen, _, _ = next(iter(self._runs.values()))
            if now - last_seen < self.idle_ttl_sec:
                break
            self._runs.popitem(last=False)

    def decide(
        self, *, spec: ToolSpec, args: dict[str, Any], context: ToolCallContext,
    ) -> PolicyDecision:
        key = (context.project, context.environment, context.tenant_id, context.run_id)
        if self.store is not None:
            assert self.idle_ttl_sec is not None
            total, tool_total = self.store.charge_call(
                key, spec.name, budget_id=self.budget_id, idle_ttl_sec=self.idle_ttl_sec,
            )
        else:
            with self._lock:
                now = time.monotonic()
                self._expire(now)
                if key not in self._runs and len(self._runs) >= self.max_tracked_runs:
                    return PolicyDecision(
                        action="DENY", reason="Active run accounting capacity exhausted.",
                        metadata={"taxonomy": "BudgetExceeded", "scope": "local_instance"},
                    )
                _, count, tools = self._runs.pop(key, (now, 0, {}))
                total = count + 1
                tool_total = tools[spec.name] = tools.get(spec.name, 0) + 1
                self._runs[key] = (now, total, tools)
        for scope, count, limit, reason in (
            ("run", total, self.max_calls_per_run, "Run tool-call budget exceeded."),
            ("tool_run", tool_total, self.max_calls_per_tool_per_run, "Per-tool run budget exceeded."),
        ):
            if limit is not None and count > limit:
                return PolicyDecision(
                    action="DENY", reason=reason,
                    metadata={"taxonomy": "BudgetExceeded", "limit": limit, "scope": scope},
                )
        return PolicyDecision(action="ALLOW", reason="Budget available.")

    def reset_run(self, *, project: str, run_id: str, context: ToolCallContext | None = None) -> None:
        if self.store is not None:
            self.store.reset_budget(
                project=project, run_id=run_id, budget_id=self.budget_id, context=context,
            )
            return
        with self._lock:
            for key in list(self._runs):
                if (key[0] == project and key[-1] == run_id and
                        (context is None or key[1:3] == (context.environment, context.tenant_id))):
                    self._runs.pop(key)

    @property
    def tracked_run_count(self) -> int:
        """Number of active counters in local memory."""
        with self._lock:
            self._expire(time.monotonic())
            return len(self._runs)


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
            decision = policy.decide(spec=spec, args=copy.deepcopy(current_args), context=context)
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
