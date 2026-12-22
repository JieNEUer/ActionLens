"""Run-scoped monotone labels and optional host policy/inspection boundaries."""

from __future__ import annotations

import json
import threading
import time
from datetime import datetime, timezone
from enum import Enum
from typing import Literal, Protocol

from pydantic import BaseModel, Field

from .models import (
    DataFlowLabel,
    DelegationPrincipal,
    EgressScope,
    IntegrityLevel,
    RiskLevel,
    RunFlowState,
    ToolCallContext,
)
from .quota import scope_of


class EnforcementMode(str, Enum):
    ENFORCE = "enforce"
    SHADOW = "shadow"
    LOG_ONLY = "log_only"


class GovernanceProfile(str, Enum):
    LOCAL_DEV = "local_dev"
    PROD_READ_ONLY = "prod_read_only"
    PROD_MUTATION = "prod_mutation"


class ExternalPolicyVerdict(BaseModel):
    action: Literal["ALLOW", "DENY"]
    policy_bundle_version: str = Field(min_length=1)
    reason: str


class ExternalPolicyDecisionPoint(Protocol):
    def evaluate(
        self,
        *,
        principal: DelegationPrincipal | None,
        tool_name: str,
        arguments: dict,
        flow_state: RunFlowState,
        mode: EnforcementMode,
        timeout_ms: int,
    ) -> ExternalPolicyVerdict: ...


class InspectionVerdict(BaseModel):
    action: Literal["ALLOW", "BLOCK", "MASK"]
    replacement: str | None = None
    evidence_ref: str | None = None


class OutputInspector(Protocol):
    def inspect_sync(
        self, content_slice: str, *, label: DataFlowLabel
    ) -> InspectionVerdict: ...
    def enqueue_async_scan(
        self, artifact_id: str, *, context: ToolCallContext
    ) -> str: ...


class FlowStateStore(Protocol):
    def get_state(self, context: ToolCallContext) -> RunFlowState: ...
    def merge_label(
        self,
        context: ToolCallContext,
        label: DataFlowLabel,
        *,
        artifact_id: str | None = None,
        external: bool = False,
    ) -> RunFlowState: ...


class MemoryFlowStore:
    def __init__(self):
        self.lock = threading.RLock()
        self.states = {}

    def get_state(self, context):
        with self.lock:
            return self.states.get(scope_of(context), RunFlowState())

    def merge_label(self, context, label, *, artifact_id=None, external=False):
        with self.lock:
            state = self.get_state(context).join(label, artifact_id, external)
            self.states[scope_of(context)] = state
            return state


class PostgresFlowStore:
    def get_state(self, context):
        with self._connection() as conn:
            row = conn.execute(
                "SELECT state FROM actionlens_flow WHERE scope=%s",
                (json.dumps(scope_of(context)),),
            ).fetchone()
        return RunFlowState.model_validate(row["state"]) if row else RunFlowState()

    def merge_label(self, context, label, *, artifact_id=None, external=False):
        key = json.dumps(scope_of(context))
        with self._connection() as conn, conn.transaction():
            conn.execute(
                "INSERT INTO actionlens_flow VALUES(%s,'{}') ON CONFLICT DO NOTHING",
                (key,),
            )
            row = conn.execute(
                "SELECT state FROM actionlens_flow WHERE scope=%s FOR UPDATE", (key,)
            ).fetchone()
            state = RunFlowState.model_validate(row["state"]).join(
                label, artifact_id, external
            )
            conn.execute(
                "UPDATE actionlens_flow SET state=%s WHERE scope=%s",
                (self._json_adapter(state.model_dump(mode="json")), key),
            )
            return state


def check_baseline(lens, spec, ctx):
    principal = ctx.principal
    high = spec.risk in (RiskLevel.MUTATION, RiskLevel.DESTRUCTIVE)
    if lens.profile == GovernanceProfile.PROD_READ_ONLY and spec.risk != RiskLevel.READ:
        return "ReadOnlyProfile"
    if (
        lens.profile == GovernanceProfile.PROD_MUTATION
        and high
        and (
            not principal
            or spec.idempotency.value == "OFF"
            or not spec.approval_required
        )
    ):
        return "MutationProfile"
    if (spec.audience or spec.required_scopes) and not principal:
        return "PrincipalRequired"
    if principal and (
        principal.expires_at <= datetime.now(timezone.utc)
        or len(principal.actor_chain) > principal.max_hops
        or not spec.required_scopes <= principal.granted_scopes
        or principal.audience != (spec.audience or ctx.project)
        or high
        and (
            not principal.issuer_verified
            or not lens.principal_verifier
            or not lens.principal_verifier(principal)
        )
    ):
        return "DelegationDenied"
    if spec.egress_scope == EgressScope.EXTERNAL:
        state = lens.flow_store.get_state(ctx).join(ctx.flow_label)
        if state.integrity == IntegrityLevel.UNTRUSTED and state.confidentiality:
            return "InformationFlowDenied"
    return None


def evaluate_pdp(runtime, ctx, args):
    lens = runtime.lens
    if lens.pdp is None:
        return True
    start = time.monotonic()
    mode = lens.enforcement_mode
    event = "policy.external"
    metadata = {"mode": mode.value}
    try:
        future = lens._submit_isolated(
            "pdp",
            4,
            lens.pdp.evaluate,
            principal=ctx.principal,
            tool_name=runtime.spec.name,
            arguments=runtime.redact(args, ctx),
            flow_state=lens.flow_store.get_state(ctx).join(ctx.flow_label),
            mode=mode,
            timeout_ms=lens.pdp_timeout_ms,
        )
        verdict = ExternalPolicyVerdict.model_validate(
            future.result(lens.pdp_timeout_ms / 1000)
        )
        metadata.update(verdict.model_dump())
        allowed = verdict.action == "ALLOW"
        if not allowed and mode != EnforcementMode.ENFORCE:
            event = "policy.shadow_would_deny"
            allowed = True
    except Exception as exc:
        event = "policy.unavailable"
        allowed = runtime.spec.risk == RiskLevel.READ and lens.pdp_read_fail_open
        metadata.update(error=type(exc).__name__, fail_open=allowed)
    metadata["latency_ms"] = (time.monotonic() - start) * 1000
    lens._emit(context=ctx, event_type=event, phase="PRE_FLIGHT", metadata=metadata)
    return allowed


def inspect_text(lens, text, label):
    if lens.output_inspector is None:
        return text
    verdict = InspectionVerdict.model_validate(
        lens.output_inspector.inspect_sync(text, label=label)
    )
    if verdict.action == "BLOCK":
        from .artifacts import ArtifactPolicyError

        raise ArtifactPolicyError("Output inspection blocked release")
    if verdict.action == "MASK":
        return verdict.replacement or "[REDACTED]"
    return text
