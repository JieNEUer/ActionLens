"""Scope-serialized accounting. Only committed usage advances the idle clock."""

from __future__ import annotations

import json
import math
import threading
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Protocol
from uuid import uuid4

Scope = tuple[str, str, str | None, str]


class QuotaExceeded(RuntimeError):
    pass


@dataclass(frozen=True)
class QuotaReservation:
    scope: Scope
    budget_id: str
    reservation_id: str


class UnifiedQuotaStore(Protocol):
    def reserve(self, scope: Scope, **kwargs) -> QuotaReservation: ...
    def extend(
        self, reservation: QuotaReservation, *, bytes_delta: int = 0
    ) -> None: ...
    def commit(
        self,
        reservation: QuotaReservation,
        *,
        actual_bytes: int | None = None,
        actual_cost_micros: int | None = None,
    ) -> None: ...
    def release(self, reservation: QuotaReservation, *, reason: str) -> None: ...
    def hold_ttl(
        self, scope: Scope, *, budget_id: str, hold_id: str, until: datetime | None
    ) -> None: ...
    def release_hold(self, scope: Scope, *, budget_id: str, hold_id: str) -> None: ...


def scope_of(ctx):
    return (ctx.project, ctx.environment, ctx.tenant_id, ctx.run_id)


def _fresh():
    return dict(calls=0, tools={}, cost=0, size=0, active={}, holds={}, expiry=0)


def _expire(state, now):
    for key, item in list(state["active"].items()):
        if item["until"] <= now:
            del state["active"][key]
    for key, until in list(state["holds"].items()):
        if until is not None and until <= now:
            del state["holds"][key]
            if not state["holds"]:
                state["expiry"] = max(
                    state["expiry"], until + state.pop("remaining", 0)
                )
    return not state["active"] and not state["holds"] and state["expiry"] <= now


def _check(state, item):
    active = list(state["active"].values())
    tool = item["tool"]
    limits = item["limits"]
    for kind, used in (
        ("run", state["calls"] + sum(i["calls"] for i in active)),
        (
            "tool_run",
            state["tools"].get(tool, 0)
            + sum(i["calls"] for i in active if i["tool"] == tool),
        ),
        ("cost", state["cost"] + sum(i["cost"] for i in active)),
        ("size", state["size"] + sum(i["size"] for i in active)),
        ("concurrency", sum(i["slot"] for i in active)),
    ):
        if limits[kind] is not None and used > limits[kind]:
            raise QuotaExceeded(kind)


class QuotaOperations:
    def reserve(
        self,
        scope,
        *,
        budget_id="default",
        tool="",
        calls=0,
        bytes_delta=0,
        cost_micros=0,
        concurrency_slot=False,
        reservation_lease_sec=60.0,
        idle_ttl_sec=86400.0,
        max_calls=None,
        max_tool_calls=None,
        max_cost_micros=None,
        max_bytes=None,
        max_concurrency=None,
    ):
        if any(
            type(n) is not int or n < 0 for n in (calls, bytes_delta, cost_micros)
        ) or any(
            not math.isfinite(n) or n <= 0
            for n in (reservation_lease_sec, idle_ttl_sec)
        ):
            raise ValueError("invalid quota request")
        token = QuotaReservation(scope, budget_id, uuid4().hex)
        with self._edit(scope, budget_id) as (state, now):
            item = dict(
                tool=tool,
                calls=calls,
                size=bytes_delta,
                cost=cost_micros,
                slot=bool(concurrency_slot),
                until=now + reservation_lease_sec,
                lease=reservation_lease_sec,
                ttl=idle_ttl_sec,
                limits=dict(
                    run=max_calls,
                    tool_run=max_tool_calls,
                    cost=max_cost_micros,
                    size=max_bytes,
                    concurrency=max_concurrency,
                ),
            )
            state["active"][token.reservation_id] = item
            _check(state, item)
        return token

    def extend(self, reservation, *, bytes_delta=0):
        if type(bytes_delta) is not int or bytes_delta < 0:
            raise ValueError("invalid byte reservation")
        with self._edit(reservation.scope, reservation.budget_id) as (state, now):
            item = state["active"].get(reservation.reservation_id)
            if not item:
                raise QuotaExceeded("expired")
            item["size"] += bytes_delta
            _check(state, item)
            item["until"] = now + item["lease"]

    def commit(self, reservation, *, actual_bytes=None, actual_cost_micros=None):
        self._settle(
            self._edit(reservation.scope, reservation.budget_id),
            reservation,
            actual_bytes,
            actual_cost_micros,
        )

    def _settle(self, edit, reservation, actual_bytes, actual_cost_micros):
        with edit as (state, now):
            item = state["active"].pop(reservation.reservation_id, None)
            if not item:
                raise QuotaExceeded("expired")
            for name, actual in (("size", actual_bytes), ("cost", actual_cost_micros)):
                if actual is not None and (
                    type(actual) is not int or not 0 <= actual <= item[name]
                ):
                    raise QuotaExceeded(name)
                state[name] += item[name] if actual is None else actual
            state["calls"] += item["calls"]
            if item["calls"]:
                state["tools"][item["tool"]] = (
                    state["tools"].get(item["tool"], 0) + item["calls"]
                )
            state["expiry"] = now + item["ttl"]
            if state["holds"]:
                state["remaining"] = item["ttl"]

    def release(self, reservation, *, reason="cancelled"):
        with self._edit(reservation.scope, reservation.budget_id) as (state, _):
            state["active"].pop(reservation.reservation_id, None)

    def hold_ttl(self, scope, *, budget_id="default", hold_id, until):
        with self._edit(scope, budget_id) as (state, now):
            if not state["holds"]:
                state["remaining"] = max(0, state["expiry"] - now)
            state["holds"][hold_id] = (
                None
                if until is None
                else now + max(0, (until - datetime.now(timezone.utc)).total_seconds())
            )

    def release_hold(self, scope, *, budget_id="default", hold_id):
        with self._edit(scope, budget_id) as (state, now):
            if hold_id in state["holds"]:
                del state["holds"][hold_id]
                if not state["holds"]:
                    state["expiry"] = max(
                        state["expiry"], now + state.pop("remaining", 0)
                    )


class MemoryQuotaStore(QuotaOperations):
    def __init__(self, capacity, clock):
        self.capacity = capacity
        self.clock = clock
        self.lock = threading.RLock()
        self.states = {}

    def _prune(self, now):
        for key, value in list(self.states.items()):
            if _expire(value, now):
                del self.states[key]

    @contextmanager
    def _edit(self, scope, budget_id):
        import copy

        with self.lock:
            now = self.clock()
            key = (scope, budget_id)
            if key not in self.states and len(self.states) >= self.capacity:
                self._prune(now)
                if len(self.states) >= self.capacity:
                    raise QuotaExceeded("local_instance")
            state = copy.deepcopy(self.states.get(key, _fresh()))
            if _expire(state, now):
                state = _fresh()
            yield state, now
            if _expire(state, now):
                self.states.pop(key, None)
            else:
                self.states[key] = state

    def reset_budget(self, *, project, run_id, budget_id, context):
        with self.lock:
            for key in list(self.states):
                scope, bid = key
                if (
                    bid == budget_id
                    and scope[0] == project
                    and scope[-1] == run_id
                    and (
                        context is None
                        or scope[1:3] == (context.environment, context.tenant_id)
                    )
                ):
                    del self.states[key]

    @property
    def count(self):
        with self.lock:
            self._prune(self.clock())
            return len(self.states)


class PostgresQuotaStore(QuotaOperations):
    @contextmanager
    def _edit(self, scope, budget_id, *, connection=None):
        project, env, tenant, run = scope
        key = (budget_id, project, run, json.dumps([env, tenant]))
        where = " WHERE budget_id=%s AND project=%s AND run_id=%s AND scope=%s"
        with (
            (
                nullcontext(connection)
                if connection is not None
                else self._connection()
            ) as conn,
            conn.transaction(),
        ):
            # Ticket creation and first use of any budget in this run must serialize.
            conn.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(%s,1))",
                (json.dumps(scope),),
            )
            conn.execute(
                """INSERT INTO actionlens_call_budgets
                (budget_id,project,run_id,scope,calls,tools,expires_at)
                VALUES (%s,%s,%s,%s,0,'{}',to_timestamp(0)) ON CONFLICT DO NOTHING""",
                key,
            )
            row = conn.execute(
                "SELECT * FROM actionlens_call_budgets" + where + " FOR UPDATE", key
            ).fetchone()
            if not row:
                # An expiry sweep removed the previous idle row between statements.
                conn.execute(
                    """INSERT INTO actionlens_call_budgets
                    (budget_id,project,run_id,scope,calls,tools,expires_at)
                    VALUES (%s,%s,%s,%s,0,'{}',to_timestamp(0))""",
                    key,
                )
                row = conn.execute(
                    "SELECT * FROM actionlens_call_budgets" + where, key
                ).fetchone()
            now = (
                conn.execute("SELECT clock_timestamp() AS t")
                .fetchone()["t"]
                .timestamp()
            )
            state = {
                **_fresh(),
                **row["quota"],
                "calls": row["calls"],
                "tools": row["tools"],
                "expiry": row["expires_at"].timestamp(),
            }
            if _expire(state, now):
                state = _fresh()
                tickets = conn.execute(
                    """SELECT t.ticket_id,t.expires_at FROM actionlens_governance_ledger l
                    JOIN actionlens_approval_tickets t USING(ticket_id)
                    WHERE l.status='APPROVAL_PENDING' AND l.project=%s AND l.environment=%s
                    AND l.tenant_id IS NOT DISTINCT FROM %s AND l.run_id=%s
                    AND (t.expires_at IS NULL OR t.expires_at>clock_timestamp())""",
                    scope,
                ).fetchall()
                state["holds"] = {
                    t["ticket_id"]: t["expires_at"].timestamp()
                    if t["expires_at"]
                    else None
                    for t in tickets
                }
            yield state, now
            if _expire(state, now):
                conn.execute("DELETE FROM actionlens_call_budgets" + where, key)
            else:
                calls, tools, expiry = (
                    state.pop("calls"),
                    state.pop("tools"),
                    state.pop("expiry"),
                )
                conn.execute(
                    """UPDATE actionlens_call_budgets SET calls=%s,tools=%s,expires_at=to_timestamp(%s),quota=%s"""
                    + where,
                    (
                        calls,
                        self._json_adapter(tools),
                        expiry,
                        self._json_adapter(state),
                        *key,
                    ),
                )

    def cleanup_quotas(self, limit=100):
        if limit <= 0:
            raise ValueError("invalid cleanup limit")
        with self._connection() as conn, conn.transaction():
            return conn.execute(
                """DELETE FROM actionlens_call_budgets WHERE ctid IN
                (SELECT ctid FROM actionlens_call_budgets WHERE expires_at<=now()
                 AND NOT EXISTS(SELECT FROM jsonb_each(quota->'active') i
                    WHERE (i.value->>'until')::float8>extract(epoch from now()))
                 AND NOT EXISTS(SELECT FROM jsonb_each_text(quota->'holds') h
                    WHERE h.value IS NULL OR h.value::float8+COALESCE((quota->>'remaining')::float8,0)>extract(epoch from now()))
                 ORDER BY expires_at LIMIT %s FOR UPDATE SKIP LOCKED)""",
                (limit,),
            ).rowcount
