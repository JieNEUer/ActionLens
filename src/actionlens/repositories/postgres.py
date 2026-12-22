from __future__ import annotations

import json
import threading
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import Any, Literal
from uuid import uuid4

from actionlens.artifacts.catalog import CATALOG_SQL
from actionlens.leases import Lease
from actionlens.ledger.memory import LedgerRecord
from actionlens.models import ApprovalTicket, OutboxRecord, RiskLevel, TrajectoryEvent
from actionlens.outbox import destinations
from actionlens.quota import PostgresQuotaStore
from actionlens.repository import BeginKind, StaleFenceError, approval_expiry_event
from actionlens.security import PostgresFlowStore

POSTGRES_MIGRATION_SQL = (
    CATALOG_SQL
    + """
CREATE TABLE IF NOT EXISTS actionlens_schema_migrations (
  version integer PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS actionlens_call_budgets (
  budget_id text NOT NULL, project text NOT NULL, run_id text NOT NULL, scope text NOT NULL,
  calls bigint NOT NULL, tools jsonb NOT NULL, expires_at timestamptz NOT NULL,
  PRIMARY KEY(budget_id, project, run_id, scope)
);
ALTER TABLE actionlens_call_budgets ADD COLUMN IF NOT EXISTS quota jsonb NOT NULL DEFAULT '{}';
CREATE TABLE IF NOT EXISTS actionlens_flow(scope text PRIMARY KEY, state jsonb NOT NULL);
CREATE INDEX IF NOT EXISTS idx_al_budget_expiry ON actionlens_call_budgets(expires_at);
CREATE TABLE IF NOT EXISTS actionlens_governance_ledger (
  key text PRIMARY KEY, project text NOT NULL, environment text NOT NULL, tenant_id text,
  session_id text NOT NULL, run_id text NOT NULL, tool_name text NOT NULL, call_id text NOT NULL,
  status text NOT NULL, hit_count bigint NOT NULL DEFAULT 0, output_json jsonb, ticket_id text,
  args_hash text NOT NULL, tool_schema_hash text NOT NULL, owner_id text,
  lease_expires_at timestamptz, heartbeat_at timestamptz, attempt integer NOT NULL DEFAULT 0,
  fencing_token bigint NOT NULL DEFAULT 0, last_error text,
  created_at timestamptz NOT NULL, updated_at timestamptz NOT NULL
);
ALTER TABLE actionlens_governance_ledger ADD COLUMN IF NOT EXISTS principal jsonb;
CREATE INDEX IF NOT EXISTS idx_al_gov_status ON actionlens_governance_ledger(status);
CREATE INDEX IF NOT EXISTS idx_al_pending_scope ON actionlens_governance_ledger(project,environment,run_id)
  WHERE status='APPROVAL_PENDING';
CREATE INDEX IF NOT EXISTS idx_al_gov_ticket ON actionlens_governance_ledger(ticket_id)
  WHERE ticket_id IS NOT NULL;
CREATE TABLE IF NOT EXISTS actionlens_approval_tickets (
  ticket_id text PRIMARY KEY, idempotency_key text, call_id text NOT NULL, tool_name text NOT NULL,
  safe_args_json jsonb NOT NULL, risk text NOT NULL, reason text NOT NULL, status text NOT NULL,
  approved_by text, decision_note text, modified_args_json jsonb, requested_at timestamptz NOT NULL,
  approved_at timestamptz, expires_at timestamptz, metadata_json jsonb NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_al_ticket_queue ON actionlens_approval_tickets(status,requested_at,ticket_id);
CREATE INDEX IF NOT EXISTS idx_al_ticket_page ON actionlens_approval_tickets(requested_at,ticket_id);
CREATE INDEX IF NOT EXISTS idx_al_ticket_expiry ON actionlens_approval_tickets(expires_at)
  WHERE status IN ('PENDING','APPROVED') AND expires_at IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_al_ticket_active_key ON actionlens_approval_tickets(idempotency_key)
  WHERE status IN ('PENDING','APPROVED');
CREATE TABLE IF NOT EXISTS actionlens_outbox (
  delivery_id text PRIMARY KEY, event_id text NOT NULL UNIQUE, event_json jsonb NOT NULL,
  attempt integer NOT NULL DEFAULT 0, next_retry_at timestamptz NOT NULL, last_error text,
  delivered_at timestamptz, claimed_by text, claim_expires_at timestamptz, dead_letter_at timestamptz,
  terminated_at timestamptz, created_at timestamptz NOT NULL
);
ALTER TABLE actionlens_outbox ADD COLUMN IF NOT EXISTS destination_id text NOT NULL DEFAULT 'default';
ALTER TABLE actionlens_outbox ADD COLUMN IF NOT EXISTS partition_key text;
ALTER TABLE actionlens_outbox ADD COLUMN IF NOT EXISTS dead_letter_at timestamptz;
ALTER TABLE actionlens_outbox ADD COLUMN IF NOT EXISTS terminated_at timestamptz;
-- v1.1 created this broad index. The claim query has stricter terminal-state
-- predicates, so the partial index below is smaller and is the intended plan.
DROP INDEX IF EXISTS idx_al_outbox_ready;
CREATE INDEX IF NOT EXISTS idx_al_order_partition ON actionlens_outbox(destination_id,partition_key,created_at,delivery_id)
  WHERE partition_key IS NOT NULL AND delivered_at IS NULL AND dead_letter_at IS NULL AND terminated_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_al_outbox_exceptions ON actionlens_outbox(terminated_at,dead_letter_at)
  WHERE delivered_at IS NULL AND (terminated_at IS NOT NULL OR dead_letter_at IS NOT NULL);
CREATE INDEX IF NOT EXISTS idx_al_claimed ON actionlens_outbox(claimed_by) WHERE claimed_by IS NOT NULL;
CREATE TABLE IF NOT EXISTS actionlens_delivery_counts(bucket integer PRIMARY KEY,n bigint NOT NULL);
INSERT INTO actionlens_delivery_counts SELECT hashtext(delivery_id)&63,count(*) FROM actionlens_outbox
 WHERE delivered_at IS NOT NULL AND NOT EXISTS (SELECT 1 FROM actionlens_schema_migrations WHERE version=12)
 GROUP BY 1 ON CONFLICT DO NOTHING;
CREATE OR REPLACE FUNCTION actionlens_delivery_delta() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE delta int := 0;
BEGIN
 IF TG_OP <> 'INSERT' AND OLD.delivered_at IS NOT NULL THEN delta:=delta-1; END IF;
 IF TG_OP <> 'DELETE' AND NEW.delivered_at IS NOT NULL THEN delta:=delta+1; END IF;
 IF delta<>0 THEN
 INSERT INTO actionlens_delivery_counts VALUES(hashtext(COALESCE(NEW.delivery_id,OLD.delivery_id))&63,delta)
 ON CONFLICT(bucket) DO UPDATE SET n=actionlens_delivery_counts.n+excluded.n;
 END IF;
 RETURN NULL;
END $$;
CREATE OR REPLACE TRIGGER actionlens_delivery_change AFTER INSERT OR UPDATE OF delivered_at OR DELETE ON actionlens_outbox
 FOR EACH ROW EXECUTE FUNCTION actionlens_delivery_delta();
CREATE INDEX IF NOT EXISTS idx_al_outbox_claim_v11
  ON actionlens_outbox(next_retry_at,created_at)
  WHERE delivered_at IS NULL AND dead_letter_at IS NULL AND terminated_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_al_outbox_retention_v11 ON actionlens_outbox(delivered_at)
  WHERE delivered_at IS NOT NULL;
INSERT INTO actionlens_schema_migrations(version) VALUES (5) ON CONFLICT(version) DO NOTHING;
INSERT INTO actionlens_schema_migrations(version) VALUES (10) ON CONFLICT(version) DO NOTHING;
INSERT INTO actionlens_schema_migrations(version) VALUES (11) ON CONFLICT(version) DO NOTHING;
INSERT INTO actionlens_schema_migrations(version) VALUES (12) ON CONFLICT(version) DO NOTHING;
"""
)

LATEST_SCHEMA_VERSION = 12
MIN_COMPATIBLE_SCHEMA_VERSION = 12
MIGRATION_LOCK_ID = 0x4143544C454E53


class SchemaCompatibilityError(RuntimeError):
    """The database schema is outside this client's compatibility window."""


def _now() -> datetime:
    return datetime.now(timezone.utc)


class PostgresGovernanceRepository(PostgresQuotaStore, PostgresFlowStore):
    """PostgreSQL repository; all governance transitions and outbox writes are atomic."""

    def __init__(
        self, dsn: str, *, connect: Any | None = None, pool: Any | None = None,
        auto_migrate: bool = False, min_pool_size: int = 1, max_pool_size: int = 10,
        pool_timeout: float = 30.0, max_idle_seconds: float = 300.0,
        statement_timeout_ms: int = 30_000, lock_timeout_ms: int = 5_000,
        transaction_timeout_ms: int = 60_000, verify_schema: bool = True,
    ):
        if min_pool_size < 0 or max_pool_size < 1 or min_pool_size > max_pool_size:
            raise ValueError("invalid PostgreSQL pool size")
        if min(pool_timeout, max_idle_seconds) <= 0:
            raise ValueError("pool_timeout and max_idle_seconds must be positive")
        if min(statement_timeout_ms, lock_timeout_ms, transaction_timeout_ms) <= 0:
            raise ValueError("PostgreSQL timeouts must be positive")
        self.dsn = dsn
        self._json_adapter = lambda value: value
        self._pool = pool
        self._owns_pool = False
        self._pool_started = False
        self._pool_start_lock = threading.Lock()
        if connect is None:
            if self._pool is None:
                try:
                    from psycopg.rows import dict_row
                    from psycopg.types.json import Jsonb
                    from psycopg_pool import ConnectionPool
                except ImportError as exc:
                    raise ImportError(
                        "PostgreSQL pooling requires psycopg-pool; install ActionLens "
                        "with the 'postgres' extra"
                    ) from exc
                options = " ".join((
                    f"-c statement_timeout={statement_timeout_ms}",
                    f"-c lock_timeout={lock_timeout_ms}",
                ))

                def configure(conn: Any) -> None:
                    # Unsupported startup GUCs reject the connection before
                    # libpq can report the server version. Return an idle session.
                    if conn.info.server_version >= 170000:
                        with conn.transaction():
                            conn.execute(
                                "SELECT set_config('transaction_timeout', %s, false)",
                                (f"{transaction_timeout_ms}ms",),
                            )

                self._pool = ConnectionPool(
                    configure=configure,
                    conninfo=dsn, min_size=min_pool_size, max_size=max_pool_size,
                    timeout=pool_timeout, max_idle=max_idle_seconds,
                    kwargs={"row_factory": dict_row, "application_name": "actionlens",
                            "options": options}, open=False,
                )
                self._owns_pool = True
                self._json_adapter = Jsonb
            else:
                # A caller-owned pool may be a lightweight contract-test
                # double. Use Jsonb when psycopg is available, but do not turn
                # a dependency-injected pool into an optional-dependency import.
                try:
                    from psycopg.types.json import Jsonb
                except ImportError:
                    pass
                else:
                    self._json_adapter = Jsonb
        self._connect_factory = connect
        try:
            if auto_migrate:
                self.migrate()
            elif verify_schema and (connect is None or pool is not None):
                self.verify_schema()
        except Exception:
            self.close()
            raise
        self.ledger = _LedgerView(self)
        self.tickets = _TicketView(self)

    @contextmanager
    def _connection(self):
        if self._pool is not None:
            self._open_owned_pool()
            with self._pool.connection() as conn:
                yield conn
            return
        if self._connect_factory is None:
            raise RuntimeError("PostgreSQL repository has no connection source")
        conn = self._connect_factory(self.dsn)
        try:
            yield conn
        finally:
            conn.close()

    def _open_owned_pool(self) -> None:
        if not self._owns_pool or self._pool_started:
            return
        with self._pool_start_lock:
            if self._pool_started:
                return
            self._pool.open(wait=True)
            self._pool_started = True

    def migrate(self) -> None:
        with self._connection() as conn, conn.transaction():
            conn.execute("SELECT pg_advisory_xact_lock(%s)", (MIGRATION_LOCK_ID,))
            conn.execute(POSTGRES_MIGRATION_SQL)

    def schema_status(self) -> dict[str, int | bool]:
        with self._connection() as conn:
            exists = conn.execute(
                "SELECT to_regclass('public.actionlens_schema_migrations') AS name"
            ).fetchone()
            if not exists or not exists.get("name"):
                current = 0
            else:
                row = conn.execute(
                    "SELECT COALESCE(MAX(version), 0) AS version "
                    "FROM actionlens_schema_migrations"
                ).fetchone()
                current = int(row["version"])
        return {
            "current": current,
            "minimum_compatible": MIN_COMPATIBLE_SCHEMA_VERSION,
            "latest": LATEST_SCHEMA_VERSION,
            "compatible": MIN_COMPATIBLE_SCHEMA_VERSION <= current <= LATEST_SCHEMA_VERSION,
        }

    def verify_schema(self) -> dict[str, int | bool]:
        status = self.schema_status()
        if not status["compatible"]:
            raise SchemaCompatibilityError(
                f"ActionLens PostgreSQL schema {status['current']} is outside supported "
                f"range {status['minimum_compatible']}..{status['latest']}; "
                "run 'actionlens migrate'"
            )
        return status

    def pool_stats(self) -> dict[str, int | float]:
        if self._pool is None:
            return {"pooled": 0}
        get_stats = getattr(self._pool, "get_stats", None)
        stats = dict(get_stats() if get_stats is not None else {})
        stats["pooled"] = 1
        return stats

    def close(self) -> None:
        if self._owns_pool and self._pool is not None:
            self._pool.close()
            self._owns_pool = False
            self._pool_started = False

    def __enter__(self) -> PostgresGovernanceRepository:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def charge_call(
        self, scope: tuple[str, str, str | None, str], tool: str, *,
        budget_id: str, idle_ttl_sec: float,
    ) -> tuple[int, int]:
        project, environment, tenant, run_id = scope
        ttl = timedelta(seconds=idle_ttl_sec)
        if ttl <= timedelta(0):
            raise ValueError("budget TTL must be positive")
        with self._connection() as conn, conn.transaction():
            # Use one DB clock and one upsert for both counters. Expiry is
            # evaluated after any wait for another replica's row lock.
            row = conn.execute(
                """INSERT INTO actionlens_call_budgets AS b
                   (budget_id,project,run_id,scope,calls,tools,expires_at)
                   VALUES (%s,%s,%s,%s,1,jsonb_build_object(%s::text,1),clock_timestamp()+%s)
                   ON CONFLICT (budget_id,project,run_id,scope) DO UPDATE SET
                   (calls,tools,expires_at) = (
                     SELECT CASE WHEN expired THEN 1 ELSE b.calls+1 END,
                            CASE WHEN expired THEN excluded.tools ELSE
                              b.tools || jsonb_build_object(%s::text,
                                COALESCE((b.tools->>%s::text)::bigint,0)+1) END,
                            clock_timestamp()+%s
                     FROM (SELECT b.expires_at <= clock_timestamp() AS expired) state
                   )
                   RETURNING calls, (tools->>%s::text)::bigint AS tool_calls""",
                (budget_id, project, run_id, json.dumps([environment, tenant]), tool, ttl,
                 tool, tool, ttl, tool),
            ).fetchone()
            return row["calls"], row["tool_calls"]

    def reset_budget(self, *, project: str, run_id: str, budget_id: str, context: Any) -> None:
        query = "DELETE FROM actionlens_call_budgets WHERE budget_id=%s AND project=%s AND run_id=%s"
        params = [budget_id, project, run_id]
        if context is not None:
            query += " AND scope=%s"
            params.append(json.dumps([context.environment, context.tenant_id]))
        with self._connection() as conn, conn.transaction():
            conn.execute(query, params)

    def begin(
        self, key: str, *, call_id: str, context: Any, spec: Any, args_hash: str,
        tool_schema_hash: str, owner_id: str, lease_seconds: float,
    ) -> tuple[BeginKind, LedgerRecord]:
        fields = _context_fields(context, spec)
        with self._connection() as conn, conn.transaction():
            conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (key,))
            now = _now()
            lease = now + timedelta(seconds=lease_seconds)
            row = conn.execute(
                """INSERT INTO actionlens_governance_ledger
                   (key,project,environment,tenant_id,session_id,run_id,tool_name,call_id,status,
                    args_hash,tool_schema_hash,owner_id,lease_expires_at,heartbeat_at,attempt,fencing_token,created_at,updated_at)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,'EXECUTING',%s,%s,%s,%s,%s,1,1,%s,%s)
                   ON CONFLICT(key) DO NOTHING RETURNING *""",
                (key, *fields, call_id, args_hash, tool_schema_hash, owner_id, lease, now, now, now),
            ).fetchone()
            if row is not None:
                if getattr(context, "principal", None):
                    conn.execute(
                        "UPDATE actionlens_governance_ledger SET principal=%s WHERE key=%s",
                        (
                            self._json_adapter(
                                context.principal.model_dump(mode="json")
                            ),
                            key,
                        ),
                    )
                now = _now()
                row = conn.execute(
                    "UPDATE actionlens_governance_ledger SET heartbeat_at=%s,lease_expires_at=%s,updated_at=%s WHERE key=%s RETURNING *",
                    (now, now + timedelta(seconds=lease_seconds), now, key),
                ).fetchone()
                return "created", _ledger(row)
            row = conn.execute("SELECT * FROM actionlens_governance_ledger WHERE key=%s FOR UPDATE", (key,)).fetchone()
            now = _now()
            lease = now + timedelta(seconds=lease_seconds)
            record = _ledger(row)
            if (
                record.args_hash != args_hash
                or record.tool_schema_hash != tool_schema_hash
                or _record_scope(record) != fields[:3]
                    or record.tool_name != fields[-1]
            ):
                conn.execute("UPDATE actionlens_governance_ledger SET hit_count=hit_count+1,updated_at=%s WHERE key=%s", (now, key))
                return "conflict", record
            if record.ticket_id and record.status in {"APPROVED", "FAILED_RETRYABLE", "FAILED"}:
                ticket = _ticket(row) if (row := conn.execute("SELECT * FROM actionlens_approval_tickets WHERE ticket_id=%s FOR UPDATE", (record.ticket_id,)).fetchone()) else None
                now = _now()
                lease = now + timedelta(seconds=lease_seconds)
                if ticket and (ticket.status != "APPROVED" or (ticket.expires_at and ticket.expires_at <= now)):
                    self._expire_ticket_conn(conn, ticket, record)
                    return "hit", _ledger(conn.execute("SELECT * FROM actionlens_governance_ledger WHERE key=%s", (key,)).fetchone())
            expired = record.lease_expires_at is not None and record.lease_expires_at <= now
            reacquire = record.status in {"APPROVED", "FAILED_RETRYABLE", "FAILED"}
            if record.status in {"EXECUTING", "PENDING"} and expired:
                if not bool(getattr(spec, "fencing_supported", False)):
                    row = conn.execute("UPDATE actionlens_governance_ledger SET status='UNCERTAIN',hit_count=hit_count+1,updated_at=%s WHERE key=%s RETURNING *", (now, key)).fetchone()
                    from actionlens.repository import uncertain_event

                    self._outbox(conn, uncertain_event(record))
                    return "uncertain", _ledger(row)
                reacquire = True
            if reacquire:
                row = conn.execute(
                    """UPDATE actionlens_governance_ledger SET status='EXECUTING',call_id=%s,owner_id=%s,
                       lease_expires_at=%s,heartbeat_at=%s,attempt=attempt+1,fencing_token=fencing_token+1,
                       hit_count=hit_count+1,updated_at=%s WHERE key=%s RETURNING *""",
                    (call_id, owner_id, lease, now, now, key),
                ).fetchone()
                return "created", _ledger(row)
            row = conn.execute("UPDATE actionlens_governance_ledger SET hit_count=hit_count+1,updated_at=%s WHERE key=%s RETURNING *", (now, key)).fetchone()
            updated = _ledger(row)
            return ("uncertain" if updated.status == "UNCERTAIN" else "hit"), updated

    def heartbeat(self, key: str, *, owner_id: str, fencing_token: int, lease_seconds: float) -> bool:
        lease = Lease(key, owner_id, fencing_token, lease_seconds)
        return lease in self.heartbeat_many([lease])

    def heartbeat_many(self, leases: list[Lease]) -> set[Lease]:
        if not leases:
            return set()
        with self._connection() as conn, conn.transaction():
            # Keep lock contention inside the renewal safety window.
            conn.execute(
                "SELECT set_config('lock_timeout',%s,true)",
                (
                    f"{max(1, min(250, int(min(x.lease_seconds for x in leases) * 100)))}ms",
                ),
            )
            rows = conn.execute(
                """WITH requests AS (
                     SELECT * FROM unnest(%s::text[], %s::text[], %s::bigint[], %s::float8[])
                     AS r(key, owner_id, fencing_token, seconds)
                   ), owned AS MATERIALIZED (
                     SELECT l.key, r.seconds FROM actionlens_governance_ledger l
                     JOIN requests r ON l.key=r.key
                     WHERE l.status='EXECUTING' AND l.owner_id=r.owner_id
                       AND l.fencing_token=r.fencing_token AND l.lease_expires_at>clock_timestamp()
                     ORDER BY l.key FOR UPDATE OF l
                   )
                   UPDATE actionlens_governance_ledger l
                   SET heartbeat_at=clock_timestamp(), updated_at=clock_timestamp(),
                       lease_expires_at=clock_timestamp() + r.seconds * interval '1 second'
                   FROM owned r WHERE l.key=r.key
                   RETURNING l.key, l.owner_id, l.fencing_token""",
                tuple(list(column) for column in zip(*leases, strict=True)),
            ).fetchall()
        renewed = {(row["key"], row["owner_id"], row["fencing_token"]) for row in rows}
        return {lease for lease in leases if lease[:3] in renewed}

    def _ticket_hold(self, conn, record, ticket, *, release=False):
        # All budgets in the same run, including the artifact budget. Lock in
        # a stable order and freeze the remaining idle time in this transaction.
        scope = (record.project, record.environment, record.tenant_id, record.run_id)
        conn.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s,1))", (json.dumps(scope),)
        )
        rows = conn.execute(
            """SELECT budget_id,quota,expires_at FROM actionlens_call_budgets
             WHERE project=%s AND run_id=%s AND scope=%s ORDER BY budget_id FOR UPDATE""",
            (
                record.project,
                record.run_id,
                json.dumps([record.environment, record.tenant_id]),
            ),
        ).fetchall()
        now = conn.execute("SELECT clock_timestamp() AS t").fetchone()["t"]
        for row in rows:
            state = row["quota"]
            holds = state.setdefault("holds", {})
            expiry = row["expires_at"]
            if release:
                if ticket.ticket_id not in holds:
                    continue
                del holds[ticket.ticket_id]
                if not holds:
                    expiry = max(
                        expiry, now + timedelta(seconds=state.pop("remaining", 0))
                    )
            else:
                if not holds and expiry <= now and not state.get("active"):
                    continue
                if not holds:
                    state["remaining"] = max(0, (expiry - now).total_seconds())
                holds[ticket.ticket_id] = (
                    ticket.expires_at.timestamp() if ticket.expires_at else None
                )
            conn.execute(
                """UPDATE actionlens_call_budgets SET quota=%s,expires_at=%s
                WHERE budget_id=%s AND project=%s AND run_id=%s AND scope=%s""",
                (
                    self._json_adapter(state),
                    expiry,
                    row["budget_id"],
                    record.project,
                    record.run_id,
                    json.dumps([record.environment, record.tenant_id]),
                ),
            )

    def create_approval(
        self, key: str, *, ticket: ApprovalTicket, context: Any, spec: Any,
        args_hash: str, tool_schema_hash: str, event: TrajectoryEvent,
    ) -> tuple[ApprovalTicket, LedgerRecord, bool]:
        with self._connection() as conn, conn.transaction():
            conn.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (key,)
            )
            now = _now()
            row = conn.execute("SELECT * FROM actionlens_governance_ledger WHERE key=%s FOR UPDATE", (key,)).fetchone()
            if row is not None:
                record = _ledger(row)
                fields = _context_fields(context, spec)
                if (
                    record.args_hash != args_hash
                    or record.tool_schema_hash != tool_schema_hash
                    or _record_scope(record) != fields[:3]
                or record.tool_name != fields[-1]
                ):
                    return ticket, record, False
                if record.ticket_id:
                    stored = conn.execute("SELECT * FROM actionlens_approval_tickets WHERE ticket_id=%s", (record.ticket_id,)).fetchone()
                    return _ticket(stored), record, False
                return ticket, record, False
            fields = _context_fields(context, spec)
            conn.execute(
                """INSERT INTO actionlens_governance_ledger
                   (key,project,environment,tenant_id,session_id,run_id,tool_name,call_id,status,ticket_id,
                    args_hash,tool_schema_hash,created_at,updated_at) VALUES
                   (%s,%s,%s,%s,%s,%s,%s,%s,'APPROVAL_PENDING',%s,%s,%s,%s,%s)""",
                (key, *fields, ticket.call_id, ticket.ticket_id, args_hash, tool_schema_hash, now, now),
            )
            conn.execute(
                """INSERT INTO actionlens_approval_tickets
                   (ticket_id,idempotency_key,call_id,tool_name,safe_args_json,risk,reason,status,requested_at,expires_at,metadata_json)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                (ticket.ticket_id,ticket.idempotency_key,ticket.call_id,ticket.tool_name,self._json_adapter(ticket.safe_args),
                 ticket.risk.value,ticket.reason,ticket.status,ticket.requested_at,ticket.expires_at,self._json_adapter(ticket.metadata)),
            )
            if getattr(context, "principal", None):
                conn.execute(
                    "UPDATE actionlens_governance_ledger SET principal=%s WHERE key=%s",
                    (
                        self._json_adapter(context.principal.model_dump(mode="json")),
                        key,
                    ),
                )
            self._outbox(conn, event)
            row = conn.execute(
                "SELECT * FROM actionlens_governance_ledger WHERE key=%s", (key,)
            ).fetchone()
            self._ticket_hold(conn, _ledger(row), ticket)
            return ticket, _ledger(row), True

    def decide_approval(
        self, ticket_id: str, *, status: Literal["APPROVED", "DENIED"], approved_by: str | None,
        decision_note: str | None, modified_args: dict[str, Any] | None, event: TrajectoryEvent,
    ) -> ApprovalTicket | None:
        with self._connection() as conn, conn.transaction():
            # All approval paths acquire the ledger before the ticket, just
            # like begin/expiry, so decision and dispatch cannot deadlock.
            ledger_row = conn.execute("SELECT * FROM actionlens_governance_ledger WHERE ticket_id=%s FOR UPDATE", (ticket_id,)).fetchone()
            row = conn.execute("SELECT * FROM actionlens_approval_tickets WHERE ticket_id=%s FOR UPDATE", (ticket_id,)).fetchone()
            now = _now()
            if row is None:
                return None
            current = _ticket(row)
            if current.status != "PENDING":
                return None
            if current.expires_at and current.expires_at <= now:
                self._expire_ticket_conn(conn, current, _ledger(ledger_row) if ledger_row else None)
                return None
            row = conn.execute(
                """UPDATE actionlens_approval_tickets SET status=%s,approved_by=%s,decision_note=%s,
                   modified_args_json=%s,approved_at=%s WHERE ticket_id=%s RETURNING *""",
                (status, approved_by, decision_note, self._json_adapter(modified_args) if modified_args is not None else None,
                 now if status == "APPROVED" else None, ticket_id),
            ).fetchone()
            conn.execute("UPDATE actionlens_governance_ledger SET status=%s,updated_at=%s WHERE ticket_id=%s AND status='APPROVAL_PENDING'", (status, now, ticket_id))
            if ledger_row:
                self._ticket_hold(conn, _ledger(ledger_row), current, release=True)
            self._outbox(conn, event)
            return _ticket(row)

    def finish(
        self, key: str, *, owner_id: str, fencing_token: int,
        status: Literal["SUCCEEDED", "FAILED_RETRYABLE", "FAILED_TERMINAL", "UNCERTAIN"],
        output: dict[str, Any] | None, error: str | None, event: TrajectoryEvent,
    ) -> LedgerRecord:
        with self._connection() as conn, conn.transaction():
            row = conn.execute(
                """UPDATE actionlens_governance_ledger SET status=%s,output_json=%s,last_error=%s,
                   lease_expires_at=NULL,updated_at=%s WHERE key=%s AND status='EXECUTING'
                   AND owner_id=%s AND fencing_token=%s RETURNING *""",
                (status, self._json_adapter(output) if output is not None else None, error, _now(), key, owner_id, fencing_token),
            ).fetchone()
            if row is None:
                raise StaleFenceError(f"stale fencing token for idempotency key {key!r}")
            self._outbox(conn, event)
            return _ledger(row)

    def set_ledger_status(
        self, key: str, *, status: Literal["FAILED_TERMINAL", "DENIED", "EXPIRED", "UNCERTAIN"],
        error: str | None, event: TrajectoryEvent,
    ) -> LedgerRecord | None:
        with self._connection() as conn, conn.transaction():
            row = conn.execute(
                """UPDATE actionlens_governance_ledger SET status=%s,last_error=%s,lease_expires_at=NULL,updated_at=%s
                   WHERE key=%s AND status NOT IN ('SUCCEEDED','DENIED','EXPIRED','FAILED_TERMINAL') RETURNING *""",
                (status,error,_now(),key),
            ).fetchone()
            if row is None:
                row=conn.execute("SELECT * FROM actionlens_governance_ledger WHERE key=%s",(key,)).fetchone()
                return _ledger(row) if row else None
            self._outbox(conn,event)
            return _ledger(row)

    def get_ledger(self, key: str) -> LedgerRecord | None:
        with self._connection() as conn:
            row = conn.execute("SELECT * FROM actionlens_governance_ledger WHERE key=%s", (key,)).fetchone()
            return _ledger(row) if row else None

    def list_ledger(self) -> list[LedgerRecord]:
        with self._connection() as conn:
            return [_ledger(row) for row in conn.execute("SELECT * FROM actionlens_governance_ledger ORDER BY created_at,key").fetchall()]

    def get_ticket(self, ticket_id: str) -> ApprovalTicket | None:
        with self._connection() as conn, conn.transaction():
            ticket = _ticket(row) if (row := conn.execute("SELECT * FROM actionlens_approval_tickets WHERE ticket_id=%s", (ticket_id,)).fetchone()) else None
        if ticket and ticket.status in {"PENDING", "APPROVED"} and ticket.expires_at and ticket.expires_at <= _now():
            return self.expire_ticket(ticket_id)
        return ticket

    def list_tickets(
        self, *, status: str | None = None, limit: int | None = None, offset: int = 0,
    ) -> list[ApprovalTicket]:
        if (limit is not None and limit <= 0) or offset < 0:
            raise ValueError("limit must be positive and offset non-negative")
        with self._connection() as conn, conn.transaction():
            query = "SELECT * FROM actionlens_approval_tickets"
            params: list[Any] = []
            if status is not None:
                query += " WHERE status=%s"
                params.append(status)
            query += " ORDER BY requested_at,ticket_id LIMIT %s OFFSET %s"
            rows = conn.execute(query, (*params, limit, offset)).fetchall()
            return [_ticket(row) for row in rows]

    def expire_due_tickets(self, limit=100):
        if limit <= 0:
            raise ValueError("limit must be positive")
        with self._connection() as conn, conn.transaction():
            # Like decide_approval, lock
            # ledgers first. Never expire an already executing/finished ticket.
            now = conn.execute("SELECT clock_timestamp() AS cutoff").fetchone()["cutoff"]
            due = conn.execute(
                """SELECT l.* FROM actionlens_approval_tickets t
                   JOIN actionlens_governance_ledger l ON l.ticket_id=t.ticket_id
                   WHERE t.status IN ('PENDING','APPROVED') AND t.expires_at <= %s
                     AND l.status IN ('APPROVAL_PENDING','APPROVED','FAILED_RETRYABLE','FAILED')
                   ORDER BY t.expires_at, l.key LIMIT %s FOR UPDATE OF l SKIP LOCKED""",
                (now, limit),
            ).fetchall()
            if due:
                records = {row["ticket_id"]: _ledger(row) for row in due}
                expired = conn.execute(
                    """UPDATE actionlens_approval_tickets SET status='EXPIRED'
                       WHERE ticket_id=ANY(%s) AND status IN ('PENDING','APPROVED')
                       AND expires_at <= %s RETURNING *""", (list(records), now),
                ).fetchall()
                conn.execute(
                    """UPDATE actionlens_governance_ledger SET status='EXPIRED', updated_at=%s
                       WHERE key=ANY(%s)""",
                    (now, [records[row["ticket_id"]].key for row in expired]),
                )
                if expired:
                    events = [
                        approval_expiry_event(_ticket(row), records[row["ticket_id"]])
                        for row in expired
                    ]
                    for event in events:
                        self._outbox(conn, event)
            return len(expired) if due else 0

    def expire_ticket(self, ticket_id: str, *, event: TrajectoryEvent | None = None) -> ApprovalTicket | None:
        with self._connection() as conn, conn.transaction():
            ticket = _ticket(row) if (row := conn.execute("SELECT * FROM actionlens_approval_tickets WHERE ticket_id=%s", (ticket_id,)).fetchone()) else None
            if ticket is None:
                return None
            record = _ledger(row) if (row := conn.execute("SELECT * FROM actionlens_governance_ledger WHERE key=%s FOR UPDATE", (ticket.idempotency_key,)).fetchone()) else None
            return self._expire_ticket_conn(conn, ticket, record, event=event)

    def _expire_ticket_conn(self, conn, ticket, record, *, event=None):
        if (ticket.status not in {"PENDING", "APPROVED"} or record is None
                or record.status not in {"APPROVAL_PENDING", "APPROVED", "FAILED_RETRYABLE", "FAILED"}):
            return ticket
        conn.execute("UPDATE actionlens_approval_tickets SET status='EXPIRED' WHERE ticket_id=%s", (ticket.ticket_id,))
        conn.execute("UPDATE actionlens_governance_ledger SET status='EXPIRED', updated_at=%s WHERE key=%s", (_now(), record.key))
        self._outbox(conn, event or approval_expiry_event(ticket, record))
        return ticket.model_copy(update={"status": "EXPIRED"})

    def claim_outbox(
        self,
        *,
        destination_id: str = "default",
        worker_id: str,
        limit: int = 100,
        claim_seconds: float = 30.0,
    ) -> list[OutboxRecord]:
        if limit <= 0:
            raise ValueError("limit must be positive")
        if claim_seconds <= 0:
            raise ValueError("claim_seconds must be positive")
        now = _now()
        with self._connection() as conn, conn.transaction():
            rows = conn.execute(
                """WITH candidates AS (
                     SELECT delivery_id FROM actionlens_outbox q
                     WHERE destination_id=%s AND (q.partition_key IS NULL OR NOT EXISTS (
                       SELECT 1 FROM actionlens_outbox p WHERE p.destination_id=q.destination_id
                       AND p.partition_key=q.partition_key AND p.delivered_at IS NULL
                       AND p.terminated_at IS NULL AND p.dead_letter_at IS NULL
                       AND (p.created_at,p.delivery_id)<(q.created_at,q.delivery_id))) AND delivered_at IS NULL AND next_retry_at<=%s
                       AND dead_letter_at IS NULL AND terminated_at IS NULL
                       AND (claim_expires_at IS NULL OR claim_expires_at<=%s)
                     ORDER BY created_at FOR UPDATE SKIP LOCKED LIMIT %s
                   )
                   UPDATE actionlens_outbox AS outbox
                   SET claimed_by=%s, claim_expires_at=%s
                   FROM candidates WHERE outbox.delivery_id=candidates.delivery_id
                   RETURNING outbox.*""",
                (
                    destination_id,
                    now,
                    now,
                    limit,
                    worker_id,
                    now + timedelta(seconds=claim_seconds),
                ),
            ).fetchall()
            return [_outbox(row) for row in rows]

    def renew_outbox(self, *, worker_id, claim_seconds):
        with self._connection() as conn, conn.transaction():
            return conn.execute(
                "UPDATE actionlens_outbox SET claim_expires_at=clock_timestamp()+%s WHERE claimed_by=%s AND claim_expires_at>clock_timestamp()",
                (timedelta(seconds=claim_seconds), worker_id),
            ).rowcount

    def ack_outbox(self, delivery_id: str, *, worker_id: str) -> bool:
        with self._connection() as conn, conn.transaction():
            return conn.execute("UPDATE actionlens_outbox SET delivered_at=%s,claimed_by=NULL,claim_expires_at=NULL WHERE delivery_id=%s AND claimed_by=%s AND delivered_at IS NULL", (_now(),delivery_id,worker_id)).rowcount == 1

    def retry_outbox(self, delivery_id: str, *, worker_id: str, error: str, next_retry_at: datetime) -> bool:
        with self._connection() as conn, conn.transaction():
            return conn.execute("UPDATE actionlens_outbox SET attempt=attempt+1,last_error=%s,next_retry_at=%s,claimed_by=NULL,claim_expires_at=NULL WHERE delivery_id=%s AND claimed_by=%s AND delivered_at IS NULL", (error[:2000],next_retry_at,delivery_id,worker_id)).rowcount == 1

    def dead_letter_outbox(self, delivery_id: str, *, worker_id: str, error: str) -> bool:
        with self._connection() as conn, conn.transaction():
            return conn.execute("UPDATE actionlens_outbox SET attempt=attempt+1,last_error=%s,dead_letter_at=%s,claimed_by=NULL,claim_expires_at=NULL WHERE delivery_id=%s AND claimed_by=%s AND delivered_at IS NULL", (error[:2000],_now(),delivery_id,worker_id)).rowcount == 1

    def resolve_uncertain(
        self, key: str, *, status: Literal["SUCCEEDED", "FAILED_RETRYABLE", "UNCERTAIN"],
        output: dict[str, Any] | None, error: str | None, event: TrajectoryEvent,
    ) -> LedgerRecord | None:
        with self._connection() as conn, conn.transaction():
            row = conn.execute(
                """UPDATE actionlens_governance_ledger SET status=%s,output_json=%s,
                   last_error=%s,owner_id=NULL,lease_expires_at=NULL,heartbeat_at=NULL,updated_at=%s
                   WHERE key=%s AND status='UNCERTAIN' RETURNING *""",
                (status, self._json_adapter(output) if output is not None else None,
                 error, _now(), key),
            ).fetchone()
            if row is None:
                return None
            self._outbox(conn, event)
            return _ledger(row)

    def list_outbox(
        self, *, state: Literal["pending", "delivered", "dead_letter"] | None = None,
        limit: int = 100,
    ) -> list[OutboxRecord]:
        if limit <= 0:
            raise ValueError("limit must be positive")
        clauses = {
            "pending": "delivered_at IS NULL AND dead_letter_at IS NULL",
            "delivered": "delivered_at IS NOT NULL",
            "dead_letter": "dead_letter_at IS NOT NULL AND terminated_at IS NULL",
        }
        query = "SELECT * FROM actionlens_outbox"
        args: tuple[Any, ...]
        if state is None:
            args = (limit,)
        else:
            query += f" WHERE {clauses[state]}"
            args = (limit,)
        query += " ORDER BY created_at LIMIT %s"
        with self._connection() as conn:
            return [_outbox(row) for row in conn.execute(query, args).fetchall()]

    def outbox_health(self) -> dict[str, int | float | None]:
        """Read only the active queue. Exact historical totals are opt-in via outbox_stats."""
        with self._connection() as conn:
            row = conn.execute(
                """SELECT COUNT(*) AS pending, EXTRACT(EPOCH FROM now() - MIN(created_at)) AS lag
                   FROM actionlens_outbox WHERE delivered_at IS NULL
                   AND dead_letter_at IS NULL AND terminated_at IS NULL"""
            ).fetchone()
        return {
            "pending": int(row["pending"]),
            "oldest_pending_lag_seconds": float(row["lag"]) if row["lag"] is not None else None,
        }

    def outbox_stats(self) -> dict[str, int | float | None]:
        with self._connection() as conn:
            row = conn.execute(
                """WITH exceptions AS (
                     SELECT count(*) FILTER(WHERE terminated_at IS NULL) AS dead_letter,
                            count(terminated_at) AS terminated
                     FROM actionlens_outbox WHERE delivered_at IS NULL
                       AND (terminated_at IS NOT NULL OR dead_letter_at IS NOT NULL)
                   )
                   SELECT count(*) AS pending,
                     (SELECT COALESCE(SUM(n),0) FROM actionlens_delivery_counts) AS delivered,
                     (SELECT dead_letter FROM exceptions) AS dead_letter,
                     (SELECT terminated FROM exceptions) AS terminated,
                     EXTRACT(EPOCH FROM now() - MIN(created_at)) AS oldest_pending_lag_seconds
                   FROM actionlens_outbox WHERE delivered_at IS NULL
                     AND dead_letter_at IS NULL AND terminated_at IS NULL"""
            ).fetchone()
        return {
            "pending": int(row["pending"]), "delivered": int(row["delivered"]),
            "dead_letter": int(row["dead_letter"]), "terminated": int(row["terminated"]),
            "oldest_pending_lag_seconds": float(row["oldest_pending_lag_seconds"])
            if row["oldest_pending_lag_seconds"] is not None else None,
        }

    def cleanup_outbox(self, *, delivered_before: datetime, limit: int = 1000) -> int:
        if limit <= 0:
            raise ValueError("limit must be positive")
        with self._connection() as conn, conn.transaction():
            cursor = conn.execute(
                """WITH victims AS (
                     SELECT delivery_id FROM actionlens_outbox
                     WHERE delivered_at IS NOT NULL AND delivered_at < %s
                     ORDER BY delivered_at LIMIT %s FOR UPDATE SKIP LOCKED
                   ) DELETE FROM actionlens_outbox AS outbox USING victims
                     WHERE outbox.delivery_id = victims.delivery_id""",
                (delivered_before, limit),
            )
            return cursor.rowcount

    def replay_dead_letter(self, delivery_id: str) -> bool:
        with self._connection() as conn, conn.transaction():
            return conn.execute(
                """UPDATE actionlens_outbox SET dead_letter_at=NULL,terminated_at=NULL,
                   attempt=0,next_retry_at=%s,last_error=NULL,claimed_by=NULL,claim_expires_at=NULL
                   WHERE delivery_id=%s AND dead_letter_at IS NOT NULL
                   AND terminated_at IS NULL AND delivered_at IS NULL""",
                (_now(), delivery_id),
            ).rowcount == 1

    def terminate_dead_letter(self, delivery_id: str, *, reason: str) -> bool:
        if not reason.strip():
            raise ValueError("termination reason is required")
        with self._connection() as conn, conn.transaction():
            return conn.execute(
                """UPDATE actionlens_outbox SET terminated_at=%s,last_error=%s
                   WHERE delivery_id=%s AND dead_letter_at IS NOT NULL
                   AND terminated_at IS NULL AND delivered_at IS NULL""",
                (_now(), f"terminated: {reason}"[:2000], delivery_id),
            ).rowcount == 1

    def _outbox(self, conn: Any, event: TrajectoryEvent) -> None:
        now=_now()
        for destination, identity, partition in destinations(self, event):
            conn.execute(
                """INSERT INTO actionlens_outbox(delivery_id,event_id,event_json,next_retry_at,created_at,destination_id,partition_key)
               VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(event_id) DO NOTHING""",
                (
                    f"delivery-{uuid4().hex}",
                    identity,
                    self._json_adapter(
                        event.model_dump(mode="json", exclude_none=True)
                    ),
                    now,
                    now,
                    destination,
                    partition,
                ),
            )

    def enqueue_event(self, event):
        with self._connection() as conn, conn.transaction():
            self._outbox(conn, event)


class _LedgerView:
    def __init__(self, repository: PostgresGovernanceRepository): self.repository=repository
    def get(self,key:str): return self.repository.get_ledger(key)
    def records(self): return self.repository.list_ledger()


class _TicketView:
    def __init__(self, repository: PostgresGovernanceRepository): self.repository=repository
    def get(self,ticket_id:str): return self.repository.get_ticket(ticket_id)
    def list(self, **kwargs): return self.repository.list_tickets(**kwargs)


def _context_fields(context: Any, spec: Any) -> tuple[str,str,str|None,str,str,str]:
    return context.project,context.environment,context.tenant_id,context.session_id,context.run_id,getattr(spec,"name",context.tool_name)


def _record_scope(record: LedgerRecord) -> tuple[str, str, str | None]:
    return record.project, record.environment, record.tenant_id


def _json_value(value: Any) -> Any:
    return json.loads(value) if isinstance(value,str) else value


def _ledger(row: Any) -> LedgerRecord:
    return LedgerRecord(
        principal=row.get("principal"),
        key=row["key"],
        status=row["status"],
        call_id=row["call_id"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        hit_count=row["hit_count"],
        output=_json_value(row["output_json"]),
        ticket_id=row["ticket_id"],
        project=row["project"],
        environment=row["environment"],
        tenant_id=row["tenant_id"],
        session_id=row["session_id"],
        run_id=row["run_id"],
        tool_name=row["tool_name"],
        args_hash=row["args_hash"],
        tool_schema_hash=row["tool_schema_hash"],
        owner_id=row["owner_id"],
        lease_expires_at=row["lease_expires_at"],
        heartbeat_at=row["heartbeat_at"],
        attempt=row["attempt"],
        fencing_token=row["fencing_token"],
        last_error=row["last_error"],
    )


def _ticket(row: Any) -> ApprovalTicket:
    return ApprovalTicket(ticket_id=row["ticket_id"],idempotency_key=row["idempotency_key"],call_id=row["call_id"],tool_name=row["tool_name"],safe_args=_json_value(row["safe_args_json"]),risk=RiskLevel(row["risk"]),reason=row["reason"],status=row["status"],approved_by=row["approved_by"],decision_note=row["decision_note"],modified_args=_json_value(row["modified_args_json"]),requested_at=row["requested_at"],approved_at=row["approved_at"],expires_at=row["expires_at"],metadata=_json_value(row["metadata_json"]))


def _outbox(row: Any) -> OutboxRecord:
    event=_json_value(row["event_json"])
    return OutboxRecord(
        destination_id=row["destination_id"],
        delivery_id=row["delivery_id"],
        event=TrajectoryEvent.model_validate(event),
        attempt=row["attempt"],
        next_retry_at=row["next_retry_at"],
        last_error=row["last_error"],
        delivered_at=row["delivered_at"],
        claimed_by=row["claimed_by"],
        claim_expires_at=row["claim_expires_at"],
        dead_letter_at=row.get("dead_letter_at"),
        terminated_at=row.get("terminated_at"),
    )
