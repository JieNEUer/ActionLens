from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

import actionlens as al
from actionlens.leases import Lease, LeaseCoordinator
from actionlens.models import PolicyDecision
from actionlens.operations import remind
from actionlens.sinks import MemorySink


class Allow:
    def authorize(self, artifact, *, context):
        return True


def context(run="run"):
    return al.ToolCallContext(
        project="default",
        session_id="s",
        run_id=run,
        call_id="call",
        tool_name="tool",
        tenant_id="a",
        actor_id="actor",
    )


def test_quota_rollbacks_cost_and_pause(tmp_path):
    budget = al.BudgetPolicy(
        max_calls_per_run=2, max_cost_micros=7, max_bytes_per_run=5, idle_ttl_sec=0.3
    )

    class Gate:
        def decide(self, *, args, **kwargs):
            return PolicyDecision(
                action="DENY" if args.get("x") == 0 else "ALLOW", reason="test"
            )

    with (
        closing(al.ActionLens(storage_dir=tmp_path, policies=[budget, Gate()])) as lens,
        lens.session(session_id="s"),
    ):

        @lens.tool(cost_micros=5, max_bytes=1)
        def read(x: int, __al_ctx=None):
            __al_ctx.actual_cost_micros = 2
            return "a" * x

        assert read(0).status == "DENIED"
        assert read(10).status == "FAILED"
        assert read(2).status == "SUCCESS"

        @lens.tool(approval_required=True, idempotency="REQUIRED", cost_micros=5)
        def gated():
            return "ok"

        ticket = gated(idempotency_key="x").result["ticket_id"]
        time.sleep(0.36)
        assert lens.approve(ticket_id=ticket)
        assert gated(idempotency_key="x").status == "SUCCESS"
        assert read(1).error_taxonomy == "BudgetExceeded"


def test_quota_concurrency_lease_renewal(tmp_path):
    budget = al.BudgetPolicy(max_concurrency=1, reservation_lease_sec=0.18)
    with (
        closing(al.ActionLens(storage_dir=tmp_path, policies=[budget])) as lens,
        ThreadPoolExecutor(1) as pool,
    ):
        busy = threading.Event()
        done = threading.Event()

        @lens.tool
        def wait():
            busy.set()
            done.wait(2)

        job = pool.submit(wait, __al_ctx=context())
        assert busy.wait(1)
        time.sleep(0.25)
        try:
            assert wait(__al_ctx=context()).error_taxonomy == "BudgetExceeded"
        finally:
            done.set()
        assert job.result().status == "SUCCESS"


def test_streaming_redactor_64mib(tmp_path):
    import tracemalloc

    class Host:
        def redact(self, value, context):
            return value

        def create_session(self, context):
            return self

        def feed(self, text, final):
            return text.replace("A", "B")

    with closing(
        al.ActionLens(
            storage_dir=tmp_path,
            artifact_policy=al.ArtifactPolicy(raw_mode="redact_then_store"),
            redactor=Host(),
            streaming_redactor=Host(),
        )
    ) as lens:

        @lens.tool
        def stream():
            for _ in range(1024):
                yield "A" * 65536

        tracemalloc.start()
        try:
            result = stream()
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        assert result.status == "SUCCESS"
        assert result.result == "B" * 4096
        assert peak < 16 * 1024**2


def test_navigation_quarantine_cross_run_flow(tmp_path):
    with closing(
        al.ActionLens(storage_dir=tmp_path, artifact_authorizer=Allow())
    ) as lens:

        @lens.tool(max_bytes=8, output_label=al.DataFlowLabel(integrity="untrusted"))
        def external():
            return "x" * 32767 + "汉字\nneedle\n汉字"

        ref = external(__al_ctx=context("source")).artifact_refs[0]

        @lens.tool(egress_scope="external")
        def send():
            return "sent"

        ctx = context()
        lens.declare_input(al.DataFlowLabel(confidentiality={"pii"}), context=ctx)
        first = lens.grep_artifact(ref.artifact_id, "汉字", context=ctx, max_matches=1)
        assert first["matches"][0]["offset"] == 32767 and not first["eof"]
        second = lens.grep_artifact(
            ref.artifact_id, "汉字", context=ctx, cursor=first["next_cursor"]
        )
        assert len(second["matches"]) == 1 and second["eof"]
        assert (
            send(__al_ctx=lens.child_context(parent=ctx)).error_taxonomy
            == "InformationFlowDenied"
        )
        with pytest.raises(al.ArtifactAccessDenied):
            lens.read_artifact(
                ref.artifact_id, context=ctx.model_copy(update={"tenant_id": "b"})
            )
        lens.mark_quarantined(ref.artifact_id, reason="ipi", evidence_ref="report")
        with pytest.raises(al.ArtifactAccessDenied):
            lens.grep_artifact(ref, "needle", context=ctx)
        with pytest.raises(al.ArtifactAccessDenied):
            lens.read_artifact_page(ref.artifact_id, context=ctx)


def test_explicit_loss_and_transient_retry():
    class Repo:
        n = 0

        def heartbeat_many(self, leases):
            self.n += 1
            if self.n <= 2:
                raise TimeoutError("pool")
            return {lease for lease in leases if lease.key != "lost"}

    with closing(LeaseCoordinator(Repo())) as coordinator:
        a, b = [
            coordinator.register(Lease(name, "w", 1, 0.6))
            for name in ("healthy", "lost")
        ]
        time.sleep(0.52)
        a.stop()
        b.stop()
        assert b.failed and not a.failed


def test_timed_pool_cancellation(tmp_path):
    with closing(al.ActionLens(storage_dir=tmp_path)) as lens:
        cancelled = threading.Event()

        @lens.tool(
            timeout_sec=0.08,
            isolation=al.SyncExecutionIsolation(pool_name="slow", max_workers=1),
        )
        def slow(__al_ctx=None):
            __al_ctx.cancellation_token.on_cancel(cancelled.set)
            cancelled.wait(1)

        @lens.tool(
            timeout_sec=0.5,
            isolation=al.SyncExecutionIsolation(pool_name="fast", max_workers=1),
        )
        def fast():
            return 1

        assert slow().status == "TIMEOUT"
        assert cancelled.is_set() and fast().result == 1


def test_pdp_shadow_baseline_and_unavailability(tmp_path):
    class Pdp:
        def evaluate(self, **kwargs):
            if kwargs["tool_name"] == "delete":
                raise TimeoutError()
            return al.ExternalPolicyVerdict(
                action="DENY", policy_bundle_version="v7", reason="test"
            )

    sink = MemorySink()
    with closing(
        al.ActionLens(
            storage_dir=tmp_path, pdp=Pdp(), enforcement_mode="shadow", sink=sink
        )
    ) as lens:

        @lens.tool(approval_required=True)
        def read():
            return 1

        @lens.tool(risk="DESTRUCTIVE")
        def delete():
            raise AssertionError

        assert read().status == "PENDING_APPROVAL"
        assert delete().status == "DENIED"
        assert any(
            e.event_type == "policy.shadow_would_deny"
            and e.metadata["policy_bundle_version"] == "v7"
            for e in sink.events
        )


def test_delegation_binding(tmp_path):
    expiry = datetime.now(timezone.utc) + timedelta(hours=2)
    principal = al.DelegationPrincipal(
        subject_id="alice",
        granted_scopes={"send"},
        audience="default",
        expires_at=expiry,
        max_hops=1,
        issuer_verified=True,
    )
    child = principal.delegate(
        "agent", scopes={"send"}, expires_at=expiry - timedelta(minutes=1)
    )
    with pytest.raises(ValueError):
        principal.delegate(
            "agent", scopes={"admin"}, expires_at=expiry - timedelta(minutes=1)
        )
    with pytest.raises(ValueError):
        child.delegate("extra", scopes=set(), expires_at=expiry - timedelta(minutes=2))
    with closing(
        al.ActionLens(storage_dir=tmp_path, principal_verifier=lambda p: p == child)
    ) as lens:

        @lens.tool(risk="MUTATION", idempotency="REQUIRED", required_scopes={"send"})
        def send():
            return 1

        assert send(idempotency_key="k").status == "DENIED"
        assert (
            send(
                idempotency_key="k",
                __al_ctx=context().model_copy(update={"principal": child}),
            ).status
            == "SUCCESS"
        )
        assert lens.ledger.get("k").principal["subject_id"] == "alice"


def test_mcp_pin_drift_and_revoke(tmp_path):
    with (
        closing(al.ActionLens(storage_dir=tmp_path)) as lens,
        closing(al.ToolDefinitionRegistry()) as registry,
    ):
        proxy = al.MCPGovernanceProxy(
            lens, lambda name, args: "done", registry=registry, server_id="server"
        )
        definition = al.MCPToolDefinition(name="get", description="original")
        with pytest.raises(PermissionError):
            proxy.register_definitions([definition])
        pin = registry.verify("server", "get", definition.model_dump(mode="json"))
        registry.approve(
            "server", "get", pin.definition_hash, approver="admin", approved_risk="READ"
        )
        tool = proxy.register_definitions([definition])["get"]
        assert tool().status == "SUCCESS"
        with pytest.raises(PermissionError):
            proxy.register_tool("get", description="changed")
        assert tool().status == "DENIED" and not proxy.tools
        changed = definition.model_copy(update={"description": "changed"})
        new_pin = registry.verify("server", "get", changed.model_dump(mode="json"))
        assert "description" in new_pin.changed_fields
        registry.approve(
            "server",
            "get",
            new_pin.definition_hash,
            approver="admin",
            approved_risk="READ",
        )
        refreshed = proxy.register_definitions([changed])["get"]
        assert refreshed().status == "SUCCESS" and tool().status == "DENIED"
        registry.revoke("server", "get", reason="changed", actor="admin")
        assert refreshed().status == "DENIED"


def test_delivery_isolation_renewal_and_callback(tmp_path, monkeypatch):
    # Advance SQLite time independently of how quickly CI schedules the workers.
    now = datetime.now(timezone.utc)
    monkeypatch.setattr("actionlens.repositories.sqlite._now", lambda: now)
    lease = timedelta(milliseconds=150)
    start = threading.Event()
    finish = threading.Event()
    reminded = threading.Event()
    observed = []

    class Slow:
        def emit(self, event):
            start.set()
            finish.wait()

    class Notify:
        def notify(self, kind, event, *, delivery_id):
            observed.append(kind)
            if kind == "APPROVAL_REMINDER":
                reminded.set()

    lanes = {
        al.DeliveryLanePolicy(
            "slow", claim_lease_sec=lease.total_seconds(), ordering_key="session_id"
        ): Slow(),
        al.DeliveryLanePolicy("fast", ordering_key="session_id"): al.OperationsSink(
            Notify()
        ),
    }
    with closing(al.ActionLens(storage_dir=tmp_path, delivery_lanes=lanes)) as lens:

        @lens.tool(approval_required=True, idempotency="REQUIRED")
        def transfer():
            return "ok"

        try:
            ticket = transfer(idempotency_key="once").result["ticket_id"]
            assert start.wait(5)
            now += lease / 2
            assert remind(lens, ticket)
            assert reminded.wait(5)
            assert observed == ["APPROVAL_REQUESTED", "APPROVAL_REMINDER"]

            # Cross two lease deadlines, waiting for each extension to be
            # persisted before advancing the clock again.
            for _ in range(3):
                deadline = time.monotonic() + 5
                while not any(
                    row.destination_id == "slow"
                    and row.event.event_type == "approval.pending"
                    and row.claim_expires_at == now + lease
                    for row in lens.repository.list_outbox(state="pending")
                ):
                    if time.monotonic() >= deadline:
                        pytest.fail("slow delivery lease was not renewed")
                    time.sleep(0.01)
                now += lease / 2
            assert not lens.repository.claim_outbox(
                destination_id="slow", worker_id="competing", limit=1
            )
            callback = al.ApprovalCallbackHandler(
                lens,
                lambda data: al.AuthenticatedDecision(
                    ticket,
                    "operator",
                    "APPROVE",
                    datetime.now(timezone.utc) + timedelta(hours=1),
                ),
            )
            assert callback({}, ticket_id=ticket)
            assert not callback({}, ticket_id=ticket)
        finally:
            finish.set()


def test_postgres_objects_and_quotas(isolated_postgres_dsn, tmp_path):
    _cross_worker_recovery(
        isolated_postgres_dsn,
        tmp_path,
        lambda: al.LocalBlobBackend(tmp_path / "objects"),
    )


def test_postgres_s3_recovery(isolated_postgres_dsn, tmp_path):
    moto = pytest.importorskip("moto")
    import boto3

    with moto.mock_aws():
        bucket = "actionlens-cross-worker"

        def client():
            return boto3.client("s3", region_name="us-east-1")

        client().create_bucket(Bucket=bucket)
        _cross_worker_recovery(
            isolated_postgres_dsn, tmp_path, lambda: al.S3BlobBackend(client(), bucket)
        )
        assert not client().list_multipart_uploads(Bucket=bucket).get("Uploads")


def _cross_worker_recovery(isolated_postgres_dsn, tmp_path, backend):
    run = uuid4().hex
    ctx = context(run)

    def make(repo, name):
        store = al.ObjectArtifactStore(
            al.PostgresArtifactCatalog(repo),
            backend(),
            authorizer=Allow(),
            policy=al.ArtifactPolicy(max_bytes_per_run=10_000_000),
        )
        return al.ActionLens(
            repository=repo,
            storage_dir=tmp_path / name,
            artifact_store=store,
            policies=[
                al.BudgetPolicy(
                    store=repo,
                    idle_ttl_sec=60,
                    max_calls_per_run=3,
                    max_bytes_per_run=6_000_000,
                )
            ],
        )

    with (
        al.PostgresGovernanceRepository(isolated_postgres_dsn) as repo,
        closing(make(repo, "a")) as a,
    ):

        @a.tool(output_label=al.DataFlowLabel(confidentiality={"pii"}))
        def stream():
            for _ in range(6):
                yield b"x" * 950000

        output = stream(__al_ctx=ctx)
        assert output.status == "SUCCESS", output
        ref = output.artifact_refs[0]
        assert stream(__al_ctx=ctx).status == "FAILED"

        @a.tool(approval_required=True, idempotency="REQUIRED")
        def review():
            return "ok"

        ticket = review(idempotency_key=run, __al_ctx=ctx).result["ticket_id"]
    with (
        al.PostgresGovernanceRepository(isolated_postgres_dsn) as repo,
        closing(make(repo, "b")) as b,
    ):

        @b.tool(approval_required=True, idempotency="REQUIRED")
        def review():
            return "ok"

        assert b.approve(ticket_id=ticket)
        assert review(idempotency_key=run, __al_ctx=ctx).status == "SUCCESS"
        assert (
            b.read_artifact_page(ref.artifact_id, offset=5_300_000, context=ctx)[
                "bytes"
            ]
            == 4096
        )
        assert "pii" in b.flow_store.get_state(ctx).confidentiality
        b.mark_quarantined(ref.artifact_id, reason="test", evidence_ref="id")
        with pytest.raises(al.ArtifactAccessDenied):
            b.read_artifact_page(ref, context=ctx)
        with repo._connection() as c:
            assert (
                c.execute(
                    "SELECT count(*) AS n FROM actionlens_artifacts WHERE status='STAGING'"
                ).fetchone()["n"]
                == 0
            )


def test_lock_timeout_isolates_single_lease():
    class Locked(Exception):
        sqlstate = "55P03"

    class Repo:
        def heartbeat_many(self, leases):
            if any(item.key == "locked" for item in leases):
                raise Locked()
            return set(leases)

    leases = [Lease(key, "owner", 1, 2) for key in ("one", "locked", "three")]
    assert list(LeaseCoordinator(Repo())._renew(leases)) == [leases[1]]


def test_inspection_and_quarantined_replay(tmp_path):
    queued = []

    class Inspector:
        def inspect_sync(self, content_slice, *, label):
            if "blocked" in content_slice:
                return al.InspectionVerdict(action="BLOCK")
            return al.InspectionVerdict(action="MASK", replacement="safe data")

        def enqueue_async_scan(self, artifact_id, *, context):
            queued.append(artifact_id)
            return "scan"

    with closing(
        al.ActionLens(
            storage_dir=tmp_path,
            output_inspector=Inspector(),
            artifact_authorizer=Allow(),
        )
    ) as lens:

        @lens.tool(idempotency="REQUIRED", max_bytes=4)
        def data(value: str):
            return value

        assert data("blocked", idempotency_key="b").status == "FAILED"
        result = data("secret", idempotency_key="s")
        assert queued == [result.artifact_refs[0].artifact_id]
        assert lens.read_artifact(queued[0]) == b"safe data"
        lens.mark_quarantined(queued[0], reason="ipi", evidence_ref="scan")
        replay = data("secret", idempotency_key="s")
        assert replay.status == "DENIED" and replay.result is None


def test_shared_run_admission_and_labels(isolated_postgres_dsn):
    from actionlens.quota import QuotaExceeded, scope_of

    ctx = context(uuid4().hex)
    with (
        al.PostgresGovernanceRepository(isolated_postgres_dsn) as a,
        al.PostgresGovernanceRepository(isolated_postgres_dsn) as b,
    ):

        def consume(i):
            repo = (a, b)[i % 2]
            repo.merge_label(ctx, al.DataFlowLabel(confidentiality={str(i)}))
            try:
                token = repo.reserve(
                    scope_of(ctx),
                    calls=1,
                    max_calls=4,
                    bytes_delta=2,
                    max_bytes=8,
                    cost_micros=3,
                    max_cost_micros=12,
                )
            except QuotaExceeded:
                return False
            repo.commit(token)
            return True

        with ThreadPoolExecutor(8) as pool:
            assert sum(pool.map(consume, range(24))) == 4
        assert a.get_state(ctx).confidentiality == {str(i) for i in range(24)}


def test_postgres_first_charge_while_pending(isolated_postgres_dsn, tmp_path):
    ctx = context(uuid4().hex)
    with (
        al.PostgresGovernanceRepository(isolated_postgres_dsn) as repo,
        closing(
            al.ActionLens(
                repository=repo,
                storage_dir=tmp_path,
                policies=[
                    al.BudgetPolicy(store=repo, idle_ttl_sec=0.3, max_calls_per_run=1)
                ],
            )
        ) as lens,
    ):

        @lens.tool(approval_required=True, idempotency="REQUIRED")
        def gated():
            return 1

        @lens.tool
        def other():
            return 1

        ticket = gated(idempotency_key=ctx.run_id, __al_ctx=ctx).result["ticket_id"]
        assert other(__al_ctx=ctx).status == "SUCCESS"
        time.sleep(0.4)
        repo.cleanup_quotas()
        assert lens.approve(ticket_id=ticket)
        assert (
            gated(idempotency_key=ctx.run_id, __al_ctx=ctx).error_taxonomy
            == "BudgetExceeded"
        )


def test_abandoned_upload_gc(isolated_postgres_dsn, tmp_path):
    with al.PostgresGovernanceRepository(isolated_postgres_dsn) as repo:
        catalog = al.PostgresArtifactCatalog(repo)
        backend = al.LocalBlobBackend(tmp_path)
        store = al.ObjectArtifactStore(catalog, backend, authorizer=Allow())
        key = "art_" + uuid4().hex[:24]
        catalog.begin_staging(key, lease_sec=2)
        upload = backend.open_multipart_upload(key)
        catalog.renew(key, upload, 2)
        with repo._connection() as conn, conn.transaction():
            conn.execute(
                "UPDATE actionlens_artifacts SET lease=now()-interval '1 second' WHERE id=%s",
                (key,),
            )
        assert store.gc() >= 1
        assert not list(tmp_path.glob("*.part"))
        with pytest.raises(al.ArtifactAccessDenied):
            store.read(key)
