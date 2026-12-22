from __future__ import annotations

import asyncio
import tempfile
import threading
import time
import tracemalloc
from contextlib import closing
from pathlib import Path

import pytest

import actionlens as al
from actionlens.leases import Lease, LeaseCoordinator
from actionlens.sinks import CompositeSink, MemorySink, OpenTelemetrySink


def test_rollout_preserves_approval_and_success_across_operational_tuning(tmp_path):
    calls = []

    def send(amount: int) -> int:
        calls.append(amount)
        return amount

    config = dict(risk="MUTATION", idempotency="REQUIRED", approval_required=True)
    first = MemorySink()
    with closing(al.ActionLens(storage_dir=tmp_path, sink=first)) as lens:
        tool = lens.tool(send, lease_seconds=15, **config)
        pending = tool(3, idempotency_key="payment")
        assert pending.status == "PENDING_APPROVAL"
        original = lens.ledger.get("payment").tool_schema_hash
    second = MemorySink()
    with closing(al.ActionLens(storage_dir=tmp_path, sink=second)) as lens:
        with pytest.warns(UserWarning, match="cannot stop"):
            tool = lens.tool(
                send,
                lease_seconds=60,
                max_bytes=256,
                cache_ttl_sec=12,
                timeout_sec=5,
                run_sync_in_thread=True,
                **config,
            )
        assert tool.actionlens_runtime.contract_hash() == original
        assert lens.approve(
            ticket_id=pending.result["ticket_id"], approved_by="reviewer"
        )
        assert tool(3, idempotency_key="payment").status == "SUCCESS"
    with closing(al.ActionLens(storage_dir=tmp_path, sink=MemorySink())) as lens:
        tool = lens.tool(send, max_bytes=512, **config)
        assert tool(3, idempotency_key="payment").status == "SUCCESS"
        assert (
            tool(4, idempotency_key="payment").error_taxonomy == "IdempotencyConflict"
        )
    assert calls == [3]
    starts = [
        next(e.metadata for e in sink.events if e.event_type == "tool_call.started")
        for sink in (first, second)
    ]
    assert starts[0]["contract_hash"] == starts[1]["contract_hash"] == original
    assert starts[0]["runtime_config_hash"] != starts[1]["runtime_config_hash"]


def test_contract_tracks_input_and_external_schema_but_ignores_return_type(tmp_path):
    def a(amount: int) -> int:
        return amount

    def b(amount: int) -> str:
        return str(amount)

    def c(amount: str) -> str:
        return amount

    def fingerprint(func, **kwargs):
        with closing(al.ActionLens(storage_dir=tmp_path)) as lens:
            return lens.tool(
                func, name="same", **kwargs
            ).actionlens_runtime.contract_hash()

    assert fingerprint(a) == fingerprint(b)
    assert fingerprint(a) != fingerprint(c)
    assert fingerprint(a) != fingerprint(a, risk="MUTATION")
    a.actionlens_schema_fingerprint = {"type": "integer"}
    assert fingerprint(a) != fingerprint(b)


def test_legacy_digest_is_accepted_only_on_exact_match(tmp_path):
    with closing(al.ActionLens(storage_dir=tmp_path)) as lens:

        @lens.tool(idempotency="REQUIRED")
        def change():
            return "ok"

        runtime = change.actionlens_runtime
        ctx, bound, _ = runtime._prepare((), {"idempotency_key": "legacy"})
        lens.repository.begin(
            "legacy",
            context=ctx,
            call_id=ctx.call_id,
            spec=runtime.spec,
            args_hash=runtime._args_hash(bound),
            tool_schema_hash=runtime._legacy_schema_hash(),
            owner_id="prior",
            lease_seconds=-1,
        )
        assert change(idempotency_key="legacy").status == "UNCERTAIN"
        runtime.spec.lease_seconds += 1
        assert change(idempotency_key="legacy").error_taxonomy == "IdempotencyConflict"


def test_shared_scheduler_batches_500_and_isolates_ownership_loss():
    renewed = threading.Event()
    batches = []

    class Repository:
        def heartbeat_many(self, leases):
            batches.append(leases)
            if sum(map(len, batches)) >= 500:
                renewed.set()
            return {lease for lease in leases if lease.key != "7"}

    with closing(LeaseCoordinator(Repository())) as coordinator:
        handles = [
            coordinator.register(Lease(str(i), "worker", i, 1)) for i in range(500)
        ]
        assert renewed.wait(3)
        for handle in handles:
            handle.stop()
        assert len(batches) < 10
        assert [h.lease.key for h in handles if h.failed] == ["7"]
        assert not coordinator._active
        worker = coordinator._worker
    assert not worker.is_alive()


def test_lease_failure_cannot_commit_a_success(tmp_path):
    with closing(al.ActionLens(storage_dir=tmp_path)) as lens:
        attempted = threading.Event()

        def lost(leases):
            attempted.set()
            return set()

        lens.repository.heartbeat_many = lost

        @lens.tool(risk="MUTATION", idempotency="REQUIRED", lease_seconds=0.1)
        def charge():
            assert attempted.wait(2)

        assert charge(idempotency_key="x").status == "UNCERTAIN"
        assert lens.ledger.get("x").status == "UNCERTAIN"


def test_windowed_stream_memory_and_boundary_redaction(tmp_path):
    policy = al.ArtifactPolicy(raw_mode="redact_then_store")
    with closing(al.ActionLens(storage_dir=tmp_path, artifact_policy=policy)) as lens:

        @lens.tool(output=al.OutputPolicy(redact_patterns=[r"credential-[0-9]{4,8}"]))
        def stream():
            for _ in range(512):
                yield b"x" * 16380 + b"cred"
                yield b"ential-12345678"

        tracemalloc.start()
        try:
            output = stream()
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        assert output.status == "SUCCESS"
        assert peak < 4 * 1024**2
        payload = Path(output.artifact_refs[0].uri).read_bytes()
        assert payload == (b"x" * 16380 + b"[REDACTED]") * 512
        assert "credential" not in output.model_dump_json()


def test_unbounded_regex_does_not_silently_leak_a_long_match(tmp_path):
    policy = al.ArtifactPolicy(raw_mode="redact_then_store", max_bytes_per_run=1024**2)
    with closing(al.ActionLens(storage_dir=tmp_path, artifact_policy=policy)) as lens:

        @lens.tool(output=al.OutputPolicy(redact_patterns=["begin.*end"]))
        def stream(size: int):
            yield "begin"
            yield "x" * size
            yield "end"

        rejected = stream(300_000)
        assert rejected.error_taxonomy == "ArtifactPolicyDenied"
        assert not rejected.artifact_refs
        assert lens.artifact_store.tracked_run_count == 0
        assert stream(32).result == "[REDACTED]"


def test_otel_active_context_and_explicit_parent(tmp_path):
    trace = pytest.importorskip("opentelemetry.trace")
    sdk = pytest.importorskip("opentelemetry.sdk.trace")
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
        InMemorySpanExporter,
    )

    exporter = InMemorySpanExporter()
    provider = sdk.TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    tracer = provider.get_tracer("host")
    sink = OpenTelemetrySink(provider=provider)
    with closing(al.ActionLens(storage_dir=tmp_path, sink=CompositeSink(sink))) as lens:

        @lens.tool
        async def child():
            with tracer.start_as_current_span("downstream"):
                await asyncio.sleep(0)

        @lens.tool
        async def parent(__al_ctx):
            ctx = lens.child_context(parent=__al_ctx)
            with tracer.start_as_current_span("intermediate"):
                await child(__al_ctx=ctx)

        with tracer.start_as_current_span("host") as host:
            asyncio.run(parent())
            assert trace.get_current_span() is host
        sink.flush()
        assert not sink._spans
    spans = {s.name: s for s in exporter.get_finished_spans()}
    for name, parent in [
        ("execute_tool parent", "host"),
        ("intermediate", "execute_tool parent"),
        ("execute_tool child", "execute_tool parent"),
        ("downstream", "execute_tool child"),
    ]:
        assert spans[name].parent.span_id == spans[parent].context.span_id
    provider.shutdown()


def test_otel_flush_expires_missing_terminal_events_and_bounds_capacity(tmp_path):
    sdk = pytest.importorskip("opentelemetry.sdk.trace")
    provider = sdk.TracerProvider()
    with closing(al.ActionLens(storage_dir=tmp_path, sink=MemorySink())) as lens:
        lens.tool(lambda: 1)()
        start = lens.sink.events[0]
    sink = OpenTelemetrySink(
        provider=provider, span_timeout_sec=0.05, max_active_spans=2
    )
    for i in range(3):
        sink.emit(start.model_copy(update={"call_id": str(i)}))
    assert len(sink._spans) == 2
    time.sleep(0.07)
    sink.flush()
    assert not sink._spans
    sink.close()
    provider.shutdown()


def test_budget_only_recycles_idle_scopes(monkeypatch):
    from actionlens import policy

    clock = [0.0]
    monkeypatch.setattr(
        policy, "time", type("Clock", (), {"monotonic": lambda: clock[0]})
    )
    budget = al.BudgetPolicy(max_calls_per_run=1, max_tracked_runs=2, idle_ttl_sec=5)

    def attempt(key):
        ctx = al.ToolCallContext(
            project="p", run_id=key, session_id="s", call_id="c", tool_name="t"
        )
        return budget.decide(spec=al.ToolSpec(name="t"), context=ctx, args={}).action

    assert attempt("old") == "ALLOW"
    clock[0] = 3
    assert attempt("active") == "ALLOW"
    assert attempt("new") == "DENY"
    clock[0] = 6
    assert attempt("new") == "ALLOW"
    assert attempt("active") == "DENY"


def test_artifact_accounting_bounds_idle_runs_and_protects_active_streams(tmp_path):
    from actionlens.artifacts import ArtifactPolicyError, FileArtifactStore

    policy = al.ArtifactPolicy(
        max_bytes_per_run=100, max_tracked_runs=1, budget_idle_ttl_sec=0.05
    )
    store = FileArtifactStore(tmp_path, policy=policy)
    store.put(b"one", metadata={"run_id": "first"})
    key = store._run_id_from_metadata({"run_id": "first"})
    store._reserve_usage(key, 1)
    time.sleep(0.08)
    with pytest.raises(ArtifactPolicyError, match="capacity"):
        store.put(b"two", metadata={"run_id": "next"})
    store._release_usage(key, 1)
    time.sleep(0.08)
    store.put(b"two", metadata={"run_id": "next"})
    assert store.tracked_run_count == 1


def test_encrypted_spool_never_writes_plaintext_and_preserves_partial_reads():
    pytest.importorskip("cryptography")
    from actionlens.streaming import _EncryptedSpool

    body = b"test-payload-" * 13000
    with tempfile.TemporaryFile() as file:
        spool = _EncryptedSpool(file)
        spool.write(body)
        spool._file.seek(0)
        ciphertext = spool._file.read()
        assert ciphertext and b"test-payload" not in ciphertext
        spool.seek(0)
        assert spool.read(11) + spool.read(100_000) + spool.read(200_000) == body
        assert not spool.read(1)


def test_timed_out_worker_stays_reserved_until_handler_returns(tmp_path):
    release = threading.Event()
    calls = []
    with closing(al.ActionLens(storage_dir=tmp_path, sync_max_workers=1)) as lens:

        def work():
            calls.append(1)
            release.wait(5)

        with pytest.warns(UserWarning, match="cannot stop"):
            tool = lens.tool(
                work,
                risk="MUTATION",
                idempotency="REQUIRED",
                timeout_sec=0.1,
                run_sync_in_thread=True,
            )
        try:
            assert tool(idempotency_key="running").status == "UNCERTAIN"
            full = tool(idempotency_key="held")
            assert full.error_taxonomy == "WorkerCapacityExceeded"
            assert lens.ledger.get("held").status == "FAILED_RETRYABLE"
            assert calls == [1]
        finally:
            release.set()
        assert lens._sync_slots.acquire(timeout=3)
        lens._sync_slots.release()
        assert tool(idempotency_key="held").status == "SUCCESS"
        assert calls == [1, 1]
