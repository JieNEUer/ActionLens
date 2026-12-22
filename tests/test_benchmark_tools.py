from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest


def _postgres_benchmark_module() -> object:
    script = Path(__file__).parents[1] / "benchmarks" / "postgres.py"
    specification = importlib.util.spec_from_file_location(
        "actionlens_postgres_benchmark", script
    )
    assert specification is not None
    assert specification.loader is not None
    module = importlib.util.module_from_spec(specification)
    specification.loader.exec_module(module)
    return module


def test_postgres_plan_index_discovery_handles_explain_document_root() -> None:
    module = _postgres_benchmark_module()
    plan = [
        {
            "Plan": {
                "Node Type": "ModifyTable",
                "Plans": [
                    {
                        "Node Type": "Index Scan",
                        "Index Name": "idx_al_outbox_claim_v11",
                    }
                ],
            }
        }
    ]
    assert module._index_nodes(plan) == ["idx_al_outbox_claim_v11"]


def test_postgres_benchmark_requires_the_assigned_service_port(monkeypatch):
    module = _postgres_benchmark_module()
    local = "postgresql://postgres@127.0.0.1:55432/postgres"
    service = "postgresql://postgres@127.0.0.1:38761/postgres"
    monkeypatch.delenv("GITHUB_ACTIONS", raising=False)
    monkeypatch.setenv("ACTIONLENS_CI_POSTGRES_PORT", "38761")
    monkeypatch.setenv("ACTIONLENS_POSTGRES_DSN", local)
    assert module._isolated_dsn() == local
    monkeypatch.setenv("ACTIONLENS_POSTGRES_DSN", service)
    with pytest.raises(SystemExit, match="non-isolated"):
        module._isolated_dsn()

    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    assert module._isolated_dsn() == service
    for other in (local, service.replace("127.0.0.1", "db.example.org")):
        monkeypatch.setenv("ACTIONLENS_POSTGRES_DSN", other)
        with pytest.raises(SystemExit, match="non-isolated"):
            module._isolated_dsn()
