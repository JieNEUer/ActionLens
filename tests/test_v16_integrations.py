"""Exercise real optional SDK control flow and durable replay without network calls."""

from __future__ import annotations

import asyncio
import io
import json
import os
import subprocess
import sys
from contextlib import closing
from types import SimpleNamespace

import pytest

import actionlens as al
from actionlens.integrations import DBOSStepRunner, TemporalActivityRunner
from actionlens.integrations.lifecycle import HookBridge, adk_before_tool_callback


def ctx():
    return al.ToolCallContext(
        project="test", run_id="r", session_id="s", call_id="c", tool_name="pay"
    )


def test_host_hooks_fail_closed():
    bridge = HookBridge(lambda event: False)
    for event in ("PreToolUse", "PostToolUse", "BeforeTool", "AfterTool"):
        body = json.dumps({"hook_event_name": event, "tool_name": "write"})
        assert bridge.stdio(io.StringIO(body), io.StringIO(), io.StringIO()) == 2
        assert bridge.http(body.encode())[0] == 200
    assert not json.loads(bridge.http(b"bad")[2])["continue"]


def test_runner_restart_and_adk(tmp_path):
    calls = []
    for step in range(3):
        with closing(al.ActionLens(storage_dir=tmp_path)) as lens:

            @lens.tool(approval_required=True, idempotency="REQUIRED", risk="MUTATION")
            def pay():
                calls.append(1)
                return 7

            if step == 0:
                pending = TemporalActivityRunner(pay).run(ctx(), idempotency_key="step")
                assert pending.status == "PENDING_APPROVAL"
                assert lens.approve(ticket_id=pending.result["ticket_id"])
            elif step == 1:

                def crash(message):
                    if message.endswith("completed"):
                        raise ConnectionError("worker crashed")

                with pytest.raises(ConnectionError):
                    TemporalActivityRunner(pay, heartbeater=crash).run(
                        ctx(), idempotency_key="step"
                    )
            else:
                assert (
                    DBOSStepRunner(pay).run(ctx(), idempotency_key="step").result == 7
                )
                before = adk_before_tool_callback(
                    {"pay": pay}, context_for=lambda _: ctx()
                )
                result = asyncio.run(
                    before(
                        SimpleNamespace(name="pay"), {"idempotency_key": "step"}, None
                    )
                )
                assert result["result"] == 7
    assert calls == [1]


def test_native_langgraph_restart(tmp_path):
    pytest.importorskip("langgraph.checkpoint.sqlite")
    code = """
from contextlib import closing
from typing import TypedDict
from pathlib import Path
import sys
import actionlens as al
from actionlens.integrations.lifecycle import langgraph_node,resume_command
from langgraph.graph import StateGraph,START,END
from langgraph.checkpoint.sqlite import SqliteSaver
class State(TypedDict):
    arguments:dict
    output:dict
root=Path(sys.argv[1])
with closing(al.ActionLens(storage_dir=root)) as lens,SqliteSaver.from_conn_string(str(root/'graph.db')) as saver:
    @lens.tool(approval_required=True,idempotency='REQUIRED')
    def pay():
        with (root/'effects').open('a') as f:
            f.write('x')
        return 7
    context=al.ToolCallContext(project='p',session_id='s',run_id='r',call_id='c',tool_name='pay')
    def callback(payload,*,ticket_id):
        assert payload=={'verified':True}
        return lens.approve(ticket_id=ticket_id,approved_by='host')
    builder=StateGraph(State)
    builder.add_node('pay',langgraph_node(pay,context_for=lambda state:context,callback=callback))
    builder.add_edge(START,'pay')
    builder.add_edge('pay',END)
    graph=builder.compile(checkpointer=saver)
    data=resume_command({'verified':True}) if sys.argv[2]=='resume' else {'arguments':{'idempotency_key':'one'}}
    result=graph.invoke(data,{'configurable':{'thread_id':'t'}})
    if sys.argv[2]=='start':
        assert result['__interrupt__']
    else:
        assert result['output']['result']==7
"""
    for step in ("start", "resume", "replay"):
        env = {**os.environ, "PYTHONPATH": os.pathsep.join(sys.path)}
        subprocess.run(
            [sys.executable, "-c", code, str(tmp_path), step],
            check=True,
            env=env,
            timeout=60,
        )
    assert (tmp_path / "effects").read_text() == "x"


def test_pydantic_v2_deferred(tmp_path):
    pytest.importorskip("pydantic_ai.capabilities.deferred_tool_handler")
    from pydantic_ai import Agent
    from pydantic_ai.models.test import TestModel

    from actionlens.integrations.pydantic_v2 import ActionLensCapability

    calls = []
    with closing(al.ActionLens(storage_dir=tmp_path)) as lens:

        @lens.tool(approval_required=True, idempotency="AUTO_HASH")
        def pay():
            calls.append(1)
            return "ok"

        async def resolve(_, ticket_id):
            assert lens.approve(ticket_id=ticket_id, approved_by="tester")

        cap = ActionLensCapability(
            {"pay": pay}, context_for=lambda _: ctx(), resolve=resolve
        )
        pending = asyncio.run(cap.execute(None, "pay", {}))
        assert json.loads(json.dumps(pending))["status"] == "PENDING_APPROVAL"
        agent = Agent(TestModel(), tools=[pay], capabilities=[cap])
        agent.run_sync("pay")
        assert calls == [1]
        assert asyncio.run(cap.execute(None, "pay", {}))["status"] == "SUCCESS"
        assert calls == [1]


def test_s3_multipart():
    moto = pytest.importorskip("moto")
    import boto3

    with moto.mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="actionlens-test")
        backend = al.S3BlobBackend(client, "actionlens-test")
        upload = backend.open_multipart_upload("art_test")
        parts = [
            backend.upload_part("art_test", upload, 1, b"x" * 5242880),
            backend.upload_part("art_test", upload, 2, b"last"),
        ]
        backend.complete_upload("art_test", upload, parts)
        assert backend.read_range("art_test", 5242879, 5) == b"xlast"
        backend.delete_object("art_test")
        upload = backend.open_multipart_upload("abort")
        backend.abort_upload("abort", upload)
        assert not client.list_multipart_uploads(Bucket="actionlens-test").get(
            "Uploads"
        )


def test_agents_sdk_resume(tmp_path):
    agents = pytest.importorskip("agents")
    from openai.types.responses import ResponseFunctionToolCall

    from actionlens.integrations.lifecycle import AgentsApprovalBridge

    with closing(al.ActionLens(storage_dir=tmp_path)) as lens:
        calls = []

        @lens.tool(approval_required=True, idempotency="REQUIRED")
        def pay():
            calls.append(1)
            return 4

        bridge = AgentsApprovalBridge(
            pay,
            context_for=lambda _: ctx(),
            callback=lambda data, ticket_id: lens.approve(
                ticket_id=ticket_id, approved_by="host"
            ),
        )
        tool = bridge.as_tool()
        agent = agents.Agent(name="test", tools=[tool])
        args = json.dumps({"idempotency_key": "one"})
        item = agents.ToolApprovalItem(
            agent=agent,
            raw_item=ResponseFunctionToolCall(
                arguments=args, call_id="one", name="pay", type="function_call"
            ),
        )
        wrapper = agents.RunContextWrapper(context=ctx())
        state = agents.RunState(wrapper, "input", agent)
        assert asyncio.run(tool.needs_approval(wrapper, {}, item.call_id))
        pending = asyncio.run(bridge.request(item, wrapper))
        assert not calls
        bridge.resume(
            state, item, ticket_id=pending["result"]["ticket_id"], response={}
        )
        for _ in range(2):
            assert (
                json.loads(asyncio.run(tool.on_invoke_tool(wrapper, args)))["status"]
                == "SUCCESS"
            )
        assert calls == [1]
