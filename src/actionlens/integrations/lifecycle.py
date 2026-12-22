"""Native pause/resume adapters. The host supplies identity and authenticates callbacks."""

from __future__ import annotations

import json

from .common import ActionLensToolAdapter


def langgraph_node(tool, *, context_for, callback):
    """State contains arguments (including the same business key on every replay)."""
    from langgraph.types import interrupt

    adapter = ActionLensToolAdapter(tool, framework="langgraph", output_mode="dict")

    def node(state):
        context = context_for(state)
        args = state["arguments"]
        result = adapter.invoke(args, actionlens_context=context)
        if result["status"] == "PENDING_APPROVAL":
            ticket_id = result["result"]["ticket_id"]
            response = interrupt({"ticket_id": ticket_id, "tool_name": adapter.name})
            callback(response, ticket_id=ticket_id)
            result = adapter.invoke(args, actionlens_context=context)
        return {"output": result}

    return node


def resume_command(response):
    from langgraph.types import Command

    return Command(resume=response)


def adk_before_tool_callback(tools, *, context_for):
    """Always return a replacement result. ADK must never execute the tool a second time."""

    async def before_tool_callback(tool, args, tool_context):
        adapter = ActionLensToolAdapter(
            tools[tool.name], framework="google-adk", output_mode="dict"
        )
        return await adapter.ainvoke(args, actionlens_context=context_for(tool_context))

    return before_tool_callback


class AgentsApprovalBridge:
    """Map SDK interruptions to durable tickets, never infer approval from RunState alone."""

    def __init__(self, tool, *, context_for, callback):
        if not tool.actionlens_spec.approval_required:
            raise ValueError("an approval-gated tool is required")
        self.adapter = ActionLensToolAdapter(
            tool, framework="openai-agents", output_mode="dict"
        )
        self.context_for = context_for
        self.callback = callback

    async def needs_approval(self, ctx, arguments, call_id):
        # Pause before SDK invocation. Do not run the tool from a predicate.
        return True

    def as_tool(self):
        from agents import FunctionTool

        async def invoke(ctx, arguments):
            result = await self.adapter.ainvoke(
                json.loads(arguments), actionlens_context=self.context_for(ctx)
            )
            return json.dumps(result)

        return FunctionTool(
            name=self.adapter.name,
            description=self.adapter.description,
            params_json_schema=self.adapter.parameters_json_schema,
            on_invoke_tool=invoke,
            needs_approval=self.needs_approval,
            strict_json_schema=False,
        )

    async def request(self, item, ctx):
        if item.name != self.adapter.name:
            raise PermissionError("wrong tool")
        result = await self.adapter.ainvoke(
            json.loads(item.arguments or "{}"), actionlens_context=self.context_for(ctx)
        )
        return result

    def resume(self, state, item, *, ticket_id, response):
        lens = self.adapter.func.actionlens_runtime.lens
        ticket = lens.get_ticket(ticket_id)
        if (
            not ticket
            or ticket.tool_name != self.adapter.name
            or item.name != self.adapter.name
        ):
            raise PermissionError("ticket mismatch")
        args = json.loads(item.arguments or "{}")
        if (
            self.adapter.spec.idempotency.value == "REQUIRED"
            and args.get(self.adapter.spec.idempotency_key_param)
            != ticket.idempotency_key
        ):
            raise PermissionError("operation mismatch")
        if not self.callback(response, ticket_id=ticket_id):
            raise PermissionError("decision rejected")
        if lens.get_ticket(ticket_id).status == "APPROVED":
            state.approve(item)
        else:
            state.reject(item)
        return state


class HookBridge:
    """JSON hooks for Claude and Gemini. Verification and authorization run in the host."""

    def __init__(self, authorize):
        self.authorize = authorize

    def handle(self, payload):
        event = payload.get("hook_event_name")
        if event not in {"PreToolUse", "PostToolUse", "BeforeTool", "AfterTool"}:
            raise ValueError("unsupported hook")
        allowed = bool(payload.get("tool_name")) and self.authorize(payload) is True
        if event == "PreToolUse":
            result = {
                "hookSpecificOutput": {
                    "hookEventName": event,
                    "permissionDecision": "allow" if allowed else "deny",
                }
            }
        elif event == "PostToolUse":
            result = (
                {}
                if allowed
                else {"decision": "block", "reason": "Policy denied output"}
            )
        else:
            result = {
                "decision": "allow" if allowed else "deny",
                "reason": "ActionLens policy",
            }
        return (0 if allowed else 2), result

    def http(self, body: bytes):
        try:
            _, result = self.handle(json.loads(body))
        except Exception:
            result = {
                "continue": False,
                "decision": "deny",
                "reason": "Hook unavailable",
            }
        # Return a successful HTTP transport with an explicit denial; some hosts ignore 5xx.
        return 200, {"Content-Type": "application/json"}, json.dumps(result).encode()

    def stdio(self, stdin, stdout, stderr):
        try:
            code, result = self.handle(json.load(stdin))
        except Exception:
            code, result = (
                2,
                {"continue": False, "decision": "deny", "reason": "Hook unavailable"},
            )
        print(json.dumps(result), file=stdout)
        if code:
            print("ActionLens denied the tool request", file=stderr)
        return code
