"""Optional PydanticAI v2 integration. Only native SDK code raises ApprovalRequired."""

from __future__ import annotations

from pydantic_ai.capabilities import HandleDeferredToolCalls
from pydantic_ai.exceptions import ApprovalRequired
from pydantic_ai.tools import DeferredToolResults

from .common import ActionLensToolAdapter


class ActionLensCapability(HandleDeferredToolCalls):
    def __init__(self, tools, *, context_for, resolve):
        super().__init__(handler=self._resolve)
        self.adapters = {
            name: ActionLensToolAdapter(
                tool, framework="pydantic-ai", output_mode="dict"
            )
            for name, tool in tools.items()
        }
        self.context_for = context_for
        self.resolve = resolve

    async def execute(self, ctx, name, arguments):
        # This method is the durable boundary. Pending approvals are serializable values.
        return await self.adapters[name].ainvoke(
            arguments, actionlens_context=self.context_for(ctx)
        )

    async def wrap_tool_execute(self, ctx, *, call, tool_def, args, handler):
        if call.tool_name not in self.adapters:
            return await handler(args)
        result = await self.execute(ctx, call.tool_name, call.args_as_dict())
        if result["status"] == "PENDING_APPROVAL":
            raise ApprovalRequired(metadata=result["result"])
        return result

    async def _resolve(self, ctx, requests):
        approvals = {}
        for call in requests.approvals:
            if call.tool_name not in self.adapters:
                continue
            ticket_id = requests.metadata.get(call.tool_call_id, {}).get("ticket_id")
            if not ticket_id:
                continue
            await self.resolve(ctx, ticket_id)
            ticket = self.adapters[
                call.tool_name
            ].func.actionlens_runtime.lens.get_ticket(ticket_id)
            if ticket and ticket.status in {"APPROVED", "DENIED"}:
                approvals[call.tool_call_id] = ticket.status == "APPROVED"
        return DeferredToolResults(approvals=approvals) if approvals else None
