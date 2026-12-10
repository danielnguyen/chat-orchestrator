"""Conversation adapter for CR-owned, revision-bound MCP proposals.

No approval or argument state is kept in this process. Model output can propose
arguments, but only a current user reply can confirm a persisted revision.
"""
from __future__ import annotations

import hashlib
import json
import re

from clients.mcp import _bounded_tree

_AFFIRM = frozenset({"yes", "yes please", "confirm", "confirmed", "go ahead", "do it"})
_CANCEL = frozenset({"cancel", "cancel it", "never mind", "nevermind", "no", "don't do it"})
_UNKNOWN = (
    "The change outcome is unknown. I have not retried it. "
    "Check the destination before requesting another change."
)


def reply_kind(text):
    value = re.sub(r"[.!?]+$", "", text.strip().casefold()).strip()
    return "confirm" if value in _AFFIRM else "cancel" if value in _CANCEL else "other"


def _json(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False,
                      separators=(",", ":"))


def descriptor(mcp, tool, arguments):
    # The configured gateway and exact upstream name jointly identify a tool.
    server = "gateway-" + hashlib.sha256(mcp.endpoint.encode()).hexdigest()
    binding = [server, tool.upstream_name, tool.input_json, tool.output_json, tool.effect]
    return {
        "server_id": server, "tool_name": tool.upstream_name,
        "catalog_revision": hashlib.sha256(_json(binding).encode()).hexdigest(),
        "target": tool.upstream_name, "input_schema": json.loads(tool.input_json),
        "arguments": arguments,
    }


def preview(proposal):
    value = proposal["descriptor"]
    reference = hashlib.sha256(proposal["proposal_id"].encode()).hexdigest()[:12]
    lines = [f"Proposed change {reference}, revision {proposal['revision']}.",
             f"Destination/tool: {value['target']}."]

    def render(item, path):
        if isinstance(item, dict) and item:
            for key, child in item.items():
                render(child, f"{path}.{key}" if path else key)
        elif isinstance(item, list) and item:
            for index, child in enumerate(item, 1):
                render(child, f"{path}, item {index}")
        else:
            lines.append(f"{path or 'Arguments'}: {_json(item)}")

    render(value["arguments"], "")
    if proposal["status"] == "clarification_required":
        lines.append("Some required values are missing or invalid. Please supply or correct them.")
        # Schema field names are useful; values and schemas remain private state.
        missing = set(value["input_schema"].get("required", [])) - value["arguments"].keys()
        if missing:
            lines.append("Missing fields: " + ", ".join(sorted(missing)) + ".")
    else:
        lines.append("Reply yes to apply this exact change, describe a correction, or say cancel.")
    lines.append("Nothing has been sent. This proposal expires after five minutes.")
    return "\n".join(lines)


def _validate_response(value):
    if not isinstance(value, dict) or type(value.get("dispatch_allowed")) is not bool:
        raise ValueError("invalid_proposal_response")
    if value.get("status") in {"not_found", "ambiguous"}:
        if value != {"status": value["status"], "dispatch_allowed": False}:
            raise ValueError("invalid_proposal_response")
        return value
    if (not isinstance(value.get("proposal_id"), str)
            or not 1 <= len(value["proposal_id"]) <= 160
            or type(value.get("revision")) is not int or value["revision"] < 1
            or value.get("verification_status") != "unsupported"
            or not isinstance(value.get("descriptor"), dict)):
        raise ValueError("invalid_proposal_response")
    desc = value["descriptor"]
    if (set(desc) != {"server_id", "tool_name", "catalog_revision", "target",
                      "input_schema", "arguments"}
            or not isinstance(desc["arguments"], dict)
            or not isinstance(desc["input_schema"], dict)
            or any(not isinstance(desc[key], str) for key in (
                "server_id", "tool_name", "catalog_revision", "target"))):
        raise ValueError("invalid_proposal_response")
    _bounded_tree(desc, depth=12)
    if len(_json(desc).encode()) > 65536:
        raise ValueError("invalid_proposal_response")
    return value


class MCPActions:
    def __init__(self, *, runtime, mcp, scope):
        self.runtime = runtime
        self.mcp = mcp
        self.scope = scope
        self.pending = None
        self.answer = None
        self.blocked = False
        self.changed = False
        self.trace = {"status": "not_requested", "external_call_count": 0,
                      "verification_status": "unsupported"}

    async def request(self, operation, **fields):
        result = await self.runtime.mcp_proposal(**self.scope, operation=operation, **fields)
        return _validate_response(result)

    def handle(self):
        return {key: self.pending[key] for key in ("proposal_id", "revision")}

    def current_tool(self):
        if self.pending is None:
            return None
        saved = self.pending["descriptor"]
        for tool in self.mcp.snapshot().tools:
            if tool.effect == "write" and descriptor(
                self.mcp, tool, saved["arguments"],
            ) == saved:
                return tool
        return None

    async def recover(self, *, text, recent):
        kind = reply_kind(text)
        assistants = [item for item in recent if item.get("role") == "assistant"]
        latest = max(assistants, key=lambda item: item.get("created_at", ""), default={})
        if latest.get("content") == _UNKNOWN:
            self.blocked = True
            self.answer = _UNKNOWN
            self.trace["status"] = "prior_outcome_unknown"
            return
        try:
            result = await self.request("read")
            if result["dispatch_allowed"]:
                raise ValueError("read_granted_dispatch")
            if result["status"] == "not_found":
                if kind in {"confirm", "cancel"}:
                    self.answer = (
                        "There is no current change I can confirm or cancel. "
                        "This does not establish whether an earlier change took effect."
                    )
                return
            if result["status"] == "ambiguous":
                self.blocked = True
                self.answer = "There are multiple pending changes. I cannot safely select one."
                return
            self.pending = result
            if result["status"] not in {"issued", "accepted", "clarification_required"}:
                self.blocked = True
                self.answer = _UNKNOWN
                return
            if kind == "cancel":
                cancelled = await self.request("cancel", **self.handle())
                if cancelled["status"] != "cancelled" or cancelled["dispatch_allowed"]:
                    raise ValueError("invalid_cancellation")
                self.answer = "The proposed change was cancelled. Nothing was sent."
                self.blocked = True
            elif kind == "confirm":
                if result["status"] == "clarification_required":
                    self.answer = preview(result)
                    return
                # Only server-retrieved canonical history can bind the user's yes.
                # Caller-supplied assistant text and confirmation metadata are ignored.
                if latest.get("content") != preview(result):
                    self.answer = preview(result)
                    return
                await self.execute()
        except Exception:
            self.blocked = True
            self.answer = None if kind == "other" else (
                "I could not safely recover or update the proposed change. "
                "I have not retried any external effect."
            )

    async def propose(self, tool, arguments):
        if self.blocked or self.changed or self.answer is not None:
            if self.answer is None:
                self.answer = "Write policy or pending state is unavailable. No change was sent."
            return {"status": "unavailable", "items": []}
        self.changed = True
        if tool.effect != "write":
            self.answer = "This tool has no unambiguous effect metadata. No change was sent."
            return {"status": "unavailable", "items": []}
        try:
            proposed = descriptor(self.mcp, tool, arguments)
            if self.pending is not None:
                if self.current_tool() != tool:
                    raise ValueError("catalog_changed")
                result = await self.request("revise", **self.handle(), descriptor=proposed)
                expected_revision = self.pending["revision"] + 1
                if result["proposal_id"] != self.pending["proposal_id"]:
                    raise ValueError("proposal_changed")
            else:
                result = await self.request("prepare", descriptor=proposed)
                expected_revision = 1
            if (result["descriptor"] != proposed or result["revision"] != expected_revision
                    or result["dispatch_allowed"]
                    or result["status"] not in {"issued", "clarification_required"}):
                raise ValueError("invalid_proposal")
            self.pending = result
            self.trace["status"] = result["status"]
            self.answer = preview(result)
        except Exception:
            self.blocked = True
            self.answer = "I could not save that proposed change safely. Nothing was sent."
        # Keep private descriptors/arguments out of tool-result traces and receipts.
        return {"status": "unavailable" if self.blocked else "ok",
                "items": [], "proposal_prepared": not self.blocked}

    async def execute(self):
        tool = self.current_tool()
        if tool is None:
            self.answer = "The tool or its schema changed. This proposal cannot be executed."
            self.blocked = True
            return
        saved = self.pending["descriptor"]
        snapshot = self.mcp.snapshot()
        snapshot.validate_arguments(tool.name, _json(saved["arguments"]))
        accepted = await self.request("confirm", **self.handle())
        if (accepted["status"] != "accepted" or accepted["dispatch_allowed"]
                or accepted["descriptor"] != saved
                or accepted["revision"] != self.pending["revision"]
                or accepted["proposal_id"] != self.pending["proposal_id"]):
            raise ValueError("invalid_confirmation")
        # Once reservation is attempted, every failure is uncertain; never retry.
        self.blocked = True
        self.answer = _UNKNOWN
        self.trace["status"] = "dispatch_unknown"
        try:
            if self.current_tool() != tool:
                return
            reserved = await self.request("dispatch", **self.handle(), descriptor=saved)
            if (reserved["dispatch_allowed"] is not True
                    or reserved["status"] != "dispatch_unknown"
                    or reserved["descriptor"] != saved
                    or reserved["proposal_id"] != self.pending["proposal_id"]
                    or reserved["revision"] != self.pending["revision"]):
                return
            if self.current_tool() != tool:
                return
            self.trace["external_call_count"] = 1
            result = await self.mcp.call_tool(
                snapshot, tool.name, saved["arguments"],
                request_id=self.scope["request_id"], write_reserved=True,
            )
            execution = "completed" if result.get("status") == "ok" else "unknown"
            if result.get("reason_code") in {
                "mcp_timeout", "mcp_denied", "mcp_transport", "mcp_tool_error",
                "mcp_invalid_data", "mcp_unavailable",
            }:
                self.trace["failure_reason"] = result["reason_code"]
            outcome = await self.request(
                "outcome", **self.handle(), execution_status=execution,
                verification_status="unsupported",
            )
            if (outcome["status"] != execution or outcome["dispatch_allowed"]
                    or outcome["descriptor"] != saved
                    or outcome["proposal_id"] != self.pending["proposal_id"]
                    or outcome["revision"] != self.pending["revision"]):
                return
            self.trace["status"] = execution
            if execution == "completed":
                self.answer = ("The tool reported completion. "
                               "Independent verification is unsupported.")
        except Exception:
            # Includes a lost reservation or outcome response, and malformed MCP results.
            self.answer = _UNKNOWN
