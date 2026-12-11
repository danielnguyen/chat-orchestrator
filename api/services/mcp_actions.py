"""Conversation adapter for CR-owned, revision-bound MCP proposals.

No approval or argument state is kept in this process. Model output can propose
arguments, but only a current user reply can confirm a persisted revision.
"""
from __future__ import annotations

import hashlib
import json
import re

from clients.mcp import _bounded_tree, _safe_result_url

_AFFIRM = frozenset({"yes", "yes please", "confirm", "confirmed", "go ahead", "do it"})
_CANCEL = frozenset({"cancel", "cancel it", "never mind", "nevermind", "no", "don't do it"})
_UNKNOWN = (
    "The change outcome is unknown. I have not retried it. "
    "Check the destination before requesting another change."
)

_RECOVERY_UNAVAILABLE = (
    "I could not safely recover or update the proposed change. "
    "No external write was attempted this turn. Its state must be checked again."
)
_COMPLETED = "The tool reported completion."
_LEGACY_COMPLETED = _COMPLETED + " Independent verification is unsupported."
_CANCELLED = "The proposed change was cancelled. Nothing was sent."
_PREVIEW_REFERENCE = re.compile(
    r"^Proposed change ([A-Za-z0-9_-]{1,160}), revision [1-9][0-9]*\.\n"
)


def recovery_reference(assistants):
    # Only canonical owner/conversation history reaches this adapter. A preview
    # must have been persisted before its exact text can authorize dispatch.
    # Keep its opaque handle, never reconstruct arguments from presentation text.
    for item in sorted(assistants, key=lambda item: item.get("created_at", ""), reverse=True):
        content = item.get("content", "")
        if content == _UNKNOWN:
            return "unknown"
        match = _PREVIEW_REFERENCE.match(content)
        if match:
            return match[1]
    return None


def terminal_reported(assistants, reference, terminal):
    # The report need not be the latest reply, but it must follow this proposal's
    # preview. An older proposal's report cannot acknowledge a newer lost reply.
    reported = False
    for item in sorted(assistants, key=lambda item: item.get("created_at", ""), reverse=True):
        content = item.get("content", "")
        match = _PREVIEW_REFERENCE.match(content)
        if match:
            return match[1] == reference and reported
        completed, separator, url = content.partition("\n")
        reported = reported or content == terminal or (
            terminal == _COMPLETED and (
                content == _LEGACY_COMPLETED
                or (completed == _COMPLETED and separator and _safe_result_url(url))
            )
        )
    return False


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
    reference = proposal["proposal_id"]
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
        retained_reference = recovery_reference(assistants)
        if retained_reference == "unknown":
            self.blocked = True
            self.answer = _UNKNOWN
            self.trace["status"] = "prior_outcome_unknown"
            return
        try:
            result = await self.request("read")
            if result["dispatch_allowed"]:
                raise ValueError("read_granted_dispatch")
            if result["status"] == "not_found" and retained_reference is not None:
                # ID-free lookup excludes consumed proposals. A missing final
                # reply must not turn a consumed write into a fresh proposal.
                self.blocked = True
                self.answer = _UNKNOWN
                self.trace["status"] = "prior_outcome_unknown"
                recovered = await self.request("read", proposal_id=retained_reference)
                if (recovered.get("proposal_id") != retained_reference
                        or recovered["dispatch_allowed"]):
                    return
                if recovered["status"] == "expired":
                    # CR returns expired only for unconsumed proposals. Never
                    # infer this from elapsed time or a missing lookup result.
                    self.blocked = False
                    self.trace["status"] = "expired"
                    self.answer = (
                        "That proposal expired without being sent. "
                        "A new change needs a new preview and confirmation."
                        if kind in {"confirm", "cancel"} else None
                    )
                    return
                terminal = {"completed": _COMPLETED, "cancelled": _CANCELLED}.get(
                    recovered["status"],
                )
                if terminal is None:
                    return
                self.trace["status"] = recovered["status"]
                if not terminal_reported(assistants, retained_reference, terminal):
                    self.answer = terminal
                    return
                # Only CR's terminal state, together with its persisted report,
                # permits a later new request. Model-written outcome prose alone
                # cannot clear an uncertain dispatch.
                self.blocked = False
                self.answer = None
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
                self.answer = _CANCELLED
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
            # Reads and confirmation cannot execute the tool. Fail closed for
            # this turn but retain the preview handle for a later scoped read.
            # execute() handles reservation/effect uncertainty separately.
            self.trace["status"] = "recovery_unavailable"
            self.answer = (
                _RECOVERY_UNAVAILABLE if retained_reference is not None or kind != "other"
                else None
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
                "items": [], "proposal_prepared": not self.blocked,
                "proposal_status": self.pending["status"] if not self.blocked else "unavailable",
                "dispatch_attempted": False}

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
                self.answer = _COMPLETED
                for item in result.get("items", [])[:5]:
                    url = _safe_result_url(item.get("result_url"))
                    if url:
                        self.answer += "\n" + url
                        break
        except Exception:
            # Includes a lost reservation or outcome response, and malformed MCP results.
            self.answer = _UNKNOWN
