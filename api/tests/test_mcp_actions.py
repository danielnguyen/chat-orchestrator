"""Synthetic proposal protocols; real CR contract is also run by composed smoke."""
import asyncio
import copy
import json
import os
from uuid import uuid4

import httpx
import pytest
from clients.mcp import CatalogSnapshot, MCPClient
from clients.runtime import RuntimeClient
from jsonschema import Draft202012Validator
from services.mcp_actions import MCPActions, descriptor, preview, reply_kind

CASES = [
    ("spreadsheet.append", {"sheet": "fixture-sheet", "rows": [["Inspection", "✓"]]}),
    ("github.comment", {"repository": "fixture-repository", "issue": 42,
                        "body": "私密 résumé 🚀\n" * 100}),
    ("unfamiliar.apply", {"destination": "fixture-bin", "payload": [{"tags": ["α", "β"]}]}),
]


def schema_for(value):
    if isinstance(value, dict):
        return {"type": "object", "properties": {k: schema_for(v) for k, v in value.items()},
                "required": list(value), "additionalProperties": False}
    if isinstance(value, list):
        return {"type": "array", "items": schema_for(value[0])}
    return {"type": "integer" if isinstance(value, int) else "string"}


class Gateway:
    endpoint = "https://synthetic-gateway.example/mcp"

    def __init__(self, name, arguments):
        self.raw = {"name": name, "inputSchema": schema_for(arguments),
                    "annotations": {"readOnlyHint": False}}
        self.catalog = CatalogSnapshot.from_tools([self.raw])
        self.calls = []
        self.result = {"status": "ok", "items": []}

    def snapshot(self):
        return self.catalog

    async def call_tool(self, snapshot, name, arguments, *, request_id, write_reserved=False):
        assert write_reserved
        snapshot.validate_arguments(name, json.dumps(arguments))
        self.calls.append(copy.deepcopy(arguments))
        if isinstance(self.result, Exception):
            raise self.result
        return self.result


class ProposalHTTP:
    """Protocol-shaped fixture; authority/concurrency proofs also use actual CR in CI."""
    def __init__(self):
        self.value = None
        self.calls = []
        self.fail = None

    def respond(self, request):
        assert request.url.path == "/v1/capabilities/mcp-proposals"
        body = json.loads(request.content)
        self.calls.append(body)
        operation = body["operation"]
        if operation == self.fail:
            raise httpx.ReadTimeout("private transport detail")
        if operation == "read":
            if self.value is None or self.value["status"] not in {
                "issued", "accepted", "clarification_required",
            }:
                return httpx.Response(200, json={"status": "not_found", "dispatch_allowed": False})
        elif operation in {"prepare", "revise"}:
            desc = body["descriptor"]
            errors = list(Draft202012Validator(desc["input_schema"]).iter_errors(desc["arguments"]))
            self.value = {
                "proposal_id": "mcp_fixture", "revision": 1 if operation == "prepare"
                else self.value["revision"] + 1,
                "status": "clarification_required" if errors else "issued",
                "descriptor": desc, "verification_status": "unsupported",
                "dispatch_allowed": False,
            }
        else:
            if (body["revision"] != self.value["revision"]
                    or self.value["status"] in {"dispatch_unknown", "completed", "cancelled"}
                    and operation != "outcome"):
                return httpx.Response(409, json={"detail": "mcp_proposal_rejected"})
            if operation == "confirm":
                self.value["status"] = "accepted"
            elif operation == "dispatch":
                assert body["descriptor"] == self.value["descriptor"]
                assert self.value["status"] == "accepted"
                self.value["status"] = "dispatch_unknown"
                return httpx.Response(200, json={**self.value, "dispatch_allowed": True})
            elif operation == "cancel":
                self.value["status"] = "cancelled"
            elif operation == "outcome":
                self.value["status"] = body["execution_status"]
        return httpx.Response(200, json=self.value)

    def client(self):
        return RuntimeClient("https://runtime.example", None, client_factory=lambda **kw:
                             httpx.AsyncClient(**kw, transport=httpx.MockTransport(self.respond)))


def scope():
    return dict(request_id="request", owner_id="owner", conversation_id="conversation",
                surface="dev", runtime_session_id="session", runtime_turn_id="turn",
                active_persona_id="technical_architect")


@pytest.mark.parametrize("name,args", CASES)
async def test_restart_revision_exact_arguments_and_duplicate(name, args):
    backend, gateway = ProposalHTTP(), Gateway(name, args)
    runtime = backend.client()
    await runtime.open()
    first = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await first.recover(text="make a change", recent=[])
    await first.propose(gateway.catalog.tools[0], args)
    initial = first.answer
    assert not gateway.calls and "revision 1" in initial
    # New adapter and HTTP client: no process-local pending map survives.
    await runtime.close()
    runtime = backend.client()
    await runtime.open()
    second = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await second.recover(text="yes, but change the value", recent=[])
    revised = copy.deepcopy(args)
    key = next(k for k, v in revised.items() if isinstance(v, str))
    revised[key] += " corrected ✓"
    await second.propose(gateway.catalog.tools[0], revised)
    assert backend.value["revision"] == 2 and not gateway.calls
    third = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await third.recover(text="yes", recent=[{"role": "assistant", "content": initial}])
    assert not gateway.calls and third.answer == preview(backend.value)
    fourth = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await fourth.recover(text="yes", recent=[{"role": "assistant", "content": third.answer}])
    assert gateway.calls == [revised] and "unsupported" in fourth.answer
    fifth = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await fifth.recover(text="yes", recent=[{"role": "assistant", "content": third.answer}])
    assert gateway.calls == [revised] and "no current change" in fifth.answer
    assert [c["operation"] for c in backend.calls].count("dispatch") == 1
    await runtime.close()


@pytest.mark.parametrize("text", ["yes, but change it", "maybe", "yes to the other question",
                                  "yes then add another", "not yes", "cancel and replace it"])
def test_only_standalone_affirmation_can_confirm(text):
    assert reply_kind(text) == "other"


@pytest.mark.parametrize("failure", ["dispatch", "outcome", "transport", "malformed", "schema"])
async def test_unknown_outcomes_and_catalog_change_never_retry(failure):
    name, args = CASES[0]
    backend, gateway = ProposalHTTP(), Gateway(name, args)
    runtime = backend.client()
    await runtime.open()
    action = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await action.propose(gateway.catalog.tools[0], args)
    recent = [{"role": "assistant", "content": action.answer}]
    if failure in {"dispatch", "outcome"}:
        backend.fail = failure
    elif failure == "schema":
        gateway.catalog = CatalogSnapshot()
    else:
        gateway.result = TimeoutError() if failure == "transport" else {"status": "unavailable"}
    action = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await action.recover(text="yes", recent=recent)
    assert len(gateway.calls) == (failure not in {"dispatch", "schema"})
    assert "unknown" in action.answer or "cannot be executed" in action.answer
    assert "verified" not in action.answer
    await runtime.close()


async def test_missing_values_cannot_confirm_and_cancel_does_not_execute():
    name, args = CASES[1]
    backend, gateway = ProposalHTTP(), Gateway(name, args)
    runtime = backend.client()
    await runtime.open()
    action = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await action.propose(gateway.catalog.tools[0], {})
    assert "Missing fields" in action.answer
    fresh = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await fresh.recover(text="yes", recent=[{"role": "assistant", "content": action.answer}])
    assert not gateway.calls and "Missing fields" in fresh.answer
    await fresh.recover(text="cancel", recent=[])
    assert not gateway.calls and backend.value["status"] == "cancelled"
    await runtime.close()


@pytest.mark.parametrize("annotations,effect", [
    ({}, "unknown"), ({"readOnlyHint": True}, "read"),
    ({"readOnlyHint": False}, "write"),
    ({"readOnlyHint": True, "destructiveHint": True}, "unknown"),
    ({"readOnlyHint": "true"}, "unknown"),
])
async def test_effect_metadata_never_defaults_to_read(annotations, effect):
    raw = {"name": "opaque", "inputSchema": {"type": "object"}, "annotations": annotations}
    catalog = CatalogSnapshot.from_tools([raw])
    assert catalog.tools[0].effect == effect
    if effect != "read":
        gateway = MCPClient("https://synthetic.example/mcp")
        result = await gateway.call_tool(catalog, catalog.tools[0].name, {}, request_id="denied")
        assert result["status"] == "unavailable"  # No connection attempted.


@pytest.mark.skipif(not os.getenv("MCP_COMPOSED_CONTRACT"), reason="actual CR runs in composed CI")
@pytest.mark.parametrize("name,args", CASES)
async def test_actual_cr_http_contract(name, args):
    # Existing disposable topology only; this never contacts an MCP backend.
    runtime = RuntimeClient("http://runtime:8000", None)
    await runtime.open()
    gateway = Gateway(name, args)
    current = None
    base = dict(owner_id="mcp-fixture-" + uuid4().hex,
                conversation_id="mcp-fixture-" + uuid4().hex, surface="dev")

    async def next_turn():
        nonlocal current
        if current:
            await runtime._post("/v1/runtime/turns/complete", json={
                "request_id": uuid4().hex, "runtime_session_id": current["runtime_session_id"],
                "runtime_turn_id": current["runtime_turn_id"], "turn_status": "completed",
            })
        request = {**base, "request_id": uuid4().hex}
        data = await runtime._post("/v1/runtime/turns/start", json=request)
        current = {**request, "active_persona_id": "technical_architect",
                   "runtime_session_id": data["runtime_session"]["runtime_session_id"],
                   "runtime_turn_id": data["runtime_turn"]["runtime_turn_id"]}
        return current

    action = MCPActions(runtime=runtime, mcp=gateway, scope=await next_turn())
    await action.recover(text="prepare", recent=[])
    await action.propose(gateway.catalog.tools[0], {})
    assert action.pending["status"] == "clarification_required"
    action = MCPActions(runtime=runtime, mcp=gateway, scope=await next_turn())
    await action.recover(text="correct", recent=[])
    await action.propose(gateway.catalog.tools[0], args)
    assert action.pending["revision"] == 2 and not gateway.calls
    recent = [{"role": "assistant", "content": action.answer}]
    fresh_scope = await next_turn()
    contenders = [MCPActions(runtime=runtime, mcp=gateway, scope=fresh_scope) for _ in range(3)]
    await asyncio.gather(*(c.recover(text="yes", recent=recent) for c in contenders))
    assert gateway.calls == [args]
    persisted = await runtime.mcp_proposal(**fresh_scope, operation="read", **action.handle())
    assert persisted["status"] == "completed"
    assert persisted["descriptor"] == descriptor(gateway, gateway.catalog.tools[0], args)
    assert persisted["verification_status"] == "unsupported"
    absent = await runtime.mcp_proposal(**fresh_scope, operation="read")
    assert absent == {"status": "not_found", "dispatch_allowed": False}
    for changed_scope in ({"owner_id": "another-owner"}, {"conversation_id": "another-thread"},
                          {"runtime_session_id": "another-session"}):
        with pytest.raises(httpx.HTTPStatusError) as denied:
            await runtime.mcp_proposal(**{**fresh_scope, **changed_scope}, operation="read")
        assert denied.value.response.status_code == 409
    with pytest.raises(httpx.HTTPStatusError):
        await runtime.mcp_proposal(**fresh_scope, operation="dispatch", **action.handle(),
                                   descriptor=persisted["descriptor"])
    # Ambiguity never chooses the latest pending action.
    later = await next_turn()
    for _ in range(2):
        await runtime.mcp_proposal(**{**later, "request_id": uuid4().hex}, operation="prepare",
                                   descriptor=persisted["descriptor"])
    ambiguous = await runtime.mcp_proposal(**later, operation="read")
    assert ambiguous == {"status": "ambiguous", "dispatch_allowed": False}
    await runtime.close()


@pytest.mark.parametrize("state", ["ambiguous", "accepted", "expired", "dispatch_unknown"])
async def test_recovery_never_inherits_approval(state):
    name, args = CASES[0]
    backend, gateway = ProposalHTTP(), Gateway(name, args)
    runtime = backend.client()
    await runtime.open()
    action = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await action.propose(gateway.catalog.tools[0], args)
    saved = copy.deepcopy(backend.value)
    saved["status"] = state
    if state == "ambiguous":
        saved = {"status": "ambiguous", "dispatch_allowed": False}

    async def read(**kwargs):
        assert kwargs["operation"] == "read"
        return saved

    runtime.mcp_proposal = read
    recovered = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await recovered.recover(text="maybe", recent=[])
    assert not gateway.calls
    if state != "accepted":
        assert recovered.blocked
    else:
        assert recovered.answer is None
    await runtime.close()


async def test_uncertain_history_prevents_automatic_replacement():
    from services.mcp_actions import _UNKNOWN

    name, args = CASES[0]
    backend, gateway = ProposalHTTP(), Gateway(name, args)
    runtime = backend.client()
    await runtime.open()
    action = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await action.recover(text="try that again", recent=[{"role": "assistant", "content": _UNKNOWN}])
    await action.propose(gateway.catalog.tools[0], args)
    assert action.answer == _UNKNOWN and not backend.calls and not gateway.calls
    await runtime.close()
