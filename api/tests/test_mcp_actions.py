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
from mcp import types
from services.mcp_actions import MCPActions, descriptor, preview, reply_kind

RESULT_URLS = [
    "https://sheets.example/doc/fixture-sheet#range=A1",
    "https://github.com/owner/project/issues/42#issuecomment-123",
    "https://unfamiliar.example/changes/123",
]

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
        self.result = MCPClient._project(types.CallToolResult(content=[types.TextContent(
            type="text", text=json.dumps({"html_url": RESULT_URLS[
                next(i for i, case in enumerate(CASES) if case[0] == name)
            ]}),
        )]), self.catalog.tools[0].name)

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
        if self.fail == "denied":
            return httpx.Response(403, json={"detail": "mcp_write_policy_denied"})
        if operation == "read" and self.fail == "ambiguous":
            return httpx.Response(200, json={"status": "ambiguous", "dispatch_allowed": False})
        if operation == "confirm" and self.fail == "accepted_response_lost":
            self.value["status"] = "accepted"
            raise httpx.ReadTimeout("private transport detail")
        if operation == "confirm" and self.fail == "expire_confirm":
            self.value["status"] = "expired"
            return httpx.Response(409, json={"detail": "mcp_proposal_rejected"})
        if operation == self.fail:
            raise httpx.ReadTimeout("private transport detail")
        if operation == "read":
            if body.get("proposal_id"):
                if self.value is None or body["proposal_id"] != self.value["proposal_id"]:
                    return httpx.Response(409, json={"detail": "mcp_proposal_rejected"})
                return httpx.Response(200, json=self.value)
            if self.value is None or self.value["status"] not in {
                "issued", "accepted", "clarification_required",
            }:
                return httpx.Response(200, json={"status": "not_found", "dispatch_allowed": False})
        elif operation in {"prepare", "revise"}:
            desc = body["descriptor"]
            errors = list(Draft202012Validator(desc["input_schema"]).iter_errors(desc["arguments"]))
            self.value = {
                "proposal_id": (self.value["proposal_id"] if operation == "revise" else
                                "mcp_fixture" if self.value is None else "mcp_" + uuid4().hex),
                "revision": 1 if operation == "prepare"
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
@pytest.mark.asyncio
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
    assert gateway.calls == [revised]
    assert fourth.answer == (
        "The tool reported completion.\n" + gateway.result["items"][0]["result_url"]
    )
    assert fourth.trace["verification_status"] == "unsupported"
    fifth = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await fifth.recover(text="yes", recent=[{"role": "assistant", "content": third.answer}])
    assert gateway.calls == [revised] and "reported completion" in fifth.answer
    assert [c["operation"] for c in backend.calls].count("dispatch") == 1
    await runtime.close()


@pytest.mark.parametrize("text", ["yes, but change it", "maybe", "yes to the other question",
                                  "yes then add another", "not yes", "cancel and replace it"])
def test_only_standalone_affirmation_can_confirm(text):
    assert reply_kind(text) == "other"


@pytest.mark.parametrize("failure", ["dispatch", "outcome", "transport", "malformed", "schema"])
@pytest.mark.asyncio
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


@pytest.mark.asyncio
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
@pytest.mark.asyncio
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
@pytest.mark.asyncio
async def test_actual_cr_http_contract(name, args, tmp_path):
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
    # Lose CO's final reply after reservation: ID-free lookup excludes this
    # consumed proposal, but canonical preview history still retains its handle.
    lost = MCPActions(runtime=runtime, mcp=gateway, scope=await next_turn())
    await lost.propose(gateway.catalog.tools[0], args)
    retained_history = [{"role": "assistant", "content": lost.answer}]
    dispatch_scope = await next_turn()
    await runtime.mcp_proposal(**dispatch_scope, operation="confirm", **lost.handle())
    reserved = await runtime.mcp_proposal(
        **dispatch_scope, operation="dispatch", **lost.handle(),
        descriptor=lost.pending["descriptor"],
    )
    assert reserved["dispatch_allowed"]
    recovery_scope = await next_turn()
    absent = await runtime.mcp_proposal(**recovery_scope, operation="read")
    assert absent == {"status": "not_found", "dispatch_allowed": False}
    recovered = MCPActions(runtime=runtime, mcp=gateway, scope=recovery_scope)
    await recovered.recover(text="try the same change again", recent=retained_history)
    assert recovered.blocked and "unknown" in recovered.answer
    await recovered.propose(gateway.catalog.tools[0], args)
    assert gateway.calls == [args]
    still_absent = await runtime.mcp_proposal(**recovery_scope, operation="read")
    assert still_absent == absent
    # Ambiguity never chooses the latest pending action.
    later = await next_turn()
    for _ in range(2):
        await runtime.mcp_proposal(**{**later, "request_id": uuid4().hex}, operation="prepare",
                                   descriptor=persisted["descriptor"])
    ambiguous = await runtime.mcp_proposal(**later, operation="read")
    assert ambiguous == {"status": "ambiguous", "dispatch_allowed": False}
    # Exercise the actual orchestration selection path with durable BMS messages,
    # not hand-supplied previews. Only provider choices and external effects are synthetic.
    from clients.memory_store import MemoryStoreClient
    from services.orchestrate import orchestrate_chat
    from test_orchestrate_flow import (
        SequenceLiteLLM,
        _base_payload,
        _mcp_route_files,
        _ordinary_call,
        _ordinary_completion,
    )

    memory = MemoryStoreClient("http://bms:8000", "smoke-memory-key")
    await memory.open()
    try:
        owner = "mcp-history-" + uuid4().hex
        # Let ordinary admission create the first thread and register its surface.
        # Supplying a fresh BMS-only thread correctly fails continuation admission.
        conversation_id = None
        rules, models = _mcp_route_files(tmp_path)
        gateway = Gateway(name, args)
        tool = gateway.catalog.tools[0].name
        corrected = copy.deepcopy(args)
        key = next(k for k, value in corrected.items() if isinstance(value, str))
        corrected[key] += " corrected"
        final = {"choices": [{"message": {"content": "Scripted provider response."}}]}
        for text, completions, expected_text in [
            ("Prepare the requested change.", [
                _ordinary_completion(_ordinary_call(
                    "discover_mcp_tools", {"names": [tool]}, "load")),
                _ordinary_completion(_ordinary_call(tool, args, "prepare")), final,
            ], "revision 1"),
            ("Yes, but correct the requested field.", [
                _ordinary_completion(_ordinary_call(tool, corrected, "revise")), final,
            ], "revision 2"),
            ("yes", [], "reported completion"),
            ("yes", [], "no current change"),
        ]:
            result = await orchestrate_chat(
                payload=_base_payload(owner_id=owner, conversation_id=conversation_id,
                                      client_id="fixture", surface="dev",
                                      messages=[{"role": "user", "content": text}]),
                memory_store=memory, runtime=runtime, mcp=gateway,
                litellm=SequenceLiteLLM(completions), rules_path=str(rules),
                model_registry_path=str(models), allow_manual_override=True,
                request_id=uuid4().hex, memory_hygiene_enabled=True,
            )
            assert result["status"] != "failed", result
            conversation_id = result["conversation_id"]
            bundle = await memory.retrieve_bundle(
                request_id=uuid4().hex, conversation_id=conversation_id,
                owner_id=owner, query="yes", retrieval={"scope": "conversation"},
            )
            saved = [item for item in bundle["bundle"]["recent"]
                     if item["role"] == "assistant" and item["content"] == result["answer"]]
            assert saved
            assert all(item["freshness_state"] == "unknown_freshness"
                       and item["durable_status"] is None and item["memory_id"] is None
                       and item["evidence_role"] == "canonical" for item in saved)
            assert expected_text in result["answer"]
            assert gateway.calls == ([] if expected_text.startswith("revision") else [corrected])
    finally:
        await memory.close()
        await runtime.close()


@pytest.mark.parametrize("state", ["ambiguous", "accepted", "expired", "dispatch_unknown"])
@pytest.mark.asyncio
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


@pytest.mark.asyncio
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


@pytest.mark.parametrize("name,args", CASES)
@pytest.mark.parametrize("loss", ["before_effect", "after_effect", "outcome", "final_reply"])
@pytest.mark.asyncio
async def test_lost_final_reply_cannot_prepare_replacement(name, args, loss):
    from services.mcp_actions import _COMPLETED, _UNKNOWN

    backend, gateway = ProposalHTTP(), Gateway(name, args)
    runtime = backend.client()
    await runtime.open()
    action = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await action.propose(gateway.catalog.tools[0], args)
    # This is all BMS retains if the confirming process disappears. An unrelated
    # later reply must not conceal the unresolved proposal either.
    history = [
        {"role": "assistant", "content": action.answer, "created_at": "1"},
        {"role": "assistant", "content": "An unrelated answer", "created_at": "2"},
    ]
    if loss in {"before_effect", "after_effect"}:
        await runtime.mcp_proposal(**scope(), operation="confirm", **action.handle())
        reserved = await runtime.mcp_proposal(
            **scope(), operation="dispatch", **action.handle(),
            descriptor=action.pending["descriptor"],
        )
        assert reserved["dispatch_allowed"]
        if loss == "after_effect":
            await gateway.call_tool(gateway.catalog, gateway.catalog.tools[0].name,
                                    args, request_id="lost-process", write_reserved=True)
    else:
        backend.fail = "outcome" if loss == "outcome" else None
        await action.execute()
    await runtime.close()
    backend.fail = None
    runtime = backend.client()
    await runtime.open()
    recovered = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await recovered.recover(text="That timed out; try the same change again", recent=history)
    assert recovered.blocked
    assert recovered.answer == (_COMPLETED if loss == "final_reply" else _UNKNOWN)
    await recovered.propose(gateway.catalog.tools[0], args)
    another = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await another.recover(text="yes", recent=history)
    assert len(gateway.calls) == (loss != "before_effect")
    assert sum(call["operation"] == "prepare" for call in backend.calls) == 1
    assert sum(call["operation"] == "dispatch" for call in backend.calls) == 1
    assert any(call.get("proposal_id") == "mcp_fixture" and call["operation"] == "read"
               for call in backend.calls)
    await runtime.close()


@pytest.mark.parametrize("reference", ["mcp_expired_or_different_scope", "0123456789ab"])
@pytest.mark.asyncio
async def test_unresolvable_canonical_preview_blocks_replacement(reference):
    from services.mcp_actions import _RECOVERY_UNAVAILABLE

    name, args = CASES[0]
    backend, gateway = ProposalHTTP(), Gateway(name, args)
    runtime = backend.client()
    await runtime.open()
    action = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await action.recover(text="try again", recent=[{
        "role": "assistant", "content": f"Proposed change {reference}, revision 1.\nDestination",
    }])
    await action.propose(gateway.catalog.tools[0], args)
    assert action.answer == _RECOVERY_UNAVAILABLE and action.blocked and not gateway.calls
    assert all(call["operation"] == "read" for call in backend.calls)
    await runtime.close()


@pytest.mark.parametrize("receipt", [
    "The tool reported completion.",
    "The tool reported completion. Independent verification is unsupported.",
    "The tool reported completion.\nhttps://example.com/result",
])
@pytest.mark.parametrize("state", ["dispatch_unknown", "completed", "cancelled"])
@pytest.mark.parametrize("role", ["assistant", "user"])
@pytest.mark.asyncio
async def test_completion_prose_cannot_clear_unconfirmed_runtime_outcome(state, receipt, role):
    from services.mcp_actions import _CANCELLED, _UNKNOWN

    name, args = CASES[0]
    backend, gateway = ProposalHTTP(), Gateway(name, args)
    runtime = backend.client()
    await runtime.open()
    action = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await action.propose(gateway.catalog.tools[0], args)
    backend.value["status"] = state
    recent = [
        {"role": "assistant", "content": action.answer, "created_at": "1"},
        {"role": role, "content": _CANCELLED if state == "cancelled" else receipt,
         "created_at": "2"},
    ]
    recent.extend([
        {"role": "assistant", "content": "Four.", "created_at": "3"},
        {"role": "assistant", "content": "Six.", "created_at": "4"},
    ])
    recovered = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await recovered.recover(text="make a new change", recent=recent)
    if state == "dispatch_unknown":
        assert recovered.blocked and recovered.answer == _UNKNOWN
    elif role == "user":
        assert recovered.blocked
        assert recovered.answer == (
            _CANCELLED if state == "cancelled" else "The tool reported completion."
        )
    else:
        assert not recovered.blocked and recovered.answer is None
    assert not gateway.calls
    await runtime.close()


@pytest.mark.parametrize("state", ["completed", "cancelled"])
@pytest.mark.asyncio
async def test_older_report_cannot_acknowledge_new_proposal(state):
    from services.mcp_actions import _CANCELLED, _COMPLETED

    name, args = CASES[0]
    backend, gateway = ProposalHTTP(), Gateway(name, args)
    runtime = backend.client()
    await runtime.open()
    first = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await first.propose(gateway.catalog.tools[0], args)
    terminal = _COMPLETED if state == "completed" else _CANCELLED
    backend.value["status"] = state
    history = [
        {"role": "assistant", "content": first.answer, "created_at": "1"},
        {"role": "assistant", "content": terminal, "created_at": "2"},
    ]
    new = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await new.recover(text="make a new change", recent=history)
    await new.propose(gateway.catalog.tools[0], args)
    assert new.pending["proposal_id"] != first.pending["proposal_id"]
    history.extend([
        {"role": "assistant", "content": new.answer, "created_at": "3"},
        {"role": "assistant", "content": "Unrelated answer", "created_at": "4"},
    ])
    backend.value["status"] = state  # New outcome persisted in CR, reply lost.
    recovered = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await recovered.recover(text="try again", recent=history)
    assert recovered.blocked and recovered.answer == terminal
    await recovered.propose(gateway.catalog.tools[0], args)
    assert sum(call["operation"] == "prepare" for call in backend.calls) == 2
    assert not gateway.calls
    await runtime.close()


@pytest.mark.parametrize("text", ["yes", "cancel", "What is two plus two?", "make a new change"])
@pytest.mark.asyncio
async def test_confirmed_expiry_allows_chat_and_new_proposal(text):
    name, args = CASES[0]
    backend, gateway = ProposalHTTP(), Gateway(name, args)
    runtime = backend.client()
    await runtime.open()
    first = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await first.propose(gateway.catalog.tools[0], args)
    history = [{"role": "assistant", "content": first.answer, "created_at": "1"}]
    backend.value["status"] = "expired"
    recovered = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await recovered.recover(text=text, recent=history)
    assert not recovered.blocked and recovered.trace["status"] == "expired"
    if text in {"yes", "cancel"}:
        assert "expired without being sent" in recovered.answer
        history.append({"role": "assistant", "content": recovered.answer, "created_at": "2"})
    else:
        assert recovered.answer is None
    new = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await new.recover(text="make a new change", recent=history)
    await new.propose(gateway.catalog.tools[0], args)
    assert new.pending["proposal_id"] != first.pending["proposal_id"]
    assert new.pending["revision"] == 1 and "Reply yes" in new.answer
    assert not gateway.calls
    assert not any(call["operation"] in {"confirm", "dispatch"} for call in backend.calls)
    await runtime.close()


@pytest.mark.parametrize("state", ["dispatch_unknown", "unknown"])
@pytest.mark.asyncio
async def test_claimed_expiry_cannot_clear_uncertain_dispatch(state):
    from services.mcp_actions import _UNKNOWN

    name, args = CASES[0]
    backend, gateway = ProposalHTTP(), Gateway(name, args)
    runtime = backend.client()
    await runtime.open()
    first = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await first.propose(gateway.catalog.tools[0], args)
    backend.value["status"] = state
    # A timestamp or conversational claim is not evidence of unconsumed expiry.
    backend.value["expires_at"] = "2000-01-01T00:00:00Z"
    history = [
        {"role": "assistant", "content": first.answer, "created_at": "1"},
        {"role": "assistant", "content": "The proposal expired without being sent.",
         "created_at": "2"},
    ]
    recovered = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await recovered.recover(text="It expired, make a new change", recent=history)
    await recovered.propose(gateway.catalog.tools[0], args)
    assert recovered.blocked and recovered.answer == _UNKNOWN and not gateway.calls
    assert sum(call["operation"] == "prepare" for call in backend.calls) == 1
    await runtime.close()


@pytest.mark.parametrize("failure", ["read", "confirm", "expire_confirm", "accepted_response_lost"])
@pytest.mark.asyncio
async def test_predispatch_failure_can_recover_authoritative_state(failure):
    from services.mcp_actions import _RECOVERY_UNAVAILABLE

    name, args = CASES[0]
    backend, gateway = ProposalHTTP(), Gateway(name, args)
    runtime = backend.client()
    await runtime.open()
    first = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await first.propose(gateway.catalog.tools[0], args)
    history = [{"role": "assistant", "content": first.answer, "created_at": "1"}]
    backend.fail = failure
    failed = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await failed.recover(text="yes", recent=history)
    assert failed.blocked and failed.answer == _RECOVERY_UNAVAILABLE
    assert failed.trace["status"] == "recovery_unavailable"
    await failed.propose(gateway.catalog.tools[0], args)
    assert not gateway.calls
    history.append({"role": "assistant", "content": failed.answer, "created_at": "2"})
    backend.fail = None
    calls_before = len(backend.calls)
    recovered = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await recovered.recover(text="an ordinary question", recent=history)
    assert len(backend.calls) > calls_before
    assert not recovered.blocked and recovered.answer is None
    if failure != "expire_confirm":
        # Recovery is not confirmation: yes first re-shows the exact preview.
        await recovered.recover(text="yes", recent=history)
        assert recovered.answer == preview(backend.value) and not gateway.calls
    assert not any(call["operation"] == "dispatch" for call in backend.calls)
    await runtime.close()


@pytest.mark.parametrize("state", ["dispatch_unknown", "unknown"])
@pytest.mark.asyncio
async def test_restored_read_cannot_clear_uncertain_effect(state):
    from services.mcp_actions import _RECOVERY_UNAVAILABLE, _UNKNOWN

    name, args = CASES[0]
    backend, gateway = ProposalHTTP(), Gateway(name, args)
    runtime = backend.client()
    await runtime.open()
    first = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await first.propose(gateway.catalog.tools[0], args)
    history = [{"role": "assistant", "content": first.answer, "created_at": "1"}]
    backend.value["status"] = state
    backend.fail = "read"
    failed = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await failed.recover(text="try again", recent=history)
    assert failed.answer == _RECOVERY_UNAVAILABLE and failed.blocked
    history.append({"role": "assistant", "content": failed.answer, "created_at": "2"})
    backend.fail = None
    recovered = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
    await recovered.recover(text="try again", recent=history)
    await recovered.propose(gateway.catalog.tools[0], args)
    assert recovered.answer == _UNKNOWN and recovered.blocked and not gateway.calls
    assert sum(call["operation"] == "prepare" for call in backend.calls) == 1
    assert not any(call["operation"] == "dispatch" for call in backend.calls)
    await runtime.close()


@pytest.mark.parametrize("receipt", [
    "Done.", "https://example.com/result", "The tool reported completion. Extra prose.",
    "The tool reported completion.\nhttps://example.com/result\nhttps://evil.example/",
    "The tool reported completion.\nhttps://user:password@example.com/result",
    "The tool reported completion.\n[Result](https://example.com/result)",
])
def test_arbitrary_prose_and_links_are_not_terminal_receipts(receipt):
    from services.mcp_actions import _COMPLETED, terminal_reported

    assert not terminal_reported([
        {"content": "Proposed change mcp_fixture, revision 1.\nDestination", "created_at": "1"},
        {"content": receipt, "created_at": "2"},
    ], "mcp_fixture", _COMPLETED)


@pytest.mark.parametrize("url,visible", [
    (None, False),
    ("https://storage.example/container/result.txt?sv=2026-01-01&sp=r&se=2027-01-01"
     "&sig=synthetic-signing-secret", False),
    ("https://storage.example/result?%73%69%67=synthetic-signing-secret", False),
    ("https://storage.example/result#SIG=synthetic-signing-secret", False),
    ("https://example.com/result?version=2&design=compact&signal=ready#range=A1", True),
])
@pytest.mark.asyncio
async def test_result_link_is_filtered_before_completion_and_recovers(url, visible):
    from services.mcp_actions import _COMPLETED

    name, args = CASES[0]
    backend, gateway = ProposalHTTP(), Gateway(name, args)
    gateway.result = MCPClient._project(types.CallToolResult(content=[types.TextContent(
        type="text", text=json.dumps({"url": url}) if url else "Completed",
    )]), gateway.catalog.tools[0].name)
    assert gateway.result["items"][0]["result_url"] == (url if visible else None)
    runtime = backend.client()
    await runtime.open()
    try:
        action = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
        await action.propose(gateway.catalog.tools[0], args)
        history = [{"role": "assistant", "content": action.answer, "created_at": "1"}]
        action = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
        await action.recover(text="yes", recent=history)
        assert action.answer == _COMPLETED + ("\n" + url if visible else "")
        assert "synthetic-signing-secret" not in action.answer
        assert backend.value["status"] == "completed"
        history.append({"role": "assistant", "content": action.answer, "created_at": "2"})
        recovered = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
        await recovered.recover(text="yes", recent=history)
        assert "no current change" in recovered.answer
        assert gateway.calls == [args]
    finally:
        await runtime.close()


class ConversationalMemoryHTTP:
    """BMS-shaped failure injection, not proof of actual PostgreSQL persistence."""
    def __init__(self):
        self.calls, self.payload, self.proof = [], None, None
        self.failure, self.mutate = None, None
        self.memory_id = str(uuid4())

    def respond(self, request):
        from hashlib import sha256

        self.calls.append((request.method, request.url.path))
        if request.url.path.endswith('/evaluate'):
            body = json.loads(request.content)
            assert body['persist_decision'] is False
            assert set(body['candidate']) == {'summary', 'explicit_instruction'}
            return httpx.Response(200, json={
                'request_id': body['request_id'], 'owner_id': body['owner_id'],
                'decision': 'promote', 'decision_record': None,
                'target_memory_type': 'procedural' if 'workflow' in body['candidate']['summary']
                else 'core',
            })
        if request.method == 'POST':
            body = json.loads(request.content)
            assert request.url.path == '/v1/internal/memory/promote'
            assert request.headers['x-request-id'] == body['request_id']
            assert request.headers['x-api-key'] == 'synthetic-key'
            assert 'x-bms-memory-bridge-key' not in request.headers
            assert set(body) == {'request_id', 'owner_id', 'memory_type', 'summary',
                                 'source_refs', 'conversational_save'}
            assert set(body['conversational_save']) == {
                'conversation_id', 'confirmation_message_id', 'confirmation_text',
                'approved_summary', 'proposal_id', 'proposal_revision',
                'confirmed', 'action_permitted',
            }
            if self.failure == 'before_commit':
                raise httpx.ReadTimeout('private confirmation and fact')
            if self.failure == 'rejected':
                return httpx.Response(403, json={'detail': 'private confirmation and fact'})
            self.payload = copy.deepcopy(body)
            confirmation = body['conversational_save']
            self.proof = {
                'schema_version': 'bms-conversation-save/v1',
                'memory_id': self.memory_id, 'version_digest': 'a' * 64,
                **{k: body[k] for k in ('request_id', 'owner_id', 'summary', 'memory_type')},
                **{k: confirmation[k] for k in ('conversation_id', 'confirmation_message_id',
                                               'proposal_id', 'proposal_revision')},
                'source_ref': confirmation['confirmation_message_id'],
                'confirmation_digest': sha256(
                    confirmation['confirmation_text'].encode(),
                ).hexdigest(),
                'content_digest': sha256(json.dumps(
                    {k: body[k] for k in ('summary', 'memory_type', 'source_refs')},
                    sort_keys=True, separators=(',', ':'), ensure_ascii=True,
                ).encode()).hexdigest(),
            }
            if self.failure == 'after_commit':
                raise httpx.ReadTimeout('private confirmation and fact')
            return httpx.Response(200, json={
                'request_id': body['request_id'], 'memory': {'memory_id': self.memory_id},
                'proof': None if self.failure == 'null_proof' else self.proof,
            })
        assert request.method == 'GET'
        if self.failure == 'lookup_unavailable':
            return httpx.Response(503, json={'detail': 'private confirmation and fact'})
        if self.proof is None:
            return httpx.Response(404, json={'detail': 'not found'})
        proof = copy.deepcopy(self.proof)
        if self.mutate:
            proof = self.mutate(proof)
        return httpx.Response(200, json=proof)

    def client(self):
        from clients.memory_store import MemoryStoreClient

        client = MemoryStoreClient('https://synthetic-bms.example', 'synthetic-key')
        client._new_client = lambda: httpx.AsyncClient(transport=httpx.MockTransport(self.respond))
        return client


def local_scope():
    return {**scope(), 'conversation_id': '00000000-0000-4000-8000-000000000001'}


def confirmation_history(answer, text='yes'):
    return [
        {'role': 'assistant', 'content': answer, 'created_at': '1'},
        {'role': 'user', 'message_id': '00000000-0000-4000-8000-000000000002',
         'content': text, 'created_at': '2'},
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', [None, 'before_commit', 'after_commit', 'rejected',
                                    'null_proof', 'lookup_unavailable', 'outcome', 'final_reply'])
async def test_local_save_exact_binding_and_read_only_recovery(failure, caplog):
    from services.mcp_actions import _SAVE_REJECTED, _SAVE_UNKNOWN, _SAVED, LOCAL_SAVE_TOOL

    backend, storage = ProposalHTTP(), ConversationalMemoryHTTP()
    runtime, memory = backend.client(), storage.client()
    await runtime.open()
    await memory.open()
    try:
        action = MCPActions(runtime=runtime, mcp=None, memory_store=memory, scope=local_scope())
        await action.propose(LOCAL_SAVE_TOOL, {'fact': 'The synthetic telescope is blue.'})
        initial = action.answer
        assert 'core' in initial and 'The synthetic telescope is blue.' in initial
        assert backend.value['descriptor']['server_id'] == 'local-memory-store'
        corrected = MCPActions(runtime=runtime, mcp=None, memory_store=memory, scope=local_scope())
        await corrected.recover(
            text='Yes, but make it a workflow.', recent=confirmation_history(initial),
        )
        await corrected.propose(LOCAL_SAVE_TOOL, {'fact': 'The synthetic workflow starts Tuesday.'})
        assert corrected.pending['revision'] == 2
        history = confirmation_history(corrected.answer)
        assert not any(path.endswith('/promote') for _, path in storage.calls)
        storage.failure = failure
        backend.fail = 'outcome' if failure == 'outcome' else None
        action = MCPActions(runtime=runtime, mcp=None, memory_store=memory, scope=local_scope(),
                            confirmation=history[-1])
        await action.recover(text='yes', recent=history)
        if failure in {None, 'after_commit', 'outcome', 'final_reply'}:
            assert action.answer.startswith(_SAVED)
            assert action.trace['verification_status'] == 'verified'
        elif failure == 'rejected':
            assert action.answer == _SAVE_REJECTED
        else:
            assert action.answer == _SAVE_UNKNOWN
        assert sum(call['operation'] == 'confirm' for call in backend.calls) == 1
        assert sum(call['operation'] == 'dispatch' for call in backend.calls) == 1
        assert sum(path.endswith('/promote') for _, path in storage.calls) == 1
        if storage.payload:
            assert storage.payload == action.save_payload(history[-1])
            assert storage.payload['memory_type'] == 'procedural'
            assert storage.payload['conversational_save']['proposal_revision'] == 2
        storage.failure, backend.fail = None, None
        recovered = MCPActions(runtime=runtime, mcp=None, memory_store=memory, scope=local_scope())
        await recovered.recover(text='The response was lost; try that again.', recent=history)
        assert recovered.blocked
        from services.mcp_actions import prior_save_report

        expected = _SAVE_UNKNOWN if failure in {'before_commit', 'rejected'} else _SAVED
        assert recovered.answer == prior_save_report(backend.value['proposal_id'], expected)
        await recovered.propose(LOCAL_SAVE_TOOL, {'fact': 'The synthetic telescope is blue.'})
        assert sum(path.endswith('/promote') for _, path in storage.calls) == 1
        assert sum(call['operation'] == 'dispatch' for call in backend.calls) == 1
        assert 'private confirmation and fact' not in caplog.text
        if expected == _SAVED:
            if failure != 'outcome':
                backend.value['status'] = 'completed'
            history.append({'role': 'assistant', 'content': recovered.answer, 'created_at': '3'})
            reads_before = len(backend.calls), len(storage.calls)
            ordinary = MCPActions(
                runtime=runtime, mcp=None, memory_store=memory, scope=local_scope(),
            )
            await ordinary.recover(text='What is two plus two?', recent=history)
            assert ordinary.answer is None
            assert ordinary.deferred_recovery
            assert (len(backend.calls), len(storage.calls)) == reads_before
    finally:
        await runtime.close()
        await memory.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('field,value', [
    ('schema_version', 'other'), ('owner_id', 'another-owner'), ('request_id', 'another-request'),
    ('conversation_id', str(uuid4())), ('confirmation_message_id', str(uuid4())),
    ('confirmation_digest', '0' * 64), ('source_ref', str(uuid4())),
    ('proposal_id', 'another-proposal'), ('proposal_revision', 2), ('proposal_revision', True),
    ('summary', 'An altered fact'), ('memory_type', 'procedural'), ('content_digest', '0' * 64),
    ('memory_id', 'invalid'), ('memory_id', str(uuid4())), ('version_digest', 'stale'),
    ('version_digest', 'b' * 64), ('extra', 'private'),
])
async def test_local_save_mismatched_committed_readback_is_never_success(field, value):
    from services.mcp_actions import _SAVE_UNKNOWN, LOCAL_SAVE_TOOL

    backend, storage = ProposalHTTP(), ConversationalMemoryHTTP()
    storage.mutate = lambda proof: {**proof, field: value}
    runtime, memory = backend.client(), storage.client()
    await runtime.open()
    await memory.open()
    try:
        action = MCPActions(runtime=runtime, mcp=None, memory_store=memory, scope=local_scope())
        await action.propose(LOCAL_SAVE_TOOL, {'fact': 'The synthetic telescope is blue.'})
        history = confirmation_history(action.answer)
        action.confirmation = history[-1]
        await action.recover(text='yes', recent=history)
        assert action.answer == _SAVE_UNKNOWN
        assert action.trace['verification_status'] != 'verified'
        assert sum(path.endswith('/promote') for _, path in storage.calls) == 1
    finally:
        await runtime.close()
        await memory.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('defect', ['missing', 'null', 'withdrawn', 'unavailable',
                                   'wrong_confirmation_text', 'wrong_preview',
                                   'generic_completion'])
async def test_local_save_recovery_needs_current_proof_and_canonical_confirmation(defect):
    from services.mcp_actions import _SAVE_UNKNOWN, LOCAL_SAVE_TOOL

    backend, storage = ProposalHTTP(), ConversationalMemoryHTTP()
    runtime, memory = backend.client(), storage.client()
    await runtime.open()
    await memory.open()
    try:
        action = MCPActions(runtime=runtime, mcp=None, memory_store=memory, scope=local_scope())
        await action.propose(LOCAL_SAVE_TOOL, {'fact': 'The synthetic telescope is blue.'})
        history = confirmation_history(action.answer)
        action.confirmation = history[-1]
        await action.recover(text='yes', recent=history)
        assert action.trace['verification_status'] == 'verified'
        if defect == 'missing':
            storage.proof = None
        elif defect in {'null', 'withdrawn'}:
            storage.mutate = lambda proof: None
        elif defect == 'unavailable':
            storage.failure = 'lookup_unavailable'
        elif defect == 'wrong_confirmation_text':
            history[-1]['content'] = 'confirm'
        elif defect == 'wrong_preview':
            history[0]['content'] += ' altered'
        elif defect == 'generic_completion':
            storage.proof = None
            history.append({'role': 'assistant', 'content': 'The tool reported completion.',
                            'created_at': '3'})
        recovered = MCPActions(runtime=runtime, mcp=None, memory_store=memory, scope=local_scope())
        await recovered.recover(text='yes', recent=history)
        assert recovered.answer == _SAVE_UNKNOWN
        assert sum(path.endswith('/promote') for _, path in storage.calls) == 1
    finally:
        await runtime.close()
        await memory.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('field,value', [
    ('server_id', 'gateway-collision'), ('tool_name', 'other'), ('catalog_revision', 'changed'),
    ('target', 'other'), ('input_schema', {'type': 'object'}),
])
async def test_local_save_origin_and_schema_cannot_be_rebound(field, value):
    from services.mcp_actions import LOCAL_SAVE_TOOL

    backend, storage = ProposalHTTP(), ConversationalMemoryHTTP()
    runtime, memory = backend.client(), storage.client()
    gateway = Gateway(*CASES[0])
    gateway.catalog = CatalogSnapshot.from_tools([{
        'name': LOCAL_SAVE_TOOL.name, 'inputSchema': json.loads(LOCAL_SAVE_TOOL.input_json),
        'annotations': {'readOnlyHint': False},
    }])
    await runtime.open()
    await memory.open()
    try:
        action = MCPActions(runtime=runtime, mcp=gateway, memory_store=memory, scope=local_scope())
        await action.propose(LOCAL_SAVE_TOOL, {'fact': 'The synthetic telescope is blue.'})
        assert gateway.catalog.tools[0].name != LOCAL_SAVE_TOOL.name
        history = confirmation_history(action.answer)
        backend.value['descriptor'][field] = value
        action = MCPActions(runtime=runtime, mcp=gateway, memory_store=memory, scope=local_scope(),
                            confirmation=history[-1])
        await action.recover(text='yes', recent=history)
        assert not gateway.calls
        assert not any(path.endswith('/promote') for _, path in storage.calls)
        assert not any(call['operation'] == 'dispatch' for call in backend.calls)
    finally:
        await runtime.close()
        await memory.close()


@pytest.mark.skipif(not os.getenv('MCP_COMPOSED_CONTRACT'),
                    reason='actual CO/CR/BMS runs in composed CI')
@pytest.mark.parametrize('persona', ['data', 'mavis'])
@pytest.mark.asyncio
async def test_actual_conversational_save_contract(
    persona, tmp_path, record_testsuite_property, command=False,
):
    from clients.memory_store import MemoryStoreClient, validate_conversational_save
    from services.mcp_actions import _SAVED, LOCAL_SAVE_NAME
    from services.orchestrate import orchestrate_chat
    from test_orchestrate_flow import (
        SequenceLiteLLM,
        _base_payload,
        _mcp_route_files,
        _ordinary_call,
        _ordinary_completion,
    )

    runtime = RuntimeClient('http://runtime:8000', None)
    memory = MemoryStoreClient('http://bms:8000', 'smoke-memory-key')
    await runtime.open()
    await memory.open()
    owner = 'conversation-save-' + ('command-' if command else '') + persona
    rules, models = _mcp_route_files(tmp_path)
    operations, writes, proposal_scopes, proposal_results = [], [], [], []
    proposal_operation, promote = runtime.mcp_proposal, memory.promote_conversational_fact

    async def proposal(**kw):
        operations.append(kw['operation'])
        proposal_scopes.append(copy.deepcopy(kw))
        result = await proposal_operation(**kw)
        proposal_results.append(copy.deepcopy(result))
        return result

    async def promotion(**kw):
        writes.append(copy.deepcopy(kw['payload']))
        return await promote(**kw)

    runtime.mcp_proposal, memory.promote_conversational_fact = proposal, promotion
    fact = 'The synthetic ' + uuid4().hex + ' observatory opens Tuesday at 05:40.'
    final = {'choices': [{'message': {'content': 'Scripted prose cannot certify a save.'}}]}
    observed = []

    class Provider(SequenceLiteLLM):
        async def chat(self, **kw):
            observed.append(kw)
            return await super().chat(**kw)

    async def chat(text, completions, *, conversation_id=None, profile=persona, surface=None):
        surface = surface or ('g2' if command else 'dev')
        presentation = ({'requested_scene': 'companion', 'sensitivity': 'private',
                         'surface_context': {
                             'surface_type': 'wearable_hud', 'interaction_mode': 'text',
                             'spoken_output': False, 'active_task_mode': True,
                             'latency_preference': 'low', 'verbosity_target': 'short',
                             'allows_expansion': False, 'output_format': 'plain_text',
                             'style_envelope': {'sentence_length': 'short'},
                         }} if command and surface == 'g2' else {})
        result = await orchestrate_chat(
            payload=_base_payload(owner_id=owner, conversation_id=conversation_id,
                                  requested_profile=profile, surface=surface,
                                  client_id='save-fixture-' + surface, retrieval={'scope': 'owner'},
                                  messages=[{'role': 'user', 'content': text}], **presentation),
            memory_store=memory, runtime=runtime, mcp=None, litellm=Provider(completions),
            rules_path=str(rules), model_registry_path=str(models), allow_manual_override=True,
            request_id=uuid4().hex, memory_hygiene_enabled=True,
        )
        assert result['status'] != 'failed', result
        assert result['profile_name'] == profile
        return result

    try:
        initial = await chat(('save: ' if command else 'Keep this for a future session: ') + fact, [
            _ordinary_completion(_ordinary_call(LOCAL_SAVE_NAME, {'fact': fact})), final,
        ])
        assert 'revision 1' in initial['answer'] and not writes
        if command:
            from services.mcp_actions import preview

            assert initial['answer'] == preview(proposal_results[-1])
            persisted_trace = await memory.get_trace(initial['request_id'])
            presence = persisted_trace['retrieval']['prompt_assembly']['runtime_presence']
            assert presence['status'] == 'included'
            assert presence['presence_state'] == 'driving_or_active_task'
            assert presence['proactive_output_suppressed'] is True
            assert not observed and initial['selected_model'] == 'not_called'
        else:
            assert LOCAL_SAVE_NAME in {t['function']['name'] for t in observed[0]['tools']}
        confirmed = await chat('yes', [], conversation_id=initial['conversation_id'])
        assert confirmed['answer'].startswith(_SAVED)
        assert len(writes) == operations.count('confirm') == operations.count('dispatch') == 1
        payload = writes[0]
        assert payload['summary'] == fact
        command_provider_calls = len(observed)
        if command:
            assert command_provider_calls == 0 and confirmed['answer'] == _SAVED
        assert operations.count('prepare') == 1
        proof = await memory.get_conversational_save(
            request_id=payload['request_id'], owner_id=owner,
        )
        assert validate_conversational_save(proof, payload) == proof
        debug = await memory._get(
            f"/v1/internal/memory/{proof['memory_id']}/debug", params={'owner_id': owner},
        )
        promoted = [event for event in debug['events'] if event['event_type'] == 'promoted']
        assert len(promoted) == 1
        assert promoted[0]['reason']['conversation_save'] == {
            key: value for key, value in proof.items() if key not in {'summary', 'memory_type'}
        }
        # Same confirmed action cannot be dispatched twice, including conflicting delivery.
        await chat('yes', [], conversation_id=initial['conversation_id'])
        assert len(writes) == operations.count('dispatch') == 1
        # The two controls remain in actual history but never become verified saves.
        unsaved = 'Unsaved synthetic control ' + uuid4().hex
        declined = 'Declined synthetic control ' + uuid4().hex
        ordinary = await chat(unsaved, [{'choices': [{'message': {'content':
            'First. I need you here. Second. Third.'}}]}] if command else [final],
                              conversation_id=initial['conversation_id'])
        if command:
            assert ordinary['answer'] == 'First. Second.'
        proposed = await chat(('save: ' if command else 'Please save ') + declined, [
            _ordinary_completion(_ordinary_call(LOCAL_SAVE_NAME, {'fact': declined})), final,
        ], conversation_id=initial['conversation_id'])
        assert 'revision 1' in proposed['answer']
        await chat('cancel', [], conversation_id=initial['conversation_id'])
        retrieve = memory.retrieve_bundle
        search_counts = []
        search_scores = []

        async def verified_only(**kw):
            response = await retrieve(**kw)
            if kw.get('mode') == 'augmented':
                search_counts.append(len(response['bundle'].get('verified_saves', [])))
                search_scores.append([item.get('semantic_score')
                                      for item in response['bundle'].get('verified_saves', [])])
                # The decisive model evidence excludes all messages and artifacts.
                response['bundle'].update(recent=[], semantic=[], artifact_refs=[])
            return response

        memory.retrieve_bundle = verified_only
        other = 'mavis' if persona == 'data' else 'data'
        observed.clear()
        # A second G2 turn can resume the sender's thread. Recall from a different
        # surface so changing personas cannot pass the test via recent messages.
        recall_surface = 'telegram' if command else 'g2'
        recalled = await chat('Which observatory opening did I save?', [
            _ordinary_completion(_ordinary_call('search_memory', {'query': fact})), final,
        ], profile=other, surface=recall_surface)
        assert recalled['conversation_id'] != initial['conversation_id']
        receipts = [json.loads(message['content']) for call in observed
                    for message in call['messages'] if message['role'] == 'tool']
        matches = [item for receipt in receipts for item in receipt.get('items', [])]
        if not matches or not all(item['kind'] == 'verified_save' for item in matches):
            trace = await memory.get_trace(recalled['request_id'])
            prompt = trace.get('retrieval', {}).get('prompt_assembly', {})
            # Keep failures diagnosable without logging facts, messages or proof payloads.
            pytest.fail(json.dumps({
                'provider_calls': len(observed),
                'offered_names': [[tool['function']['name'] for tool in call.get('tools', [])]
                                  for call in observed],
                'receipt_status': [{key: receipt.get(key) for key in ('status', 'reason_code')}
                                   for receipt in receipts],
                'raw_verified_counts': search_counts,
                'raw_semantic_scores': search_scores,
                'selected_model': recalled.get('selected_model'),
                'write_status': prompt.get('mcp_write', {}).get('status'),
                'read_exposure': prompt.get('ordinary_read_exposure', {}),
                'ordinary_reads': prompt.get('ordinary_reads', {}),
                'search_status': prompt.get('memory_search', {}).get('status'),
            }, sort_keys=True))
        current_match = any(item['id'] == proof['memory_id'] and item['text'] == fact
                            and item['version_digest'] == proof['version_digest']
                            for item in matches)
        assert current_match
        control_counts = []
        for query in (unsaved, declined):
            bundle = await retrieve(request_id=uuid4().hex, owner_id=owner,
                                    conversation_id=recalled['conversation_id'], query=query,
                                    mode='augmented', retrieval={'scope': 'owner'})
            control_counts.append(sum(item['summary'] == query
                                      for item in bundle['bundle']['verified_saves']))
            assert control_counts[-1] == 0
        assert len(writes) == operations.count('dispatch') == 1
        prior_state_evidence = {}
        if command:
            # Real CR denies a mismatched turn; no provider or promotion can rescue it.
            from httpx import HTTPStatusError

            denied_status = []

            async def denied_scope(**kw):
                try:
                    return await proposal_operation(**{**kw, 'runtime_turn_id': 'noncurrent-turn'})
                except HTTPStatusError as error:
                    denied_status.append(error.response.status_code)
                    raise

            runtime.mcp_proposal = denied_scope
            before = len(observed), len(writes)
            denied = await chat('save: A denied synthetic command.', [final],
                                conversation_id=initial['conversation_id'])
            assert denied_status == [409]
            assert _SAVED not in denied['answer'] and (len(observed), len(writes)) == before
            runtime.mcp_proposal = proposal
            # Two actual pending proposals cannot be selected or replaced by a command.
            original = next(call for call in proposal_scopes if call['operation'] == 'prepare')
            started = await runtime._post('/v1/runtime/turns/start', json={
                'request_id': uuid4().hex, 'owner_id': owner,
                'conversation_id': initial['conversation_id'], 'surface': original['surface'],
            })
            state_scope = {key: original[key] for key in (
                'owner_id', 'conversation_id', 'surface', 'active_persona_id',
            )}
            state_scope.update(
                runtime_session_id=started['runtime_session']['runtime_session_id'],
                runtime_turn_id=started['runtime_turn']['runtime_turn_id'],
            )
            for _ in range(2):
                await proposal_operation(**state_scope, request_id=uuid4().hex,
                                         operation='prepare', descriptor=original['descriptor'])
            await runtime._post('/v1/runtime/turns/complete', json={
                'request_id': uuid4().hex, 'runtime_session_id': state_scope['runtime_session_id'],
                'runtime_turn_id': state_scope['runtime_turn_id'], 'turn_status': 'completed',
            })
            ambiguous = await chat('save: An ambiguous synthetic command.', [final],
                                   conversation_id=initial['conversation_id'])
            assert ambiguous['answer'] == (
                'There are multiple pending changes. I cannot safely select one.'
            )
            assert (len(observed), len(writes)) == before
            assert operations.count('prepare') == 2 and operations.count('dispatch') == 1
            prior_state_evidence = {'denied_status': denied_status[0],
                                    'ambiguous_state_prepares': 2,
                                    'denied_and_ambiguous_provider_calls': (
                                        len(observed) - before[0]),
                                    }
        record_testsuite_property(('command_save_' if command else 'local_save_') + persona,
                                  json.dumps({
            **({'command_provider_calls': command_provider_calls, **prior_state_evidence}
               if command else {}),
            'prepares': operations.count('prepare'),
            'cancellations': operations.count('cancel'),
            'proposal_reads': operations.count('read'),
            'confirmations': operations.count('confirm'),
            'dispatches': operations.count('dispatch'),
            'promotions': len(writes), 'promoted_events': len(promoted),
            'raw_verified_counts': search_counts,
            'admitted_verified_count': len({item['id'] for item in matches}),
            'current_memory_and_version_match': current_match,
            'messages_excluded': all(item['kind'] == 'verified_save' for item in matches),
            'history_and_cancelled_control_matches': control_counts,
            'score_categories': [[
                'keyword_only' if score is None else 'in_range' if -1 <= score <= 1
                else 'float32_roundoff' if -1.000001 <= score <= 1.000001 else 'invalid'
                for score in scores] for scores in search_scores],
        }, sort_keys=True))
    finally:
        await runtime.close()
        await memory.close()


@pytest.mark.skipif(not os.getenv('MCP_COMPOSED_CONTRACT'),
                    reason='actual CO/CR/BMS runs in composed CI')
@pytest.mark.parametrize('persona', ['data', 'mavis'])
@pytest.mark.asyncio
async def test_actual_command_save_contract(persona, tmp_path, record_testsuite_property):
    await test_actual_conversational_save_contract(
        persona, tmp_path, record_testsuite_property, command=True,
    )


@pytest.mark.asyncio
async def test_colliding_remote_save_name_keeps_remote_execution():
    from services.mcp_actions import LOCAL_SAVE_TOOL

    backend, storage = ProposalHTTP(), ConversationalMemoryHTTP()
    runtime, memory = backend.client(), storage.client()
    gateway = Gateway(*CASES[0])
    gateway.catalog = CatalogSnapshot.from_tools([{
        'name': LOCAL_SAVE_TOOL.name, 'inputSchema': json.loads(LOCAL_SAVE_TOOL.input_json),
        'annotations': {'readOnlyHint': False},
    }])
    await runtime.open()
    await memory.open()
    try:
        action = MCPActions(runtime=runtime, mcp=gateway, memory_store=memory, scope=local_scope())
        remote = gateway.catalog.tools[0]
        arguments = {'fact': 'A synthetic remote destination fact.'}
        await action.propose(remote, arguments)
        assert backend.value['descriptor']['server_id'].startswith('gateway-')
        await action.recover(text='yes', recent=confirmation_history(action.answer))
        assert gateway.calls == [arguments]
        assert not storage.calls
        assert action.answer.startswith('The tool reported completion.')
        assert action.trace['verification_status'] == 'unsupported'
    finally:
        await runtime.close()
        await memory.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('operation', ['confirm', 'dispatch'])
async def test_local_save_never_executes_mismatched_runtime_binding(operation):
    from services.mcp_actions import LOCAL_SAVE_TOOL

    backend, storage = ProposalHTTP(), ConversationalMemoryHTTP()
    runtime, memory = backend.client(), storage.client()
    await runtime.open()
    await memory.open()
    try:
        action = MCPActions(runtime=runtime, mcp=None, memory_store=memory, scope=local_scope())
        await action.propose(LOCAL_SAVE_TOOL, {'fact': 'The synthetic telescope is blue.'})
        history = confirmation_history(action.answer)
        original = runtime.mcp_proposal

        async def altered(**kw):
            result = await original(**kw)
            if kw['operation'] == operation:
                result['descriptor']['server_id'] = 'gateway-collision'
            return result

        runtime.mcp_proposal = altered
        action = MCPActions(runtime=runtime, mcp=None, memory_store=memory, scope=local_scope(),
                            confirmation=history[-1])
        await action.recover(text='yes', recent=history)
        assert action.blocked
        assert not any(path.endswith('/promote') for _, path in storage.calls)
    finally:
        await runtime.close()
        await memory.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('report', ['saved', 'rejected', 'uncertain'])
@pytest.mark.parametrize('reply', ['Try the same save again', 'yes', 'no', 'cancel'])
async def test_local_save_uncertainty_without_preview_cannot_prepare_replacement(report, reply):
    from services.mcp_actions import _SAVE_REJECTED, _SAVE_UNKNOWN, _SAVED, LOCAL_SAVE_TOOL

    backend, storage = ProposalHTTP(), ConversationalMemoryHTTP()
    runtime, memory = backend.client(), storage.client()
    await runtime.open()
    await memory.open()
    try:
        action = MCPActions(runtime=runtime, mcp=None, memory_store=memory, scope=local_scope())
        await action.recover(text=reply, recent=[
            {'role': 'assistant', 'created_at': '1', 'content': {
                'saved': _SAVED, 'rejected': _SAVE_REJECTED, 'uncertain': _SAVE_UNKNOWN,
            }[report]},
            {'role': 'assistant', 'created_at': '2',
             'content': 'Would you like a glossy finish?'},
        ])
        assert action.answer is None
        await action.propose(LOCAL_SAVE_TOOL, {'fact': 'The synthetic telescope is blue.'})
        assert action.blocked and not backend.calls and not storage.calls
    finally:
        await runtime.close()
        await memory.close()


@pytest.mark.asyncio
async def test_local_save_cancelled_proposal_does_not_become_a_revision():
    from services.mcp_actions import LOCAL_SAVE_TOOL

    backend, storage = ProposalHTTP(), ConversationalMemoryHTTP()
    runtime, memory = backend.client(), storage.client()
    await runtime.open()
    await memory.open()
    try:
        action = MCPActions(runtime=runtime, mcp=None, memory_store=memory, scope=local_scope())
        await action.propose(LOCAL_SAVE_TOOL, {'fact': 'The synthetic telescope is blue.'})
        history = confirmation_history(action.answer)
        await action.recover(text='cancel', recent=history[:1])
        history.append({'role': 'assistant', 'content': action.answer, 'created_at': '3'})
        other = MCPActions(runtime=runtime, mcp=None, memory_store=memory, scope=local_scope())
        await other.recover(text='Please save another fact', recent=history)
        await other.propose(LOCAL_SAVE_TOOL, {'fact': 'The synthetic telescope is green.'})
        assert other.pending['revision'] == 1
        assert sum(call['operation'] == 'prepare' for call in backend.calls) == 2
        assert not any(path.endswith('/promote') for _, path in storage.calls)
    finally:
        await runtime.close()
        await memory.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('local', [True, False])
@pytest.mark.parametrize('reply', ['yes', 'go ahead', 'no', 'cancel'])
async def test_delivered_cancellation_stays_in_current_exchange(local, reply):
    from services.mcp_actions import _CANCELLED, LOCAL_SAVE_TOOL

    backend, storage = ProposalHTTP(), ConversationalMemoryHTTP()
    runtime, memory = backend.client(), storage.client()
    gateway = None if local else Gateway(*CASES[0])
    tool = LOCAL_SAVE_TOOL if local else gateway.catalog.tools[0]
    arguments = {'fact': 'The synthetic telescope is blue.'} if local else CASES[0][1]
    action_scope = local_scope() if local else scope()
    await runtime.open()
    await memory.open()
    try:
        action = MCPActions(runtime=runtime, mcp=gateway, memory_store=memory, scope=action_scope)
        await action.propose(tool, arguments)
        history = confirmation_history(action.answer)
        history[-1]['content'] = 'cancel'
        await action.recover(text='cancel', recent=history[:1])
        assert action.answer == _CANCELLED
        # A missing cancellation reply still recovers by scoped reads, never a write.
        lost = MCPActions(runtime=runtime, mcp=gateway, memory_store=memory, scope=action_scope)
        await lost.recover(text='The reply vanished.', recent=history)
        assert lost.answer == _CANCELLED
        history.append({'role': 'assistant', 'content': lost.answer, 'created_at': '3'})
        before = len(backend.calls), len(storage.calls)
        ordinary = MCPActions(runtime=runtime, mcp=gateway, memory_store=memory, scope=action_scope)
        await ordinary.recover(text='Can you help me choose a bicycle?', recent=history)
        assert ordinary.answer is None
        assert (len(backend.calls), len(storage.calls)) == before
        history.append({'role': 'assistant', 'content': 'Would you like a sizing chart?',
                        'created_at': '4'})
        ordinary = MCPActions(runtime=runtime, mcp=gateway, memory_store=memory, scope=action_scope)
        await ordinary.recover(text=reply, recent=history)
        assert ordinary.answer is None
        assert (len(backend.calls), len(storage.calls)) == before
        await ordinary.propose(tool, arguments)
        assert len(backend.calls) > before[0]
        assert not ordinary.blocked and ordinary.pending['revision'] == 1
        assert sum(call['operation'] == 'prepare' for call in backend.calls) == 2
        assert not any(call['operation'] in {'confirm', 'dispatch'} for call in backend.calls)
        assert not any(path.endswith('/promote') for _, path in storage.calls)
        assert local or not gateway.calls
    finally:
        await runtime.close()
        await memory.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', [None, 'rejected', 'before_commit', 'outcome'])
@pytest.mark.parametrize('reply', ['yes', 'go ahead', 'no', 'cancel'])
async def test_delivered_local_save_results_do_not_interrupt_ordinary_chat(failure, reply):
    from services.mcp_actions import LOCAL_SAVE_TOOL

    backend, storage = ProposalHTTP(), ConversationalMemoryHTTP()
    runtime, memory = backend.client(), storage.client()
    await runtime.open()
    await memory.open()
    try:
        action = MCPActions(runtime=runtime, mcp=None, memory_store=memory, scope=local_scope())
        await action.propose(LOCAL_SAVE_TOOL, {'fact': 'The synthetic telescope is blue.'})
        history = confirmation_history(action.answer)
        storage.failure = failure
        backend.fail = 'outcome' if failure == 'outcome' else None
        confirmed = MCPActions(runtime=runtime, mcp=None, memory_store=memory,
                               scope=local_scope(), confirmation=history[-1])
        await confirmed.recover(text='yes', recent=history)
        history.append({'role': 'assistant', 'content': confirmed.answer, 'created_at': '3'})
        storage.failure, backend.fail = None, None
        before = len(backend.calls), len(storage.calls)
        before_reads = sum(method == 'GET' for method, _ in storage.calls)
        questions = ('How do you glaze stoneware?', 'What is a bisque firing?')
        for index, question in enumerate(questions):
            ordinary = MCPActions(runtime=runtime, mcp=None, memory_store=memory,
                                  scope=local_scope())
            await ordinary.recover(text=question, recent=history)
            assert ordinary.answer is None
            assert (len(backend.calls), len(storage.calls)) == before
            history.append({'role': 'assistant', 'content': 'An ordinary answer.',
                            'created_at': str(index + 4)})
        history.append({'role': 'assistant', 'content': 'Would you like a glossy finish?',
                        'created_at': '6'})
        ordinary = MCPActions(runtime=runtime, mcp=None, memory_store=memory,
                              scope=local_scope())
        await ordinary.recover(text=reply, recent=history)
        assert ordinary.answer is None
        assert (len(backend.calls), len(storage.calls)) == before
        # A delivered report only suppresses interruptions. Selection must still
        # check CR. Only current matching BMS proof can resolve an uncertain effect.
        await ordinary.propose(LOCAL_SAVE_TOOL, {'fact': 'The synthetic telescope is green.'})
        assert len(backend.calls) > before[0]
        assert sum(call['operation'] == 'dispatch' for call in backend.calls) == 1
        assert sum(path.endswith('/promote') for _, path in storage.calls) == 1
        if failure in {'rejected', 'before_commit'}:
            assert ordinary.blocked
            assert sum(call['operation'] == 'prepare' for call in backend.calls) == 1
        else:
            assert not ordinary.blocked
            assert sum(call['operation'] == 'prepare' for call in backend.calls) == 2
            assert 'revision 1' in ordinary.answer and 'green' in ordinary.answer
            assert sum(method == 'GET' for method, _ in storage.calls) == before_reads + (
                failure == 'outcome')
    finally:
        await runtime.close()
        await memory.close()


@pytest.mark.asyncio
async def test_no_gateway_ordinary_chat_does_not_read_proposals():
    from services.mcp_actions import LOCAL_SAVE_TOOL

    backend, storage = ProposalHTTP(), ConversationalMemoryHTTP()
    runtime, memory = backend.client(), storage.client()
    await runtime.open()
    await memory.open()
    try:
        for text in ('How do you glaze stoneware?', 'yes'):
            action = MCPActions(runtime=runtime, mcp=None, memory_store=memory, scope=local_scope())
            await action.recover(text=text, recent=[])
            assert action.answer is None
        assert not backend.calls and not storage.calls
        backend.fail = 'read'
        await action.propose(LOCAL_SAVE_TOOL, {'fact': 'The synthetic telescope is blue.'})
        assert action.blocked
        assert [call['operation'] for call in backend.calls] == ['read']
        assert not storage.calls
    finally:
        await runtime.close()
        await memory.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('report', ['saved', 'rejected', 'uncertain', 'cancelled'])
async def test_delivered_prose_cannot_clear_uncertain_local_reservation(report):
    from services.mcp_actions import (
        _CANCELLED,
        _SAVE_REJECTED,
        _SAVE_UNKNOWN,
        _SAVED,
        LOCAL_SAVE_TOOL,
    )

    backend, storage = ProposalHTTP(), ConversationalMemoryHTTP()
    runtime, memory = backend.client(), storage.client()
    await runtime.open()
    await memory.open()
    try:
        action = MCPActions(runtime=runtime, mcp=None, memory_store=memory, scope=local_scope())
        await action.propose(LOCAL_SAVE_TOOL, {'fact': 'The synthetic telescope is blue.'})
        history = confirmation_history(action.answer)
        backend.value['status'] = 'dispatch_unknown'
        history.append({'role': 'assistant', 'created_at': '3', 'content': {
            'saved': _SAVED, 'rejected': _SAVE_REJECTED, 'uncertain': _SAVE_UNKNOWN,
            'cancelled': _CANCELLED,
        }[report]})
        recovered = MCPActions(runtime=runtime, mcp=None, memory_store=memory, scope=local_scope())
        before = len(backend.calls)
        await recovered.recover(text='How do you glaze stoneware?', recent=history)
        assert recovered.answer is None and len(backend.calls) == before
        await recovered.propose(LOCAL_SAVE_TOOL, {'fact': 'The synthetic telescope is green.'})
        from services.mcp_actions import prior_save_report

        assert recovered.blocked
        assert recovered.answer == prior_save_report(
            backend.value['proposal_id'], _SAVE_REJECTED if report == 'rejected' else _SAVE_UNKNOWN,
        )
        assert len(backend.calls) > before
        assert not any(call['operation'] in {'confirm', 'dispatch', 'revise'}
                       for call in backend.calls)
        assert sum(call['operation'] == 'prepare' for call in backend.calls) == 1
        assert not any(path.endswith('/promote') for _, path in storage.calls)
    finally:
        await runtime.close()
        await memory.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('text,confirmed', [
    ('Do it?', False), ('Confirm??', False), ('yes!', True),
    ('go ahead.', True), ('do it', True),
])
async def test_local_save_requires_an_unambiguous_affirmation(text, confirmed):
    from services.mcp_actions import _SAVED, LOCAL_SAVE_TOOL

    backend, storage = ProposalHTTP(), ConversationalMemoryHTTP()
    runtime, memory = backend.client(), storage.client()
    await runtime.open()
    await memory.open()
    try:
        action = MCPActions(runtime=runtime, mcp=None, memory_store=memory, scope=local_scope())
        await action.propose(LOCAL_SAVE_TOOL, {'fact': 'The synthetic telescope is blue.'})
        history = confirmation_history(action.answer, text=text)
        action.confirmation = history[-1]
        await action.recover(text=text, recent=history)
        for operation in ('confirm', 'dispatch'):
            assert sum(call['operation'] == operation for call in backend.calls) == int(confirmed)
        assert sum(path.endswith('/promote') for _, path in storage.calls) == int(confirmed)
        assert (action.answer == _SAVED) is confirmed
    finally:
        await runtime.close()
        await memory.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('text', ['Do it?', 'Confirm??'])
async def test_question_confirmation_cannot_be_recovered_as_a_verified_save(text):
    from hashlib import sha256

    from services.mcp_actions import _SAVE_UNKNOWN, LOCAL_SAVE_TOOL

    backend, storage = ProposalHTTP(), ConversationalMemoryHTTP()
    runtime, memory = backend.client(), storage.client()
    await runtime.open()
    await memory.open()
    try:
        action = MCPActions(runtime=runtime, mcp=None, memory_store=memory, scope=local_scope())
        await action.propose(LOCAL_SAVE_TOOL, {'fact': 'The synthetic telescope is blue.'})
        history = confirmation_history(action.answer)
        action.confirmation = history[-1]
        await action.recover(text='yes', recent=history)
        history[-1]['content'] = text
        storage.proof['confirmation_digest'] = sha256(text.encode()).hexdigest()
        recovered = MCPActions(runtime=runtime, mcp=None, memory_store=memory, scope=local_scope())
        await recovered.recover(text='yes', recent=history)
        assert recovered.answer == _SAVE_UNKNOWN
        assert sum(call['operation'] == 'dispatch' for call in backend.calls) == 1
        assert sum(path.endswith('/promote') for _, path in storage.calls) == 1
    finally:
        await runtime.close()
        await memory.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('text', ['Do it?', 'Confirm??'])
async def test_local_question_rule_preserves_remote_confirmation_behavior(text):
    backend, gateway = ProposalHTTP(), Gateway(*CASES[0])
    runtime = backend.client()
    await runtime.open()
    try:
        action = MCPActions(runtime=runtime, mcp=gateway, scope=scope())
        await action.propose(gateway.catalog.tools[0], CASES[0][1])
        await action.recover(text=text, recent=confirmation_history(action.answer, text=text))
        assert gateway.calls == [CASES[0][1]]
        assert sum(call['operation'] == 'dispatch' for call in backend.calls) == 1
    finally:
        await runtime.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('text', ['yes', 'cancel', 'confirm'])
async def test_ordinary_reply_without_any_local_proposal_stays_conversational(text):
    backend, storage = ProposalHTTP(), ConversationalMemoryHTTP()
    runtime, memory = backend.client(), storage.client()
    await runtime.open()
    await memory.open()
    try:
        action = MCPActions(runtime=runtime, mcp=None, memory_store=memory, scope=local_scope())
        await action.recover(text=text, recent=[])
        assert action.answer is None and not action.blocked
        assert not storage.calls
    finally:
        await runtime.close()
        await memory.close()


@pytest.mark.parametrize('text,fact', [
    ('save: one', 'one'), ('SAVE: two', 'two'), ('Save: three', 'three'),
    ('save:  \nαβ — "雪"!\n  ', 'αβ — "雪"!'), ('save: yes', 'yes'),
    ('save: cancel', 'cancel'), ('save: ', ''), ('save::', ':'),
    ('Please save: one', None), ('autosave: one', None), ('save : one', None),
    ('"save: one"', None), ('`save: one`', None), ('> save: one', None),
    ('    save: one', None), ('ſave: one', None),
])
def test_removable_save_command_syntax(text, fact):
    from services.mcp_actions import parse_save_command

    assert parse_save_command(text) == fact


@pytest.mark.asyncio
@pytest.mark.parametrize('text', ['no', 'NO', '  no  ', 'No.', ' no! ', 'NO .!!'])
@pytest.mark.parametrize('latest', ['preview', 'question', 'altered'])
@pytest.mark.parametrize('origin', ['local', 'remote'])
async def test_no_cancels_only_its_local_preview(text, latest, origin):
    from services.mcp_actions import LOCAL_SAVE_TOOL

    backend, storage = ProposalHTTP(), ConversationalMemoryHTTP()
    runtime, memory = backend.client(), storage.client()
    await runtime.open()
    await memory.open()
    gateway = Gateway(*CASES[0]) if origin == 'remote' else None
    try:
        kw = dict(runtime=runtime, mcp=gateway, memory_store=memory, scope=local_scope())
        action = MCPActions(**kw)
        await action.propose(gateway.catalog.tools[0] if gateway else LOCAL_SAVE_TOOL,
                             CASES[0][1] if gateway else {'fact': 'The inspection is Thursday.'})
        current = copy.deepcopy(backend.value)
        recent = [{'role': 'assistant', 'content': action.answer, 'created_at': '1'}]
        if latest != 'preview':
            recent.append({'role': 'assistant', 'created_at': '2', 'content':
                           "It's raining. Do you want tomorrow's forecast?" if latest == 'question'
                           else action.answer + ' altered'})
        recovered = MCPActions(**kw)
        await recovered.recover(text=text, recent=recent)
        cancelled = origin == 'remote' or latest == 'preview'
        assert sum(call['operation'] == 'cancel' for call in backend.calls) == int(cancelled)
        assert not any(call['operation'] in {'confirm', 'dispatch'} for call in backend.calls)
        assert not any(path.endswith('/promote') for _, path in storage.calls)
        if not cancelled:
            assert backend.value == current and recovered.answer is None
        else:
            assert backend.value['status'] == 'cancelled'
    finally:
        await runtime.close()
        await memory.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('text', ['cancel', 'cancel it', 'never mind', 'nevermind',
                                  "don't do it", 'CANCEL!'])
async def test_deliberate_local_cancellation_survives_topic_change(text):
    from services.mcp_actions import LOCAL_SAVE_TOOL

    backend, storage = ProposalHTTP(), ConversationalMemoryHTTP()
    runtime, memory = backend.client(), storage.client()
    await runtime.open()
    await memory.open()
    try:
        kw = dict(runtime=runtime, mcp=None, memory_store=memory, scope=local_scope())
        action = MCPActions(**kw)
        await action.propose(LOCAL_SAVE_TOOL, {'fact': 'The inspection is Thursday.'})
        recovered = MCPActions(**kw)
        await recovered.recover(text=text, recent=[
            {'role': 'assistant', 'content': action.answer, 'created_at': '1'},
            {'role': 'assistant', 'content': 'Would you like a forecast?', 'created_at': '2'},
        ])
        assert sum(call['operation'] == 'cancel' for call in backend.calls) == 1
        assert not any(call['operation'] in {'confirm', 'dispatch'} for call in backend.calls)
        assert not any(path.endswith('/promote') for _, path in storage.calls)
    finally:
        await runtime.close()
        await memory.close()
