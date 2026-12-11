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
