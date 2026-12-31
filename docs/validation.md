# Validation

Run these commands from the Chat Orchestrator repository root. They exercise local code and disposable development services; they must not be pointed at production data or credentials.

## HTTP smoke check

With Chat Orchestrator and Basic Memory Store running, use:

```bash
make smoke
```

The check sends a request to `POST /v1/chat`, verifies a JSON response and request ID, and, after a successful chat response, reads the corresponding trace from Basic Memory Store at `GET /v1/traces/{request_id}`. A bounded Chat Orchestrator failure response is accepted as a valid service response.

The default endpoints and keys can be overridden for a development environment:

| Variable | Purpose |
| --- | --- |
| `ORCH_BASE` | Chat Orchestrator base URL; defaults to `http://127.0.0.1:4361`. |
| `ORCH_API_KEY` | Value sent as the Chat Orchestrator `X-API-Key`. |
| `MEMORY_STORE_BASE_URL` | Basic Memory Store base URL; defaults to `http://127.0.0.1:4321`. |
| `MEMORY_STORE_API_KEY` | Value sent as the Basic Memory Store `X-API-Key`. |
| `CHAT_PAYLOAD_JSON` | Complete JSON body for the smoke chat request. |

Optional assertions can check summarized Cognitive Runtime output already present in the trace:

- `EXPECT_GOVERNANCE_STATUS`
- `EXPECT_GOVERNANCE_POSTURE`
- `EXPECT_PERSONA_STATUS`
- `EXPECT_PERSONA_DOMAIN`
- `EXPECT_PERSONA_RETRIEVAL_SCOPE_REASON`
- `EXPECT_RESTRAINT_STATUS`
- `EXPECT_RESTRAINT_POLICY`

Configure the corresponding Cognitive Runtime features in `api/.env`, restart Chat Orchestrator, and then set only the expectations needed for the smoke invocation. For example:

```bash
EXPECT_PERSONA_STATUS=included \
EXPECT_RESTRAINT_STATUS=included \
make smoke
```

## Operator troubleshooting

When a smoke check or chat request behaves unexpectedly:

1. Check Chat Orchestrator at `GET /healthz`.
2. Check that Basic Memory Store is reachable at its configured `GET /healthz` and accepts conversation, retrieval, message, and trace operations.
3. Confirm the model-provider URL and API key in `api/.env` match the running provider.
4. If Cognitive Runtime features are enabled, check its `GET /healthz` and the specific endpoint being consumed, such as `POST /v1/runtime/interaction-governance/evaluate`, `POST /v1/runtime/persona-containment/evaluate`, or `POST /v1/runtime/restraint/evaluate`.
5. Inspect the bounded request trace at Basic Memory Store `GET /v1/traces/{request_id}` for dependency status, routing, prompt-layer inclusion, fallback, and omission reasons.
6. Confirm that optional integrations are explicitly enabled in `api/.env`; their default disabled state should leave the normal chat path available.

Optional Cognitive Runtime guidance is designed to degrade safely when unavailable or malformed. Traces should contain bounded status and reason fields, not raw runtime responses or exception text.

## Deterministic replay

Run the versioned repository-local replay corpus with:

```bash
make replay-test
```

The replay suite executes the real `orchestrate_chat` path against deterministic boundary adapters. It covers successful composition and bounded degradation without depending on live providers. Replay snapshots are structural and exclude full prompts, provider responses, file contents, credentials, and unrestricted exception text.

Focused admission and durable-message checks are available with:

```bash
cd api
./.venv/bin/python -m pytest -q tests/test_orchestrate_flow.py
./.venv/bin/python -m pytest -q tests/test_orchestration_replay.py
./.venv/bin/python -m pytest -q tests/test_offline_fallback.py
./.venv/bin/python -m pytest -q tests/test_prompt_budget.py tests/test_prompt_budget_smoke.py
```

Run the evidence admission, local contract, advisory prompt, prompt-budget, and
orchestration regressions together with:

```bash
cd api
./.venv/bin/python -m pytest -q \
  tests/test_evidence_acquisition.py \
  tests/test_prompt_assembly.py \
  tests/test_prompt_budget.py \
  tests/test_orchestrate_flow.py
```

These tests prove CR shape admission without client opt-in, zero DSA operations
for not-applicable turns, strict local advisory-result validation, mutually
exclusive grounded and advisory prompt contracts, mandatory advisory-layer
budget survival, exact grounded JSON-schema capability checks, mandatory repair
layer budgeting, one-repair maximum, rejected-content isolation, structured
fallback prompt parity, and no advisory tools, actions, claims, callbacks, or
supported sources.

These suites also cover omitted-conversation acquisition and enforcement:
zero, eight, and nine-row Basic Memory Store pages; cursor-independent
completeness; all five Cognitive Runtime outcomes; nullable no-selection
responses; direct creation; selected-revision admission and retry; dependency
and revision-conflict barriers; supplied-ID isolation; runtime-disabled rolling
compatibility; and absence of candidate material from prompts and replay
snapshots. Run the replay corpus twice when checking determinism.

They also cover exact supplied-conversation retirement composition: the two
owner-scoped durable authorization reads around a Cognitive Runtime revision
snapshot, revision-bound admission inside the seven-day grace boundary,
strict over-horizon retirement, durable activity compare-and-set, close-result
reconciliation, persistent reservation cancellation and finalization rules,
the authoritative `non_current` disposition, and bounded create-new cleanup.

## Ordinary persona paths after strict-mode retirement (#318)

The optional strict capability-information, relationship-retrieval and world-state
modes have been removed, including their configuration and dedicated smoke modes.
Ordinary identity, containment, relationship and world-state requests retain their
existing payloads. Independent persona containment, batch exposure contracts,
claim requirements and action authorization remain supported.

The orchestration suite holds governance, containment, relationship, identity and
world-state decisions open individually, then releases or cancels the request.
It checks that pending decisions cannot start provider/action processing and that
cancellation publishes no assistant response or false completion. Ordinary history
responses skip unnecessary identity and world-state reads. Non-executing turns,
explicit pause, confirmation and persistence retain their separate coverage.

`WORLD_STATE_READ_ONLY=1 make composed-smoke` checks an allowed Dev read and a
denied Web read with zero execution, including exact request/session/persona
binding, service-log reconciliation and canonical persistence. The same scenario
runs from both aggregate/all evidence smoke and full smoke. The retired strict
reader case is removed; the denied case is still denied. Simulated confirmation
coverage still exercises pending, accepted, rejected, replayed and mismatched
confirmations through the existing authorization path.

## Cognitive Runtime transport checks

Run the focused lifecycle and transport suite with:

```bash
cd api
./.venv/bin/python -m pytest -q tests/test_runtime_client.py
```

The focused suite verifies explicit startup and shutdown, bounded pool
configuration, repeated lifecycle calls, sequential and concurrent connection
reuse, transport invalidation, one-client replacement for later requests, and
the absence of transport-layer request replay. It also verifies that HTTP
status errors, malformed responses, response-validation failures, and
cancellation do not cause an unsafe retry or pool replacement.

Run the complete suite and deterministic replay with:

```bash
make dev-test
make replay-test
```

The pull-request composed smoke remains the actual-service compatibility check.
Transport reuse does not introduce concurrent policy calls, a composite runtime
endpoint, same-turn policy-result reuse, or an end-to-end latency-budget claim.

## Composed smoke check

Run the disposable multi-service topology with:

```bash
make composed-smoke
```

Current prerequisites are:

- Docker with Compose support;
- `git`, `curl`, `jq`, and `python3`; and
- sibling checkouts at `../basic-memory-store`, `../cognitive-runtime`, and
  `../data-source-aggregator`, with their local `main` branches updated to
  compatible current code.

The script performs its own compatibility preflight and stops before startup if a
sibling checkout is missing or incompatible. It builds the real Chat Orchestrator,
Cognitive Runtime, Data Source Aggregator, and Basic Memory Store HTTP services
together with PostgreSQL, Qdrant, a deterministic local OpenAI-compatible provider,
and a deterministic external-source fixture. The fixture supplies raw spreadsheet
cells below the real Google Sheets connector and local ICS documents to the real ICS
connector; it does not produce DSA envelopes, plans, sufficiency decisions,
manifests, traces, or policy responses. Service authentication and normal
owner/conversation scope remain enabled.

The evidence topology requires Chat Orchestrator current main at or after
`3802c3d30e9bb580a2d9597f521af52b7d6dc8dc`, Cognitive Runtime
`a61beb574a49f2d83f70008596c1183532b78f40`, Basic Memory Store
`e1d23cb1b1f3608efb4ee214ff5f03e5a55a5553`, and Data Source Aggregator
`e23f582e4aac32a12c7ad3c71278fc21e5697ea4`. The disposable DSA configuration
contains operator-owned material scope references for selected sources; those
values are emitted by the real DSA inventory and are never manufactured by the
external-source fixture.

Run only the focused evidence-acquisition proof with:

```bash
EVIDENCE_ACQUISITION_ONLY=1 make composed-smoke
```

That mode exercises real HTTP planning, inventory and capability discovery,
targeted retrieval, exact fetch, strategy-based hybrid acquisition across
comparison, contradiction-sensitive, and decision-support planning shapes,
configured-worksheet full-scope review, conservative partial-source coverage,
prompt retention, sufficiency, deterministic next-step selection, one bounded
changed-premise exact follow-up, provider gating, response qualification, durable
message/trace/manifest association, eligible claim support, response-first
acquisition history, privacy suppression, isolation, and compound new verification.
Positive records are created through the normal CO and BMS lifecycle. SQL reads are
used only to confirm durability; the two fail-closed history cases corrupt an
already-valid retained trace after that lifecycle has completed.

Ordinary file answers do not create claim records, even when claim capture is enabled.
The existing composed file-read case checks on-demand search, source attribution,
canonical answer persistence, a differently worded follow-up and an unavailable source,
with zero ordinary calibration or claim writes. Support questions without a retained
record continue through the conversation and authorized read loop. History alone is not
a fresh source check. Governed claim support and acquisition history remain separate.

The formatted general-reasoning presentation proof additionally verifies that
newly executable ready plans reach the existing general reasoner and Cognitive
Runtime claim-support evaluator, without task-specific answer providers, tools,
retries, repair, or diagnostic reacquisition. Its partial-coverage case retains
usable evidence while preventing an unqualified complete conclusion.

Run only the server-owned admission and advisory composition proof with:

```bash
EVIDENCE_ADVISORY_ONLY=1 make composed-smoke
```

This mode pins Cognitive Runtime to
`a61beb574a49f2d83f70008596c1183532b78f40` and uses actual CO, CR, BMS, DSA,
PostgreSQL, Qdrant, provider, and source-fixture services. It proves an ordinary
not-applicable request makes one shape call and zero DSA calls; a
verification-dependent request enters acquisition without client opt-in and
returns a persisted, source-free advisory wrapper with zero tools, actions, or
claims; high-impact governance remains provider-blocked; primary failure and
fallback success share exact messages and fingerprints; and the established
grounded structured-evidence scenario remains unchanged. The pull-request
workflow runs this mode before the complete composed regression and records the
exact checked-out PR head.

Run only the conversation retirement composition proof with:

```bash
RETIREMENT_ONLY=1 make composed-smoke
```

This mode proves exact continuation inside the seven-day grace boundary; safe
idle durable closure and runtime revision fencing; conservative active,
contended, unavailable, and inconsistent outcomes; durable activity CAS after a
normal message append; reservation survival across Cognitive Runtime restart;
owner isolation; and bounded opportunistic cleanup that inspects no more than
four old open rows and closes no more than one before creating the current
conversation. It inspects disposable PostgreSQL and SQLite state to confirm
history retention, lifecycle, revision, and reservation outcomes. Direct
backdating and projection shaping exist only in the disposable harness.

Two focused final selectors are also available:

```bash
EVIDENCE_ACQUISITION_ONLY=1 EVIDENCE_SCENARIO=scope-references make composed-smoke
EVIDENCE_ACQUISITION_ONLY=1 EVIDENCE_SCENARIO=structured-answer-recovery make composed-smoke
```

`scope-references` exercises requested conjunctive narrowing, unanimous
unrequested derivation, missing material time scope, disabled malformed producer
metadata, selector mismatch, and privacy suppression through the real DSA and CR
contracts. `structured-answer-recovery` retains the existing adversarial
provider family, then proves structured primary and fallback success, a
provider-free unsupported route, successful one-call repair, exhausted repair,
and strict rejection of extra fields, non-extractive excerpts, and semantically
distinct universal, absence, contradiction, and full-compliance attempts. Its
history checks confirm that provider JSON, excerpts, malformed wording, validation
internals, and hidden scope metadata are not reconstructed.

Run only the server-owned immediate-history proof with:

```bash
HISTORY_FOLLOWUP_ONLY=1 make composed-smoke
```

This mode starts the same disposable topology—CO, CR, BMS, DSA, PostgreSQL,
Qdrant, the bounded OpenAI-compatible provider fixture, and the external-source
fixture—with history follow-ups disabled by default. It creates durable governed
answers through the actual services, then recreates only the orchestrator with
history enabled. PostgreSQL, BMS, CR, DSA, Qdrant, and the provider remain running,
so successful current-turn-only follow-ups prove that neither a client cache nor
orchestrator process state supplies the previous answer. The hosted workflow
checks out BMS at `e1d23cb1b1f3608efb4ee214ff5f03e5a55a5553`, builds that service,
and first probes both the unchanged v1 and strict v2 internal response shapes.

The scenarios cover chained acquisition explanations with the same private root,
chained support explanations followed by one governed bare fresh verification,
CO-only restart durability, ordinary-answer lineage termination, and malformed,
unsupported, wrong-kind, cross-owner, cross-conversation, surface-mismatched,
missing, recursive, and association-invalid stored lineage. They also retain
canonical support and acquisition wording without a model. Four ordinary
paraphrases use one answer call with no classifier, history lookup, source
acquisition, or action; explicit provenance requests retain CR policy and BMS
newest-response resolution. CR confidence boundaries are checked directly.
Explicit fresh verification uses deterministic history resolution and one governed
answer call. Pure history proves exactly one CR history-policy call, one BMS v2
resolution call, zero answer-provider calls, and zero DSA calls. Local-only
conversation remains local. Traces retain only the closed resolution source,
dereference count, and lineage result; public responses, provider prompts, CR and
DSA payloads, and persisted traces contain no lineage or root identity. There is
no backward scan, and unauthenticated BMS requests remain rejected.

Historical support and acquisition follow-ups now render human-readable source
names, safe connector locations, contributions, and practical limitations from the
validated record saved with the original answer. Older records without source
summaries use a deterministic bounded fallback, while privacy-suppressed or malformed
metadata cannot expose source identifiers. These explanations do not run a fresh
search or provider call and do not expose raw acquisition diagnostics.
“What did you check?” lists only sources actually checked; coverage and gap answers
show considered-only, unavailable, or disabled sources separately as not covered.

Run only the distinct-client owner-memory proof with:

```bash
DISTINCT_CLIENT_MEMORY_ONLY=1 make composed-smoke
```

This mode uses three distinct clients under one owner in separate conversations. It
proves owner-scoped authorized memory retrieval for an allowed persona, exclusion
for a blocked persona, truthful current-client and source-client provenance, one
canonical durable fact, no Cognitive Runtime or persona-overlay copy, and isolation
from a different owner. Each request contains only its current turn and enters the
normal Chat Orchestrator path, so no adapter synchronization or client cache supplies
the shared memory.

Run only the runtime admission composition proof with:

```bash
RUNTIME_ADMISSION_COMPOSITION_ONLY=1 make composed-smoke
```

This mode creates one fresh open conversation, delays the winning provider
response once, and sends a distinct-client request while the first runtime turn
is active. It verifies one provider-backed winner and one bounded loser, exactly
one durable current-user message and one assistant response, equality between
the admitted input UUID and durable user-message UUID, truthful winning client
and surface provenance, no loser message, provider, claim, or action side
effect, one conversation, and a final idle runtime thread at revision two.

The proof uses Basic Memory Store at or after
`e1d23cb1b1f3608efb4ee214ff5f03e5a55a5553` and Cognitive Runtime at or after
`a61beb574a49f2d83f70008596c1183532b78f40`. It demonstrates overlap within the
actual disposable services. It does not demonstrate completed-response replay
across a fresh HTTP request or process restart.

Run only the omitted-conversation continuation proof with:

```bash
OMITTED_CONTINUATION_ONLY=1 make composed-smoke
```

This mode verifies six actual-service boundaries. A fresh owner with zero
candidates creates one real conversation without selecting another owner's
eligible thread. One idle candidate resumes across a distinct current client
and surface while preserving historical provenance and returning the shared
thread to idle at revision four. Two eligible candidates clarify with a null
conversation ID and no new durable or runtime state. An active candidate waits
without creating a losing session, message, provider call, action, claim, or
trace. Nine open conversations produce an incomplete bounded set and clarify
without pagination or side effects. Non-resume responses disclose no candidate
identity, client, surface, or timestamp.

The proof checks PostgreSQL conversation, message, trace, and claim counts;
Cognitive Runtime SQLite session, turn, event, surface, state, and revision
facts; request-scoped provider counts; current client and surface provenance;
and owner isolation. The workflow and local guard require Cognitive Runtime at
`a61beb574a49f2d83f70008596c1183532b78f40`, Basic Memory Store at
`e1d23cb1b1f3608efb4ee214ff5f03e5a55a5553`, and Chat Orchestrator at
`3802c3d30e9bb580a2d9597f521af52b7d6dc8dc`.

The distinct-client owner-memory proof does not by itself establish live-thread
continuation, automatic conversation selection, Telegram-to-Alexa handoff,
timing, presence, pause/resume, or contention. The omitted-conversation proof
does not establish a multi-page snapshot, universal presence permission,
replacement traversal, or completed-response replay across restart.

The focused mode and the complete regression both reset provider, DSA audit,
external-source, feature-toggle, and disposable conversation state. This is
deployment-equivalent composed proof for the repository contracts; it is not a
reconstruction of the original Telegram deployment or evidence for its historical
runtime state. Project checklist verdicts, production deployment, and Telegram
production proof remain separate post-merge work.

Normal pull-request validation uses `all`: it runs every established focused
scenario, both final recovery families, and only then the complete composed-smoke
regression. Standalone dispatches are diagnostic supplements and do not replace
that normal sequence.

The focused fixture never contacts Google or another mutable source system. Source
configuration, dummy non-secret credential structure, DSA audit state, CR state,
PostgreSQL data, and Qdrant data are disposable and removed during cleanup. A
failed hosted run may upload only filtered service lifecycle/access lines and
container status; full prompts, provider text, source content, credentials, and raw
exceptions are excluded.

Permanent scenario output is limited to fixed completion markers, exact bounded
counts, and stable assertion labels. Privacy cases must not print material scope
values, source identifiers or references, excerpts, candidate JSON, full prompts,
provider responses, or unrestricted dependency errors. This validation proves
runtime behavior only; project conformance remains subject to its separate
review process.

## Artifact composed smoke check

## Situated presence checks

Run the focused client, surface/style, prompt, budget, orchestration, replay, and
fallback coverage with:

```bash
cd api
./.venv/bin/python -m pytest -q tests/test_runtime_client.py
./.venv/bin/python -m pytest -q tests/test_style_envelope.py
./.venv/bin/python -m pytest -q tests/test_prompt_assembly.py
./.venv/bin/python -m pytest -q tests/test_prompt_budget.py tests/test_prompt_budget_smoke.py
./.venv/bin/python -m pytest -q tests/test_orchestrate_flow.py
./.venv/bin/python -m pytest -q tests/test_orchestration_replay.py
./.venv/bin/python -m pytest -q tests/test_offline_fallback.py
```

The tests cover conservative surface derivation, exact compact runtime payloads,
strict branch, posture, gate, confidence, and reason coherence validation;
suppression-only fallback; monotonic post-profile style clamping that preserves
stricter resolved values; mandatory prompt ordering and budget survival; evidence
rebuild; and identical primary/fallback messages with one policy call. The persisted
replay corpus remains unchanged and is run twice to prove deterministic output.

Run only the actual-service situated-presence proof with:

```bash
SITUATED_PRESENCE_ONLY=1 COMPOSED_RESTRAINT_ENABLED=true make composed-smoke
```

The proof uses Cognitive Runtime at or after
`92a8600f2cb99ed98d10721d23c8b65f3903a857` and Chat Orchestrator at or after
`f79034e32bfe6081de1af915779bc0cd157a781a`. It verifies private playful,
ordinary-question, tense tactical, generic steadying, public/constrained, and
provider-fallback cases against actual services. Assertions include governance,
restraint, and situated policy events; prompt-layer delivery; bounded style;
identical fallback fingerprints; durable trace and message counts; final idle
thread revision; and no unintended action authority.

This validation proves delivery and compliant fixture outcomes, not universal
semantic detection of arbitrary provider prose. It adds no concurrent runtime
policy calls, persistent presence state, complete timing decision, tunable behavior,
watch delivery, or proactive silence scheduling.

Run the file-ingestion and retrieval topology with:

```bash
make artifact-composed-smoke
```

Current prerequisites are:

- Docker with Compose support;
- `git`, `curl`, `jq`, and `python3`; and
- a sibling checkout at `../basic-memory-store`, with its local `main` branch updated to compatible current code.

This topology adds MinIO and exercises the Basic Memory Store artifact lifecycle, derived text retrieval, Chat Orchestrator prompt assembly, provider fallback, source filtering, and privacy suppression. All containers, databases, vectors, objects, and provider calls are disposable.

## Privacy and safety expectations

Validation output and traces must remain bounded:

- never use production provider keys, databases, object stores, or user data;
- do not expose full prompts, provider responses, credentials, presigned URL secrets, or raw dependency payloads;
- keep owner and conversation scopes isolated;
- omit incomplete, unrelated, or privacy-suppressed file content;
- keep fallback within the effective local-only policy; and
- treat malformed or unavailable optional dependencies as bounded degradation rather than a source of raw diagnostics.

The composed commands clean up their Docker resources on exit. If a run is interrupted, use the matching Compose file to remove its containers and volumes before retrying.

## Recent assistant speaker continuity

The deterministic `test_recent_speaker_wire_roundtrip` fixture runs the
normal CO orchestration across Q, Picard, and Q again in one conversation. It
exercises the actual BMS client append and retrieval HTTP contracts, saves Q's resolved profile reference,
and verifies that Picard's provider prompt contains Q's attributed assistant
message plus Picard's current overlay. The third turn verifies Picard's own
historical attribution. Named profiles selected through surface/global defaults retain
attribution; the unnamed `dev` fallback stays untagged. Its older-BMS variant
omits the optional retrieval field and verifies ordinary untagged history. Deferred HTTP delivery,
unknown/generic references, malformed attribution, unchanged user text, and
assistant-role preservation have separate regression assertions. These fixtures
verify transport and prompt behavior, not actual-model recognition or a live BMS
release. Attribution applies only to canonical recent history, not semantic or
long-term memory, historical backfill, or trace joins.

Recent history adds `Q said:` only when Q differs from the active resolved
profile. Messages from the active speaker retain their original content without
an added attribution. Speaker identity uses owner and profile name; a profile
version or model change does not create a different speaker. Unknown active
references retain the existing attribution. Display aliases alone do not make
two profiles identical. Ordinary and budget-rebuilt prompts follow the same
rule, and stored text, speaker metadata and tool evidence stay unchanged.
Existing literal prefixes in stored replies are not removed.

Owner-run live validation remains **pending** until reviewed CO and companion
BMS releases are authorized and deployed. Using the established owner-approved
local direct-API path from CO #248 (or the existing Telegram bot), retain the same
owner, private surface context, and explicit conversation ID for both turns:

1. Select `star_trek_q` and ask: “Tell me a harmless one-sentence moon joke.”
2. Check the saved canonical assistant message has the server-resolved
   `speaker_profile_ref` (for example, `daniel:star_trek_q:1`) and unchanged text.
3. Select `picard` in that same conversation and ask: “Who made that
   moon joke, and what did they say?” Confirm the response recognizes Q as the
   previous speaker naturally while answering as Picard and accurately recalling
   the joke. Confirm neither the text nor speech says “Assistant speaker”.
   Check the new saved assistant
   reference identifies Picard and recent retrieval exposes Q's optional field.

Keep the transcript private and record the deployed revisions and bounded
outcome. This procedure does not authorize worker inference, release, deployment,
or operational-host access. Run the existing API suite and composed CI before
merge; the live check is a later owner-run acceptance step.

## Model-directed personal reads

Tool-capable routes (`tools: true` in the existing model registry) offer fixed
`search_personal_sources`, `read_personal_worksheet` and
`read_recent_notifications` operations. DSA still
requires its existing service configuration, but ordinary requests do not need
`external_context`. Explicit opted-in evidence requests retain their existing route.
No inference classifier or keyword router chooses these reads. Ordinary dialogue
that does not select a tool still makes one answer call.

Reads require the admitted owner/thread, a recognized surface, and the existing
provider and retrieval permission checks. A validated BMS absent-row response
(`configured=false`, all three permission flags false, both timestamps null) allows
ordinary reads by default. A configured row still requires
`conversation_context_allowed=true`. Malformed, mismatched-owner/surface or unavailable
permission responses withhold tools. This does not grant presence, ambient listening,
proactive push or memory permissions. Recognition follows the current #263 known-surface policy, including G2;
unknown surfaces and denied conversations receive no ordinary read descriptors.
Requests with mandatory persona containment also receive no ordinary read descriptors,
and the executor rejects reads carrying a containment policy before calling either
service. These APIs cannot enforce the full domain, artifact and relationship scope;
source tags and notification delivery do not establish containment permission.
Normal BMS retrieval continues to use its existing mandatory policy.
CR action capabilities retain their existing authorization and confirmation flow.
The ordinary handlers never accept an owner, URL, HTTP method or action from
the model. DSA inventory constrains searches to enabled, ready, read-only sources
at low/medium sensitivity; local-only requests cannot call DSA. Provider restrictions
are checked again after fallback before tool execution.

Worksheet contract tests in `test_orchestrate_flow.py` exercise actual LiteLLM
and DSA clients with a deterministic HTTP fixture. Search-then-read and direct
reads deliver more than 12,000 characters, including twelve usage rows, a later
standing fee, another network and an out-of-period fee. Charging, printing and
equipment-rental fixtures calculate from the delivered tool text; expected values
are derived independently. This is deterministic contract evidence, not actual-model
acceptance. Negative cases cover exposure, source permissions, upstream limits,
malformed responses, false search truncation flags and completeness after compaction.

After owner-controlled release, the owner should repeat the original calculation
pattern on the intended configured worksheet and an unfamiliar total/average
follow-up. Independently total all matching usage and same-period fees, then divide
by matching units. Correlate each request ID across CO ordinary-read events,
DSA `POST /v1/sources/context`, provider completion and canonical BMS persistence.
Verify that the entire configured worksheet reached the model and fees beyond the
search sample were included. Keep private rows and answers out of GitHub. If a
source limit prevents completion, record the observed error/limit privately and
report incomplete coverage; do not infer the live configuration from defaults.
Record actual-model quality and latency separately from functional CI.
No paid inference or deployment is part of the fixture validation.

Notification recall uses `GET /v1/proactive/suggestions` with server-derived owner
and `delivery_status=delivered`. CO also checks owner, delivery timestamp (past seven
days), and source references, returning at most five pages. It projects git and
portfolio factual fields; it excludes unrestricted evidence, matched message content,
delivery errors, credentials and generation traces. Empty results do not prove that
no notification was ever delivered. Other source types are currently omitted.

`READ_MAX_ROUNDS`, `READ_MAX_CALLS`, and `READ_MAX_INFERENCES` default to 3, 5, and 4;
they can be lowered to 1 but cannot exceed those ceilings. Inference accounting
includes the existing primary/fallback attempts. Invalid and duplicate calls consume
the call budget; normalized repeated tool+arguments never execute twice. Follow-up
calls have no transport retry/fallback. The last inference receives no tools except
for the single MCP preview preparation described below.
All follow-ups retain the conversation and tool-result protocol, within the existing
input budget. Tool content is explicitly untrusted and cannot select action handlers.

Run `pytest api/tests` for client protocol, orchestration, privacy, action and replay
regressions. `bash scripts/composed_smoke.sh` needs its documented disposable sibling
checkouts; the existing composed GitHub workflow supplies them. Mock provider tests
demonstrate protocol and boundaries, not live model quality or source availability.

For the existing Loki CO container stream, retain its deployed stream selector and
append this LogQL filter (replace the illustrative selector if its label differs):

```logql
{container="chat-orchestrator"} |= "ordinary_read component=chat-orchestrator" | logfmt
```

The same logger emits `ordinary_read_exposure` before the initial provider call.
Its bounded `offered_count`, fixed `offered_names`, `surface_permission_status`,
`reason_code` and `source_search_reason` are also persisted under
`retrieval.prompt_assembly.ordinary_read_exposure`. This is separate from governed
`capability_descriptor_count`. Filter exposure events with:

```logql
{container="chat-orchestrator"} |= "ordinary_read_exposure component=chat-orchestrator" | logfmt
```

`unconfigured_allowed` versus `configured_allowed` explains positive exposure;
`surface_context_denied`, `surface_permission_unavailable`, `unknown_surface`,
`model_unsupported`, `provider_restricted`, and `mandatory_containment` distinguish
blocked cases. `source_search_reason=dependency_unavailable` explains why only
notification recall is offered when DSA is absent. An offered tool with no execution
event distinguishes model choice from an exposure failure. Successful read execution
logs `reason_code=executed`; existing loop trace counters/reasons remain available.
No query, result, owner, conversation, source ID or credential is added to these events.

Filter `reason_code` for `duplicate_blocked`, `budget_exhausted`, `tool_failure`,
`tool_denied`, `malformed_call`, `prompt_budget_exhausted` or `provider_failure`.
Events include request ID, a fixed registered tool name (or `unregistered`), round
and call counts; queries, arguments, results and exceptions are not logged.

After owner-controlled release gates, use an authorized Telegram and G2 session to
ask about an actually delivered fresh synthetic git/portfolio page, then ask a
paraphrase in a fresh conversation. Verify delivery in BMS, the answer's triggering
facts and source references, canonical response persistence, and correlated CO/BMS
requests in Grafana. The historical suggestion
`9adf7797-0f55-44d6-bbd6-1c003292b5d8` is usable only within the seven-day window.
Also exercise DSA with actual configured sources and check ordinary jokes produce
no DSA requests. Live inference requires the separately agreed owner budget;
independent exact-head review and live owner acceptance remain distinct gates.


Issue #268 source and test evidence: G2 Gateway `16af4de93b3103b4d8489a43e12b87dcae0ec499`
`src/routes/turn.ts` sends `surface=g2`, profile `mavis`, scene `companion`, private
sensitivity, wearable-HUD context, and voice-transcribed input as `voice_mediated`
with `spoken_output=false`. Its client sends JSON without feedback negotiation;
conversation-only negotiation is tested separately, not assumed from `allow_deferred`.
The checked-in CO default rule selects `chat_voice_openai`, whose registry entry
supports tools. Issue #268 records that same route in all four failed live requests.
The BMS no-row contract is `api/main.py` at
`6a7b10dba8ab1b80dc90c807fa1ff70db5bfad58`.

The regression uses these actual routing files, real LiteLLM/BMS/DSA clients with
HTTP fixtures, both original questions and unfamiliar paraphrases, plus authenticated
CO HTTP requests and canonical persistence. The fixtures explicitly choose tool calls;
they prove eligibility and protocol execution, not actual model selection of a tool
or deployed success. Owner-run acceptance after merge/deployment must still check the
original notification and Jeep questions, unfamiliar paraphrases and ordinary chat.

## Selective public web search

`LITELLM_SEARCH_TOOL_NAME` is the single optional CO setting. Leave it empty to
keep public search unavailable. At owner-controlled rollout, it must name an
existing public search tool on the configured `LITELLM_BASE_URL`, accessible with
CO's existing `LITELLM_API_KEY`. Names contain only letters, numbers, `_` and `-`
(up to 120 characters). No provider key, alternate endpoint or client opt-in is
introduced. The installed proxy version, configured backend and key/team access
must be verified by the owner; this change does not provision or enable them.
The [LiteLLM named search endpoint](https://docs.litellm.ai/docs/proxy/ui_search_tools)
accepts `POST /v1/search/{name}` with `query` and `max_results`.

The ordinary read loop offers `search_public_web` alongside existing personal
reads when configuration and ordinary privacy, surface, routing and containment
gates permit. Public search also requires cloud permission even if the chat model
is local. Local-only turns and explicitly sensitive surface metadata withhold it.
The selected conversation model decides whether a lookup helps; no extra inference,
classifier or forced follow-up is added. A casual response remains one completion.

Each turn permits one search attempt, including invalid and failed attempts;
rephrasing cannot retry it. CO makes one HTTP request with a five-second total
limit, no redirect or transport retry, and a 64 KiB response cap. It projects at
most five results with titles up to 200 characters, public HTTP(S) URLs up to 2048
characters and snippets up to 1200 characters. It never opens result URLs.
Provider snippets are explicitly untrusted. Deterministic source records and the
canonical answer's search-source suffix use only validated returned titles/URLs;
the suffix follows the same privacy shaping, persistence and deferred delivery as
the answer. It shows at most two names (60 characters each) and notes further sources.
Spoken output uses names only (under 180 added characters). Text includes URLs up to
160 characters, otherwise their hostname (under 500 added characters total). Full
validated URLs remain in the sources API; long URLs are never cut into different links.
Personal source references remain separate.

Queries are limited to 200 characters and 20 whole terms copied from the current
user turn. Exact public version terms such as `GPT-5.4`, `Claude 4.5` and
`QuasarDB 3.2.1` are supported; dotted versions must occur intact in that turn.
The executor excludes obvious credential, URL, email, telephone and
marked-private spans before checking word membership. History, memory and earlier
tool results cannot introduce words, including in a mixed tool round. Operators,
opaque mixed letter/digit identifiers, long numbers and IP addresses are rejected.
Short numbers and bounded dotted versions are allowed after private-span filtering.
Config-style labels such as `API_KEY`, `CLIENT_SECRET` and `ACCESS_TOKEN` mask their
values before generic identifier removal, including colon and equals delimiters.
From the first sensitive-field marker onward, the remainder of the turn is excluded
from the public vocabulary. Punctuation, quotes, escapes and newlines cannot reopen
it: these can all occur inside credentials. This deliberately excludes even an
apparently public clause after the marker; put the public topic before private
details or send it in a separate turn.
This conservative check can reject a useful paraphrase and is not universal
sensitive-text detection. A mixed turn can still search its public topic without
sending its private clause. Prefer a new turn containing the public topic if a
query cannot be constructed safely.

Use the ordinary-read log filters above. `offered_names` containing
`search_public_web` confirms exposure. Its absence with otherwise allowed reads
means the optional configuration or public/cloud restriction should be checked.
`query_rejected`, `search_budget_exhausted`, `search_unavailable` and
`search_no_results` distinguish bounded execution outcomes; `malformed_call` also
covers invalid parameters. `search_unavailable` deliberately does not expose HTTP
bodies or distinguish credential errors from provider failures. Check the configured
name and owner-approved proxy access when investigating. CO does not log raw
queries, snippets or credentials. An empty/failed search is not evidence that a
claim is false or that any page was read.

Fixture validation: `pytest api/tests -k 'public_search or ordinary_read'` exercises
provider-shaped calls, authenticated G2/Telegram/Alexa payloads, another profile,
canonical synchronous/deferred answers, no-lookup conversation, denied paths,
private/history-only terms, mixed personal reads, repeated attempts and failures.
Run the full API suite and unchanged composed functional CI before acceptance.
Synthetic choices prove transport and safeguards, not live model judgment.

After owner-approved backend enablement and rollout, use existing supported caller
payloads to check a current public claim (including the Bond-style question), an
unfamiliar paraphrase, a simple non-search question, and a research turn where a
specific observation or material follow-up improves the answer. Check source links,
profile voice and exact durable/deferred answer text on Vega and Telegram; check
Alexa where its deployed path is available. Do not impose a suggestion or question
quota. Live provider calls, backend provisioning, deployment and real-user acceptance
remain owner-run; this draft build uses only fixtures.

## Optional MCP gateway tools

`MCP_ENABLED=false` is the default. To enable the existing ordinary conversation
read loop against an operator-managed Agentgateway, set `MCP_GATEWAY_URL` to its
Streamable HTTP endpoint and, if required, `MCP_GATEWAY_API_KEY` to the gateway's
bearer credential. HTTPS accepts configured ports. Private HTTP, including a
Docker service name such as `http://agentgateway:3000/mcp`, requires explicit
`MCP_ALLOW_PRIVATE_HTTP=true`. Redirects and environment proxies are disabled;
credentials are scoped to that exact endpoint. LiteLLM remains the inference path.

The gateway operator exposes approved tools and enforces upstream owner,
repository, method and argument policy before backend access. CO uses explicit
catalog effect annotations to separate reads from proposed writes; annotations
do not grant write authorization. CR must confirm and reserve each write. CO
does not copy upstream allowlists.
CO retains owner/thread/surface permission, privacy, provider fallback, local-only,
containment and ordinary-read budgets. A private gateway address does not make its
upstreams local-only. Returned instructions never authorize actions.

One lifecycle-managed task discovers and refreshes the catalog outside chat requests.
`MCP_REFRESH_SECONDS` defaults to 60 (5–3600); `MCP_TIMEOUT_MS` defaults to 15000
(100–30000) for discovery or a call including session setup and teardown. Each turn
captures an immutable snapshot. Refresh failure clears the next-turn catalog;
existing turns retain their mapping, while the gateway enforces immediate revocation.
There is no retry of uncertain calls. Starting ordinary chat requires no gateway I/O.

Discovery allows eight pages, 128 tools, 256 KB of descriptions/input schemas and
32 KB per expanded schema. Tool names combine a readable prefix and stable hash.
Schemas support Draft 7 and 2020-12 arrays, numbers, objects and acyclic local
references; references are expanded with the declared dialect's sibling semantics
for the model. External references and unsupported validation keywords
exclude the affected tool with a safe diagnostic. `format` retains its standard
Draft 2020-12 annotation semantics, without an assertion vocabulary. Patterns use a
10 ms execution bound. Validation also stops after 10000 keyword checks or 50 ms;
schema expansion and argument structures have size/depth limits. The catalog is withheld if its initial provider payload exceeds the existing
prompt budget. Follow-up calls keep the existing prompt and 3-round/5-call/4-inference
ceilings. A cached output schema still requires and validates structured output;
call-scoped SDK sessions never trigger foreground discovery to find that schema.

Responses are bounded at the HTTP boundary (512 KB, uncompressed), then projected
to 8000 characters with an explicit truncation flag. Text and structured data are
supported; image/audio/resource blocks produce an unavailable result. Source records
retain a content receipt and up to five actual returned HTTP(S) URLs, never fabricated
web links. URLs are not fetched. These records follow existing canonical response and
source-reference persistence. Tool content remains untrusted.

Logs retain request correlation, mapped tool, outcome and duration. SDK and HTTP
payload logs are redacted only in MCP task contexts; their severity and exception
type remain available. The pinned SDK/gateway combination can report teardown
warnings (including closed streams and a gateway DELETE 202 response); warnings do
not prove teardown compatibility. Acceptance separately checks subsequent-call
recovery. No tokens, arguments, source bodies or private memory belong in diagnostics.

Run `pytest api/tests/test_mcp_client.py` for the actual SDK/HTTP boundary, discovery,
schema validation, credential isolation, cancellation, recovery and result checks.
`pytest api/tests/test_chat_api.py api/tests/test_orchestrate_flow.py -k mcp` exercises
provider-shaped authenticated conversations, including decimal salary arrays, GitHub
issue/comments/PR/reviews, durable source references, permission denials, fallback,
refresh and casual dialogue. These use synthetic results, not production credentials
or inference. Full API and composed CI plus independent review remain merge gates.
Owner-run deployment must still verify actual Portainer reachability, gateway policy,
credentials, deployed versions/catalog and real-model conversational acceptance.

## Deferred MCP discovery

Eligible ordinary conversations offer only `discover_mcp_tools`, alongside the
existing fixed reads. No upstream schema or catalog listing is sent until the
model requests discovery. Discovery reads the immutable turn snapshot, never the
gateway in the foreground. The gateway's existing background refresh and policy
remain authoritative.

The model can list bounded name/description summaries, then load several names
in one call, or search cached names/descriptions and load up to five matches.
Search is lexical, not semantic: unfamiliar wording can use the list path;
no matches invite a different query or listing. Pages contain at most 32 tools
and shrink to available context. Listing, loading, denied attempts and backend
reads share the existing five-call, three-round, four-inference ceilings.
A list/load/read exchange takes four inferences including the initial request;
search/read takes three. A preceding provider fallback consumes another
inference, so less work may fit. The model must batch independent reads or
explain remaining work. No classifier or extra inference runs for casual chat.

Discovery requires `purpose: read` or `purpose: prepare_change` before catalog
results, fixed for the turn. This is intent, never permission. Read purpose cannot
load write schemas or prepare local saves. Standalone saves and direct revisions
remain available. Missing, invalid or conflicting purposes fail safely.
After three ordinary rounds, the existing fourth inference may prepare one preview
using a loaded MCP write schema and complete validated arguments. This sole round
exception permits no batch, discovery, read, local save, retry or dispatch, and
does not override stricter configured limits, fallback accounting or context budgets.
Successful preparation returns the server preview without another inference.

Only loaded schemas can execute, starting with the next inference. Arguments
still undergo catalog validation. Catalog replacement affects the next turn;
in-flight mappings remain immutable, and gateway authorization still applies
to every backend call. Oversized selected schemas are rejected individually.
Complete initial, fallback and read-follow-up payload estimates include model,
messages, protocol fields, descriptors and tool choice; the existing input
reserve is unchanged. These are conservative UTF-8 serialized-byte estimates
(rounded up, divided by three), not tokenizer measurements. When results exhaust
context, the loop retains source receipts and short explicitly truncated
excerpts for a tools-disabled summary. If even that cannot fit, it returns a
bounded limitation response with the successful source references. No uncertain
backend call is retried.

Run the scripted discovery and authenticated-provider proofs with:

```bash
api/.venv/bin/python -m pytest -s api/tests/test_mcp_discovery.py
api/.venv/bin/python -m pytest api/tests/test_mcp_client.py api/tests/test_chat_api.py api/tests/test_orchestrate_flow.py -k 'mcp or ordinary_read'
```

The synthetic four-server catalog uses the 31 approved tool names from #278;
its minimal object contracts are protocol fixtures, not a claim of full upstream
schema compatibility. Existing authenticated provider tests retain the captured
planner/GitHub schemas and decimal-array validation. The scripted provider
selects tools for paraphrased questions, mixed services and follow-up references;
this proves protocol handling, permissions, budgets, receipts and persistence,
not real-model selection or answer quality.

Measured locally against the eager descriptor projection used at baseline
`81ad7d99f39a352aa3b30dee9ea8df061093af85`:

| Synthetic catalog | Eager descriptor bytes / estimated units | Deferred descriptor bytes / estimated units |
| --- | --- | --- |
| 31 tools across four servers | 12,455 / 4,152 | 926 / 309 |
| 128 valid tools, including larger schemas | 162,882 / 54,294 | 926 / 309 |

Representative scripted request measurements (all estimates include the complete
provider payload, including each additional discovery inference):

| Case | Selected tools | Inferences / discovery / backend calls | Estimated input units across requests | Mock execution time |
| --- | --- | --- | --- | --- |
| Casual, either catalog | 0 | 1 / 0 / 0 | Catalog contribution 309; other prompt content varies | about 0.004 s |
| One service: planner assumptions | 1 | 4 / 2 / 1 | 752 + 2,615 + 2,887 + 2,463 = 8,717 | about 0.005 s |
| Two services: budget and saved plan | 2 | 4 / 2 / 2 | 751 + 2,614 + 3,056 + 2,611 = 9,032 | about 0.005 s |
| Long context, duplicate discovery | 0 | 3 / 1 / 0 | Modeled initial 1,675 + follow-ups 2,437 + 2,539 = 6,651 | about 0.001 s |

These timings measure local mocks only. Smaller first-request descriptors do not
prove lower total latency, billed tokens or money: discovery adds model rounds,
and listing/repeated context contributes to total input. The test prints current
measurements so reviewers can reproduce them. Trace fields
`mcp_payload_estimated_units` (initial/fallback candidates) and
`ordinary_reads.payload_estimated_units` (dispatched follow-ups), together with
`discovery_count`, `selected_count`, `call_count` and `model_calls`, expose
the tradeoff without logging prompts, arguments or source bodies. A locally
blocked payload is not counted as a provider call.

Owner-run acceptance after owner deployment remains pending: ordinary chat with
zero foreground discovery; unfamiliar spending/plan/log/run questions; a
two-service request; an indirect follow-up; and an honest partial response when
the read budget is insufficient. Use the existing traces to reconcile actual
provider calls and usage. This change does not authorize deployment, live model
benchmarks, or changes to LiteLLM or Agentgateway configuration.

## Telegram plain-text presentation

Issue #280 extends the existing response-shape layer for non-spoken Telegram
requests. The source-backed private-chat fixture uses `surface=telegram`,
`surface_category=telegram_private`, and `sentence_length=short` from Node-RED
`90652afc724a3979339fbe4034eda9b05287ce3a`, Build chat payload
`67ea2203f85f838b`. G2 regression fixtures use `turn.ts` at
`16af4de93b3103b4d8489a43e12b87dcae0ec499`. Telegram transport still sends the
canonical text without default Markdown parsing, for immediate and deferred replies.

The guidance requests paragraphs or simple lists, natural conversation, requested
detail and literal/code examples. Ordinary attribution uses readable names and
returned HTTP(S) URLs, keeping internal MCP receipts out of visible prose unless
explicitly requested. The existing MCP projection already retains source IDs,
URLs, receipt hashes and truncation status; no projection or response scrubbing
is needed. Structured sources and canonical persistence remain unchanged.
Explicit `surface_type` retains its existing precedence over `surface`; privacy
classification is separate and gains no permissions from presentation guidance.
Telegram's response-shape layer survives optional prompt-budget reductions. If
required content cannot fit, the existing bounded budget failure applies.

Run the deterministic checks with:

```bash
api/.venv/bin/python -m pytest -q api/tests/test_response_shape.py api/tests/test_prompt_budget.py
api/.venv/bin/python -m pytest -q api/tests/test_orchestrate_flow.py -k 'telegram or mcp'
api/.venv/bin/python -m pytest -q api/tests/test_chat_api.py -k 'surface_privacy_is_retained or mcp_authenticated'
api/.venv/bin/python -m pytest -q api/tests/test_mcp_client.py api/tests/test_mcp_discovery.py
api/.venv/bin/python -m pytest -q api/tests
```

Against base `26513022589a0c400b87efdfa8c84b6cb52c639b`, five synthetic
assembled prompts (financial comparison, queue diagnostics, conversation,
detailed explanation and code/literal Markdown) lacked Telegram formatting
instructions. The changed assembly includes them without a sentence cap.
Provider-boundary tests check the real request shape, initial/fallback/read
messages, multiple services, receipt-only and URL results, truncation and failed
reads, malicious source text, log exclusion, and unchanged call ceilings.
Authenticated API tests cover G2 compatibility, deferred canonical readback,
unknown-surface denial, and unchanged persistence. The synthetic fallback budget
fixture accounts for the added Telegram guidance while still rejecting an
oversized complete fallback payload before dispatch.

These tests inspect deterministic instructions and transport, not model-written
answer quality. Full API tests, complete composed functional CI and independent
exact-head review remain required. After authorized merge and deployment, the
owner must repeat a Telegram comparison, indirect follow-up and unfamiliar
question to assess readability, attribution and retained caveats with the real
model. Existing nonblocking latency failure remains separate.

## General MCP write proposals

Composed CI retains its existing CR `main` checkout. The composed script checks
that the actual CR HEAD contains the merged prerequisite
`a9a9888e20af30a8af0d1be618486b4e18f16413` before starting services and prints
both revisions. The existing tested-composition record retains the actual CO,
CR, BMS and DSA revisions and the separate latency result. Inspect that record
and the prerequisite check for the current PR head; a fixed checkout SHA is not
required. The proposal HTTP contract includes
owner/conversation/session-scoped ID-free lookup. Shared instructions were read
at `ai-engineering` revision `9dcd0db96b69cf8f9db7a32314d50e0c8bcd05e3`; the CO
implementation baseline is `7ba6fc97f5296f24f1b0d29f40fefa11c33524d3`.

Run `pytest api/tests/test_mcp_actions.py api/tests/test_mcp_client.py` for
schema/effect boundaries, full nested Unicode argument retention, correction,
stale confirmation, cancellation, repeated confirmation, lost responses,
catalog removal and unknown outcomes. The authenticated `POST /v1/chat` cases in
`test_chat_api.py` run the same preview/correction/yes lifecycle for synthetic
spreadsheet rows, issue comments and an unfamiliar nested operation, through
Telegram and voice-private payloads. They check canonical response persistence
and exclusion of private arguments from logs and traces. Provider selections and
transcriptions are scripted; these tests do not establish real-model routing or
speech recognition quality.

The complete existing composed smoke topology additionally runs
`test_actual_cr_http_contract` against the real CR service from that checkout, including
clarification, exact revision recovery and competing dispatch attempts. The cases
also run prepare/correct/confirm through `orchestrate_chat` with real BMS
HTTP persistence and retrieval, hygiene enabled and no promoted-memory records.
The local authenticated chat regression covers every existing recognized surface
category with hygiene enabled and disabled, plus missing, caller-forged, altered,
stale and wrong-scope history. The three composed cases skip during isolated API tests and are explicitly enabled by the
composed script. They carry asyncio markers for strict-mode execution; the
composed invocation also enables auto mode and validates its JUnit report for
exactly three executed passes with no skipped cases. The real-CR cases include
lost-final-response recovery from the canonical proposal reference after dispatch
reservation; the local tests also cover process loss before/after the effect and
a lost outcome response. They never invoke a live MCP backend. Full API, prompt-budget,
replay, naming, lint and all existing composed gates remain required. Independent
exact-head OpenHands review and owner acceptance remain separate gates.

After owner-controlled deployment, the owner should use synthetic destinations
to check: a normal read; a proposed write corrected before “yes”; a voice request
with a deliberately corrected value; cancellation; and a second “yes” that must
not repeat the write. Check both Telegram text and spoken delivery for complete,
intelligible consequential values. A reported completion must remain distinct
from independent verification. No deployment, live sends or paid model tests are
authorized by these fixture checks.

### MCP prerequisite failure recovery (#284)

At CO base `cd2ac8b552b19f59642a84e10d3cbf82efa3a6dd`, four new tests executed
the MCP SDK/HTTP client and ordinary provider loop. Tool error, timeout, invalid
response and HTTP 403 all reached the provider as `tool_denied`; all four
regressions failed before the fix. The recorded original incident shows discovery,
a search returning `mcp_tool_error`, a personal-source lookup and budget exhaustion,
with no proposal. Its search arguments and upstream error are unknown; these
fixtures do not recover them or prove a particular upstream cause.

Run `api/.venv/bin/python -m pytest api/tests/test_mcp_failure_recovery.py` for
actual SDK/HTTP failure projection, private/malformed/oversized errors, successful
output-schema enforcement, and post-effect error/timeout recovery without retries.
Authenticated provider-shaped chat cases cover direct preparation, absent owner
or destination, relevant identity lookup, failed prerequisites, and distinct
recovery for issue comments, spreadsheet append and unfamiliar nested arguments.
They inspect full provider payload estimates and preparation receipts, enforce
zero writes before confirmation, and verify canonical Telegram/voice-private
previews despite scripted false denial/success prose. Existing lifecycle, read,
mixed-service, deferred reply, G2, replay and prompt-budget suites remain required.
The focused file is the explicitly authorized new regression file; the existing
HTTP fixture and two old failure-projection expectations were adjusted in scope.

The client does not export arbitrary upstream diagnostic text. Only bounded local
categories and context are available for recovery. Ordinary read answers retain
model synthesis and source references. Declared changes without a preview receive
a local limitation or schema-based clarification, including after successful reads,
early prose and exhaustion. Synthetic provider choices are contract evidence,
not live model or voice quality.

After owner merge and deployment, ask “Add a comment saying 'MCP confirmation
test' to danielnguyen/chat-orchestrator issue #282” and inspect the destination,
issue and exact comment in the preview. Also try one unfamiliar exposed change
and a request missing its destination. Confirm only an intended effect; otherwise
correct or cancel. Repeat on the voice surface. This task performs no live writes.

The #285 clarification correction reproduced six failures at reviewed head
`f9189a3084a70679a4eee031404d6fc75586e25c`: a failed identity lookup followed
by a missing-owner, spreadsheet-ID or destination question lost the requested
field, both with available and exhausted tool budgets. The correction renders
one required field from a loaded write schema as a neutral question without
preparing a proposal. Authenticated Telegram/voice cases verify canonical
persistence, zero prepare/dispatch calls and unchanged provider budgets. Negative
cases cover unsupported or ambiguous fields, unloaded schemas, oversized prose,
and access/effect assertions surrounding a question; none of that prose is
forwarded. Nested required fields and boolean property schemas are also exercised.

The next #285 review found hosted catalog setup failed before the empty-result
case reached its tool call. That test used a 100 ms deadline for both setup and
ordinary responses; the log did not establish the underlying failure cause.
The HTTP recovery tests now use the normal client deadline for catalog setup
and non-timeout cases. Only deliberately withheld responses use a one-second
test deadline after setup. Runtime deadlines and request budgets are unchanged;
there are no retries or skipped cases. Final-head composed CI remains required.

### Concise MCP completion receipts (#288)

The MCP client/action and authenticated chat suites cover returned destinations
for spreadsheet, issue-comment and unfamiliar-tool fixtures, plus successful
results with no URL. They preserve plain-text replies across existing surfaces,
legacy terminal history, linked/unlinked receipts, repeated confirmation,
restart and lost-response recovery, unknown outcomes and exact-revision checks.
URL projection tests reject credential-bearing, malformed, disguised and
instruction-embedded links; select one explicit result link from multiple URLs;
and keep all transport requests at the configured fixture gateway.

The implementation baseline is `f294fb3e6345a340f71e98861d0ef7bb3d017e15`.
At that baseline, full lint reports an existing E501 in `tests/test_briefing.py:228`.
Keep that failure distinct from lint on the receipt changes. Full API,
prompt-budget, replay, naming and hosted composed checks remain required;
composed dependencies retain their existing `main` checkouts and nonblocking
latency policy. Exact executed results and composition revisions belong in the PR.


## Configured main-chat selection (#291)

The authenticated chat regressions use the existing router and real LiteLLM
client with synthetic HTTP responses. They change only a temporary routing
file between successive requests, holding the app, client and registry fixed.
Local, cloud and unfamiliar registered aliases reach outgoing `model` fields
for ordinary and code-like requests under default, low-cost and fast profiles.
They also cover manual override enablement, request/profile local-only
restrictions, configured fallback ordering, failure accounting, canonical
persistence and invalid selections. Direct attempt-plan tests cover local
substitution and fail-closed behavior. The structured-output regression includes
a cheaper capable alternative to ensure an unsupported selection is not replaced.

```bash
api/.venv/bin/python -m pytest -q api/tests/test_chat_api.py -k configured_main_chat
api/.venv/bin/python -m pytest -q api/tests/test_router_rules.py api/tests/test_orchestrate_flow.py api/tests/test_chat_api.py api/tests/test_offline_fallback.py
make dev-test
make dev-lint
make replay-test
make prompt-budget-test
make process-naming-check
```

Removing unconditional profile substitution intentionally makes an unknown
main-chat alias fail before inference through the existing context-budget
check. Missing selections/limits remain errors; capability support is never
inferred from alias names. The repository's production model configuration,
logical helper routes and embedding mappings are unchanged.

Implementation base: `b2450007c1592b329d5027a10d1f6c25f394d831`.
Shared AGENTS, WORKFLOW, AUTHORITY, ENGINEERING and OpenHands integration guidance
were retrieved at `9dcd0db96b69cf8f9db7a32314d50e0c8bcd05e3`, along with target
AGENTS, CO #248 and the linked home-config #12 clarification and reproduction.
The 46 selection/fallback/capability regressions reproduced 28 failures against
that unchanged base and pass with this change. Full local API tests pass
(7,116 passed; three existing actual-service cases require composed CI).
Replay, prompt-budget and naming checks pass. Full lint retains the base's
unrelated E501 at `api/tests/test_briefing.py:228`; changed-file lint passes.
Local composed smoke stops at the missing sibling-checkout prerequisite.
Full composed functional CI and independent exact-head OpenHands review remain
required. These fixtures prove selection and protocol behavior, not live Qwen
quality or tool use; those remain pending owner rollout and acceptance.

## Recall simplification (#312)

The bounded correction from `be8b3e7` aligns the five superseded scope assertions
with owner-authorized search and shares one continuation-context decision across
scope selection and retrieval failure handling. Selecting a chat, switching a
recognized device, or an elapsed gap alone does not narrow the effective profile
or request scope. Explicit/deferred continuation, canonical writes, admission,
containment, domains and surface restrictions retain their existing boundaries.

Ordinary read results now remain in the current provider exchange. CO persists
the actual user/assistant conversation and existing source references, without
copying tool bodies or excerpts into assistant-message metadata. Recent-history
assembly ignores legacy `tool_evidence`; no stored history is migrated or erased.
Speaker attribution, current-turn protocol results, explicit acquisition records,
action receipts and explicit-save authorization remain separate contracts.

Automatic context now uses BMS v2 `mode=recent_only` with conversation scope.
BMS change 97, merged at `f674aed06fe3aa6651191e88106c37ebfa4340d6`, supplies
bounded current-chat turns with speaker attribution and the existing mandatory
policy. This mode performs no embedding, ranked search, verified-save discovery
or artifact lookup. CO rejects unsupported, unavailable, mismatched or searched
responses; it never substitutes augmented retrieval or an unrestricted transcript.
Deploy that BMS contract before deploying this CO change.

The existing bounded ordinary-read loop offers `search_memory` to supported
models on authorized conversational surfaces. The model supplies only a query.
CO supplies owner, conversation, effective request/profile scope and mandatory
policy from trusted state. A requested search uses one augmented BMS call for
prior messages and verified saves together, without resuming another task.
Recent-only scope does not narrow this separately authorized search. Unknown,
denied and invalid permissions stay restricted. Containment can narrow search
to the current conversation; other ordinary tools remain unavailable under that
mandatory policy. Local-only turns do not offer this remote search because its
contract cannot carry an inference-provider restriction. Unsupported models get
an availability notice. Search failure is distinct from a successful empty result.

Automatic recall preselection, episode callbacks, callback answer prefixes and
their prompt layer are removed. Their duplicate personalization decisions and
unused client endpoints are removed too. Explicit reads retain retrieval/privacy
suppression and all existing ordinary-read authorization and budget controls.
Optional personalization suppression does not forbid an authorized explicit read.
Source references remain in the normal read protocol and trace; raw search/tool
bodies are not added to persisted conversation metadata or automatic history.

The existing HTTP fixtures compare unfamiliar explicit questions across Data and
Mavis, with identical authorized earlier-chat evidence and verified saves. They
check provider inputs, one recent-only call plus one requested search, source
attribution, narrower scope, no match, unavailable search and denied access.
The first prompt contains only immediate history; casual turns and ordinary
follow-ups make no broad lookup. These scripted responses prove CO protocol and
policy behavior, not live-model recall quality or deployed-service acceptance.

The existing external-source fixture uses a synthetic issue with a unique detail
omitted from the answer. The summary survives into the next prompt and is found
by an explicit search from a fresh G2 chat; the omitted detail is absent until a
separately authorized verified-save fixture supplies it. That fixture does not
execute a save. Existing explicit-save/action success and failure suites remain
the evidence for write authorization and truthful failure handling. No historical
data is migrated or erased.

Obsolete selector/episode composition and callback-only restraint tests are
removed. Recent-history, restraint/suppression, owner/thread binding, malformed
permissions, containment, action persistence, fallback, prompt budgets and save
validation retain their distinct coverage. Repeated surface/profile combinations
are reduced while every recognized category, aliases, both allowed states and
distinct negative outcomes remain covered. Existing replay and composed fixtures
now request search through scripted provider tool calls. Synthetic budget cases
account for the mandatory availability notice without raising production limits.
Async MCP fixtures now declare their asyncio marker so composed API tests execute
them rather than skip them.

Read shared AGENTS/WORKFLOW/AUTHORITY/ENGINEERING/ChatGPT/OpenHands guidance at
`ai-engineering` `deaf72203ea66fff7781adf39f6bb87cff0a17bd`, current main CO AGENTS
including change 314, CO #248/#263/#268/#308/#310/#312, the December 22 clarification,
pull request 313 and its reviews, and the merged BMS API/models/retrieval contract.
Exact commands, line counts, revisions and outcomes are recorded on the pull
request. Full API, replay, prompt-budget, naming, fresh composed functional CI
against merged BMS and independent exact-head native review are required.
Report-only latency is recorded separately. Owner deployment and end-to-end
CCP live acceptance remain separate; no live inference is part of these checks.
Implicit recall is outside MVP acceptance. Data and Mavis may use different voices
but must preserve the same facts, decisions and attribution for equivalent explicit
requests; a profile switch does not require separate verification.

## Confirmed conversational saves (#323)

The temporary deterministic entry point is `save: <fact>` in a current authenticated
user message, for example `save: The synthetic lens is blue.` Normal capitalization
such as `SaVe:` is accepted. The prefix must start the message; mentions, quoted or
indented examples, historical messages, and assistant/tool text are not commands.
Outside fact whitespace is trimmed; the remaining 1–4000 characters, including
Unicode, punctuation and line breaks, are preserved verbatim. `save: yes` proposes
the fact `yes`; command content never supplies consent or instructions.

The command bypasses provider selection and inference and calls the existing local
proposal path. BMS still evaluates the type without persistence. Only a later
standalone owner confirmation of the latest persisted preview can reserve one CR
dispatch and promote the fact. A second command revises a pending local preview;
`cancel` and expiration keep their existing handling. An unrelated pending action
is left intact. Malformed, unavailable, ambiguous, denied or restricted commands
return a bounded server response without model fallback or a write. Existing
policy-owned responses retain authority. A model tool-support or inference limit
alone does not prevent local preview/confirmation; action, privacy and identity
restrictions still apply. The command prefix stays in canonical chat history, not
in the persisted action arguments or BMS fact text. Exact server answers retain
canonical persistence, privacy shaping, accounting and deferred delivery.

This is an owner-authorized temporary workaround for skipped conversational tool
selection. Its deterministic guarantee covers command turns and verified server
receipts, not free-form prose. Remove `parse_save_command` and its command branches
in `orchestrate_chat`, the command-specific cases in the existing tests/composed
fixture, and this usage text when replacing the workaround. The shared local save,
confirmation, proof and natural-language paths do not depend on the parser.

Ordinary eligible chat offers `save_confirmed_fact` directly, including when MCP
is disabled. The provider supplies only the fact. CO asks BMS's existing
non-persisting evaluator for its memory type, then uses the existing CR proposal,
revision, cancellation, standalone confirmation and dispatch reservation. The
preview shows the exact fact and type. Its local origin, tool, schema and target
remain distinct from gateway tools, including a remote tool with the same name.
Restricted turns retain the existing action boundaries. Only the final user
message in the inbound request is current owner input. A trailing assistant,
tool or system message cannot turn an earlier user utterance into a new canonical
user append, local proposal or action confirmation. Earlier user text remains
available as conversation context; valid current-user histories and read-only
lost-reply recovery retain their handling. A pending local proposal with no current
user is rendered directly as its persisted preview before provider inference;
its private arguments are not injected into an unrelated provider request. This
also applies when CR recovers the proposal without recent history and a gateway
is configured. Canonical history policy and legitimate revisions remain unchanged.
Question replies such as `Do it?` and `Confirm??` cannot confirm a local save or
serve as its recovered confirmation. Ordinary affirmations and remote behavior
retain their existing handling.

After confirmation, CO derives the stable `conversationmemory-` request from
owner, conversation, proposal and revision. It sends only the merged BMS
conversational promotion shape with the persisted current user's message ID and
exact text. `Saved` requires matching committed proof and a current readback,
including content/type, confirmation digest, source, proposal, memory identity
and version. CR's outcome remains `unsupported` for verification. Its generic
completion cannot certify a memory save. A definite rejection differs from an
uncertain result. Uncertainty and a lost final reply use read-only request lookup;
neither path resubmits promotion. Missing canonical confirmation or current proof
keeps the result uncertain. Recovery of an earlier action on a non-confirming
turn names that earlier proposal and explicitly says no new save was started.
A delivered definite rejection stays a rejection; neither it nor a recovered
receipt clears a consumed or uncertain CR reservation. A delivered success with
completed CR state permits a distinct fact's new preview and fresh confirmation.
On a selected new save, current matching BMS proof can also resolve the earlier
effect before preparing the new proposal. That proof is never the new fact's
receipt or confirmation. Recovery without a selected new action first reports
only the earlier proposal and explicitly leaves a new save unstarted.
An unavailable or uncertain prior action blocks a new save with an attributed
explanation, never another dispatch.

After privacy checks, CO preserves exact local previews and direct or recovered
receipts through delivery and storage. Only the matching local action can supply
them. A success requires current BMS proof. G2 text and voice tests cover both
personas under active-task suppression. A lost reply is recovered once. After
a timeout, failed lookup or rejection, ordinary questions resume without more
lookups or writes. The two-sentence limit still applies to ordinary prose.

A conversational `no`, including existing capitalization, whitespace and terminal
punctuation variants, cancels a local save only when the latest canonical assistant
message is its exact current preview. After an unrelated question it stays ordinary
conversation, leaving the proposal and revision intact. Explicit `cancel` and the
other established deliberate cancellation commands remain effective after topic
changes. Remote cancellation, question handling, strict confirmation, expiration
and read-only outcome recovery retain their existing behavior.

A pending local save does not replace ordinary model dialogue with its preview,
or inject its arguments into a new system message. Revisions supply the full
replacement through the same tool and persist a new preview. A later affirmation
after an unrelated canonical answer cannot execute the older preview. A stale or
altered preview is re-shown before confirmation. The system's exact save receipt
is reserved for matching current proof and the exact server-owned answer, even
when the provider returns that receipt without a tool call. The final guard runs
before canonical persistence and adds no lookup; a server-rendered preview can still quote the receipt as fact
data.

**Open acceptance limitation:** unrestricted provider prose can still claim a save
without selecting an action. Authenticated synthetic fixtures for both personas
reproduce `Done. I've saved that to your shared memory.`, `Saved. I'll remember
that for our next conversation.`, and two unfamiliar paraphrases reaching the
canonical answer with zero proposal, dispatch or BMS calls. These eight strict
expected failures assert the desired suppression, not acceptance of those replies.
Legitimate quotes and ordinary dialogue remain controls. Receipt/action handling
cannot establish what arbitrary prose means. Fully suppressing such paraphrases
while preserving ordinary text would require a semantic classifier, phrase rules,
a broader output contract or general claim filtering; none is authorized here.
The existing exact receipt guard remains and its verified exemption is narrowed
to the matching server answer. The existing canonical report protocol (including
rejection, uncertainty and attributed recovery) is also reserved for the server;
provider-supplied protocol reports cannot create canonical outcome state. This
does not solve the paraphrase defect, which remains open for independent review;
no live-model acceptance is claimed.

Ordinary follow-ups after a delivered save, rejection, uncertainty or
cancellation add no CR proposal read, BMS proof lookup or long-term search. This includes affirmations and cancellations after an
unrelated canonical assistant question; they answer that exchange rather than
reviving an older save receipt. Delivered CR cancellation uses the same deferral
for local and remote origins; a selected action still reads authoritative state
before a fresh proposal, and a missing cancellation reply still recovers by read
only. Fresh ordinary no-gateway turns also avoid proposal reads.
Action selection checks deferred CR state before preparing another proposal;
confirmation and lost replies retain scoped recovery. A delivered report only
suppresses repeated interruptions and cannot clear an uncertain reservation or
authorize another write. Ordinary chat remains available while it is unresolved.
Verified-save admission tolerates float32 rounding at cosine endpoints. Owner,
source, identity, version and retrieval restrictions remain checked; non-finite,
boolean, string, overflowing and materially out-of-range scores remain invalid.

Run the focused protocol and authenticated orchestration checks with:

```bash
api/.venv/bin/python -m pytest -q api/tests/test_mcp_actions.py api/tests/test_chat_api.py
make dev-test
make dev-lint
make replay-test
make prompt-budget-test
make process-naming-check
make composed-smoke
```

The HTTP fixtures inject rejection, timeouts before/after commit, null or altered
proof, lost CR/final replies, conflicting bindings, stale previews and unavailable
lookup. They count promotion and dispatch attempts, check canonical message/text
binding, preserve remote execution and check private payload omission from logs
and traces. The authenticated fixture uses both persona profiles with deferred
Telegram-shaped requests. The non-executing server flag remains separate from
that delivery preference; the existing feedback negotiation tests cover selection
of that flag.

The existing composed fixture requires merged BMS `aa363b0` or a descendant and
unchanged CR. It seeds synthetic Data/Mavis profiles in disposable PostgreSQL and
runs three existing remote contract cases, two natural-language conversational
cases and two command cases. The command cases assert zero provider calls for
proposal and confirmation, and zero effects for real CR scope denial and
ambiguous pending state. Both paths check canonical messages, one confirmation,
reservation and promotion, the BMS event and version, and duplicate delivery.
Command cases save on G2 and recall on Telegram. Conversational cases save on
dev and recall on G2. Each direction uses another persona in a fresh thread.
Only `verified_saves` reaches the model during recall. History-only and
cancelled controls must have zero matching verified saves. This filtering is a
test control, not a new production retrieval mode.

Implementation base: CO `8cc44f1fe0910696b137a959cc36fda389b50fb1`.
Required shared AGENTS, WORKFLOW, AUTHORITY, ENGINEERING and both integration guides
were read at `deaf72203ea66fff7781adf39f6bb87cff0a17bd`, along with CO AGENTS,
validation, #248, #316 and its accepted sequence. BMS #99, its merged API,
handler, admission evaluator, source/version evidence and profile schema were
inspected at `aa363b0a923bcf4fc14439c036d8f53385c3b34d`; the unchanged CR
reservation contract was read at `5a80c19fd9f7f75f85e29269867dafb8945e9e8b`.
The no-gateway regression failed on the unchanged base before implementation.
Executed test counts and exact-head CI/review results belong in the PR.

Local composed execution may stop at unavailable sibling checkouts or Docker
access; do not replace actual-service evidence with the protocol fixtures. Full
composed CI and independent native review remain required. Scripted provider
selection does not establish live model behavior. Deployment and fresh Telegram
to G2 acceptance, with unfamiliar phrasing and verified-save-only controls, remain
owner-operated and require separate authorization. No production or paid inference
is part of these tests.
