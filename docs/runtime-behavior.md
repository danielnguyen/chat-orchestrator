# Runtime behavior

This document describes the current `POST /v1/chat` orchestration path and its integration boundaries.

## Request lifecycle

For each chat request, Chat Orchestrator:

1. validates a supplied conversation or resolves an omitted conversation through Basic Memory Store;
2. identifies the final user-role entry as the current user turn;
3. when Cognitive Runtime is configured, admits that turn before persistence or other turn-scoped work;
4. resolves enabled turn-scoped policy from the admitted runtime session and turn;
5. persists the current user turn under the same UUID admitted by Cognitive Runtime;
6. resolves the active profile and retrieves bounded conversation context;
7. optionally retrieves external read-only context from Data Source Aggregator;
8. assembles prompt layers within the configured budget;
9. selects a model and provider through routing policy;
10. invokes the provider or a policy-compatible fallback;
11. executes an authorized connector action when the capability flow permits it;
12. persists the assistant message and a bounded request trace; and
13. returns the answer, routing status, public sources, and any pending action.

Optional integrations are non-authoritative unless their owning policy explicitly supplies a decision. Registration or availability alone does not grant an action permission.

### Durable synchronous work

An actual current user turn gets one BMS work item after conversation resolution
and mandatory runtime admission. The existing request ID, owner, conversation,
nullable client ID, and surface are bound immutably. Work starts as `pending`;
the canonical user message must be acknowledged before it becomes `running`.
Failure to persist that user message prevents cognition and attempts a bounded
`dependency_unavailable` work failure while retaining runtime abandonment.

The same synchronous reasoning and action-authority path runs unchanged. After
the canonical assistant message, ordinary trace, and claim/support handling have
finished, work becomes `completed` with that exact assistant message ID. The
early handled claim/history explanation path follows the same completion rule.
A persisted refusal, qualification, or degraded response may be a completed work
result: response status and work lifecycle are separate concepts.

Exceptions before completion attempt bounded `execution_failed` (or
`dependency_unavailable` for distinguishable storage/dependency failures).
Failure to record failure does not mask the original exception. If completion
cannot be confirmed, orchestration fails conservatively; it does not return a
normal success, generate another answer, retry, or overwrite a possibly completed
work item. Existing non-pending work returned for the same request is not executed
again. Startup interruption reconciliation is described below; computation is never resumed.

Work stores references, not prompts, evidence, or duplicate answer text. The BMS
client strictly validates exact work projections and explicit current-work
resolution. Synchronous turns never set that locator. `/v1/chat` returns its
existing response fields, with no work ID, pending disposition, or polling URL.
There is no worker or retry/reclaim policy. Conversation
retirement and message-append rules, privacy, cognition, and action confirmation
remain unchanged; work identity grants no additional authority.

### Delivery waiting and process lifetime

`/v1/chat` defaults to synchronous delivery. A caller may supply
`allow_deferred: true` together with an integer `delivery_wait_ms` from 100 to
30000. Neither field enters the orchestration payload or cognition. Supplying
only one control is invalid.

Detachment is eligible only with Cognitive Runtime configured, the capability
registry disabled, and no capability confirmation. Otherwise the same request
runs synchronously. In particular, capability/action continuations are not
backgrounded.

An eligible request starts exactly one invocation of `orchestrate_chat` in a
module-owned task registry. A defensive, non-authoritative admission observer
signals only after the exact pending BMS work association is accepted. The
delivery deadline starts then, not during conversation/runtime admission.
Observer failure cannot affect canonical execution. An early result/error or a
result inside the budget retains the ordinary HTTP 200 response/error contract
and never writes the current-work locator.

When the budget expires, the same task continues. HTTP 202 contains exactly
`request_id`, `conversation_id`, `work_id`, and `delivery_status: "pending"`.
There is no answer, pending assistant message, or speculative result. With a
non-null client ID, the explicit BMS current-work locator must be confirmed for
that exact owner/client/work before returning 202. Locator failure falls back to
waiting for the same task, not another computation. A null client needs no
locator. Completion just after the timeout remains a valid deferred delivery
event. Timeouts and HTTP waiter cancellation do not cancel the owned task;
completed tasks are removed and unexpected exceptions are consumed with bounded
logging.

Startup opens RuntimeClient when configured, reconciles CR interrupted turns
with one new startup request ID, then reconciles BMS interrupted work using its
bodyless endpoint. Only then does the lifespan yield to admit traffic. Without
CR, BMS reconciliation still runs. Any required failure/malformed response fails
startup closed and closes the runtime pool. A later start can safely repeat both
idempotent operations; there is no cross-service rollback. Shutdown cancels and
gathers owned tasks so existing lifecycle cleanup runs before closing runtime.
Process crashes are handled by the next startup's reconciliation, not resumption.

This mechanism assumes **one active CO process and one Uvicorn worker**. The
operator must ensure the former sole executor is gone before starting its
replacement. Overlapping executors/workers are unsupported and would require
revisiting execution ownership. No queue, broker, worker service, lease,
heartbeat, retry/reclaim policy, or client-specific adapter behavior is added.

## Exact durable work status and result

The normal service key protects both read-only endpoints:

- `GET /v1/work-items/{work_id}?owner_id=...&conversation_id=...`
- `GET /v1/current-work?owner_id=...&client_id=...`

Exact lookup requires the owner and original conversation, not possession of a
work ID alone. It calls only BMS's exact work-result read. Its strict public
projection contains `work_id`, `conversation_id`, `request_id`, `state`,
`failure_code`, and `result`. Pending/running/failed work has `result: null`;
only failed work has a bounded existing failure code. Completed work contains
`result: {assistant_message_id, answer}`, where `answer` is the exact canonical
BMS assistant-message content, unchanged. Provisional messages are never
results. This does not reconstruct the synchronous ChatResponse: no sources,
profile, selected model, trace, or answer-status metadata is fabricated.

Current lookup returns exactly `{status: "none", work: null}` when no explicit
owner/client locator exists. Otherwise it reads the exact work named by that
locator and returns `{status: "resolved", work: <public projection>}`. Work,
owner, conversation, request, originating client/surface, and creation timestamp
must match between the two BMS reads; lifecycle may advance. A disappearing or
inconsistent resolved item fails closed, never becoming `none` or a recency
search. Polling does not change the locator or originating provenance.

Missing/wrong-owner/wrong-conversation exact work has the same bounded
`404 {detail: "work_not_found"}` response. Unavailable, malformed, or inconsistent
dependency state has bounded `503 {detail: "work_unavailable"}`. No dependency
exception text or private content is returned on error. Owner/client/surface,
timestamps, internal metadata, and reverse bindings are not public fields.

Already-admitted work remains readable under its original owner/conversation
after retirement; reads do not reopen the conversation. Another authorized
surface may read the same exact result without rewriting its provenance.
Neither endpoint invokes cognition, providers, DSA, CR, routing, semantic/history
retrieval, or writes messages, traces, claims, work, or current-work associations.
Repeated polling returns durable state without recomputation or answer duplication.

## Conversation resolution

When a request supplies `conversation_id`, Chat Orchestrator performs an exact
Basic Memory Store lookup scoped to the request owner. It does not first invoke
the same-client resolver. Missing, owner-mismatched, malformed, or unavailable
targets return one bounded generic failure before message append, retrieval,
profile resolution, provider calls, capability or connector work, and trace
persistence. The failure does not reveal whether the conversation exists or
expose retained conversation content.

An exact open conversation remains explicitly resumable after the 1,800-second
omitted-ID freshness interval while it is inside the seven-day durable
retirement horizon. With Cognitive Runtime enabled, Chat Orchestrator resolves
the exact runtime thread revision, repeats the owner-scoped Basic Memory Store
authorization read, and admits the turn only against that captured revision.
The second durable read prevents a lifecycle transition that occurred during
runtime inspection from being bypassed. A lifecycle change after the second read
is still fenced by either the Cognitive Runtime reservation/revision boundary or
Basic Memory Store's open-state message-append enforcement.

An exact open conversation whose durable activity is strictly older than the
seven-day cutoff must pass retirement evaluation before it can continue.
Chat Orchestrator sends the same absolute timezone-aware UTC cutoff and exact
durable activity fact to Cognitive Runtime. Cognitive Runtime may reserve only a
consistent idle thread whose runtime activity is also strictly older than the
cutoff. Active threads wait; contended, unavailable, inconsistent, and missing
runtime state decline conservatively. Equality with the cutoff remains inside
the grace boundary.

For a reserved thread, Chat Orchestrator asks Basic Memory Store to transition
the exact owner-scoped conversation from `open` to `closed` using Cognitive
Runtime's captured durable activity as `expected_updated_at`. A confirmed close
is finalized once in Cognitive Runtime, advancing its thread revision and
removing the persistent reservation. If the durable close is ambiguous or
fails, Chat Orchestrator performs one exact durable reread: confirmed `open`
allows one reservation-cancel attempt, confirmed `closed` is finalized without
cancellation, and confirmed `superseded` is not substituted or cancelled.
Failed reconciliation leaves the reservation conservatively fenced. Lifecycle
POSTs, cancellation, and finalization are not generically replayed.

A supplied conversation authoritatively observed as `closed` or `superseded`,
or durably confirmed closed by this request, returns the supplied identifier
with `conversation_disposition="non_current"`. No replacement is selected and
no retained content or internal reservation/revision detail is exposed. Generic
missing, owner, transport, malformed-response, policy, admission, or provider
failures omit this disposition and therefore do not authorize a client to
discard a cached identifier.

The conversation's originating client may differ from the current request
client. A valid continuation appends new messages with the current `client_id`
and current surface metadata while leaving historical provenance unchanged.

When `conversation_id` is omitted and Cognitive Runtime is configured, Chat
Orchestrator derives a timezone-aware UTC activity cutoff from its existing
1,800-second freshness horizon. It makes one owner-wide Basic Memory Store
request for open conversations updated at or after that cutoff, with a limit of
nine. Basic Memory Store applies this mechanical durable-activity filter before
the limit. Cognitive Runtime accepts at most eight candidates, so zero through
eight rows in the filtered population form a complete bounded set; nine rows
make the submitted first eight explicitly incomplete. The Basic Memory Store
cursor is validated but is not used as completeness evidence, and Chat
Orchestrator does not paginate or select by result order.

Each candidate sent to Cognitive Runtime contains only its durable conversation
ID, open lifecycle state, and durable update time. Cognitive Runtime combines
those facts with its existing thread state and returns `resume`, `create_new`,
`clarify`, `wait`, or `decline`. A resume uses the exact selected conversation
and binds the returned thread revision into atomic turn admission. Create-new
first makes one bounded best-effort cleanup attempt, then makes one direct
durable conversation creation request and admits without a selected revision.
Cleanup lists at most four owner-scoped open conversations strictly older than
the same seven-day cutoff, asks Cognitive Runtime to evaluate each, and closes
at most one confirmed-safe thread. It does not paginate or use Basic Memory
Store ordering as retirement authority. Cleanup wait, decline, conflict, or
dependency failure cannot prevent the already-authorized new conversation.
Clarification, wait, decline, and mandatory dependency
failures return a null conversation ID before admission, message persistence,
profile or retrieval work, providers, capabilities, actions, claims, or traces.
Adapters store and reuse only non-null conversation IDs.

Selection does not use semantic retrieval, a provider or model, durable row
order, raw recency alone, titles, content, originating or current client,
current surface, message counts, embeddings, or adapter state. The surface is
selection context only and is not treated as a permission signal. Filtering the
candidate population by durable activity is candidate-set hygiene, not a
selection decision: Cognitive Runtime still evaluates eligibility and
staleness independently, and raw recency cannot choose a conversation. The
fixed 1,800-second freshness interval preserves the bounded compatibility
horizon; it does not establish a general presence policy.

When Cognitive Runtime is not configured, omitted IDs retain the same-owner,
same-client rolling resolver as explicit compatibility behavior and do not run
opportunistic retirement. Exact supplied IDs inside the seven-day grace boundary
retain their compatibility behavior. An exact over-horizon open conversation
cannot continue because runtime retirement safety cannot be established; it
remains durably open and returns a bounded generic failure without a
`non_current` disposition.

## Turn admission and current-user persistence

When Cognitive Runtime is configured, Chat Orchestrator allocates one durable
message UUID for the final user-role entry and starts the runtime turn with that
UUID before current-user persistence, profile resolution, retrieval, provider,
capability, connector, action, claim, or trace work. Contended, unavailable, or
malformed admission stops with one bounded response and performs none of those
operations. A timeout, transport failure, or HTTP 502, 503, or 504 receives at
most one exact admission retry with the same request and message identities.

After admission, turn-scoped governance, persona containment, relationship
policy, and restraint use the admitted runtime session and turn identifiers.
Chat Orchestrator then appends only the final user-role entry; earlier user and
assistant entries remain bounded request context and are not re-persisted. The
Basic Memory Store append uses the admitted UUID. An ambiguous eligible append
failure receives one exact retry with the same UUID and payload. If durability
still cannot be confirmed, the runtime turn is abandoned best-effort and no
retrieval, provider, capability, action, claim, or trace work proceeds.

When Cognitive Runtime is not configured, the compatibility path still persists
only the final user-role entry and continues without fabricating an admission.
That path is not admission-protected. Assistant appends remain server-generated
and are not silently retried.

Each HTTP request still receives a fresh server-owned request ID. Completed
response replay across a resend or orchestrator restart is not provided. A
request without a user-role entry retains its existing compatibility behavior
without an invented durable current-user identity.

## Cognitive Runtime transport lifecycle

When Cognitive Runtime is configured, application startup opens one owned HTTP
client with a bounded connection pool. All Cognitive Runtime requests reuse that
client and its keep-alive connections. The default pool permits at most 20
connections, retains at most 10 idle connections, and expires idle keep-alive
connections after five seconds. Startup creates the client without making a
Cognitive Runtime request, and application shutdown closes the pool.

The generic transport sends each request once. A timeout or transport failure
invalidates and closes the affected client without replaying that request. A
later separate request may create one replacement client while the application
is still running. HTTP status errors, malformed responses, and response-policy
validation do not trigger transport replacement or replay. Exact retries owned
by an orchestration operation remain outside the generic transport.

When Cognitive Runtime is disabled, no Cognitive Runtime HTTP client is opened.
Memory Store, Data Source Aggregator, provider, source, and health-check clients
retain their existing transport behavior. Connection reuse alone does not
establish an end-to-end latency guarantee, add concurrent policy evaluation, or
authorize policy-result caching.

## File-backed retrieval

Basic Memory Store owns file ingestion, object storage, derivation, and retrieval. Chat Orchestrator does not implement a separate ingestion pipeline.

When the retrieval bundle contains `bundle.artifact_refs`, Chat Orchestrator:

- converts eligible file snippets into bounded system context;
- keeps recent conversation messages in the assembled prompt;
- applies truth, memory-hygiene, privacy, and prompt-budget decisions before provider invocation;
- includes only prompt-selected, user-visible file references in the response `sources`; and
- records structural source identifiers, counts, inclusion status, and omission reasons in the trace rather than copying full file contents.

If retrieval is unavailable or malformed, the request follows the bounded degradation path. It does not invent file context or expose dependency exception text.

## Optional Data Source Aggregator integration

Data Source Aggregator (DSA) provides read-only external context through
`POST /v1/context-pack` and `POST /v1/sources/context`. It is disabled by default.

Ordinary authorized conversations on tool-capable routes offer
`search_personal_sources` and `read_personal_worksheet` without client opt-in.
Only a model-selected call executes a read. Search is a bounded discovery sample:
its `complete` flag is always false, even when DSA reports
`budget.truncated=false`, since candidate limiting precedes that accounting.
Search preserves bounded source IDs/references and `available_context` descriptors.

The worksheet tool takes only a configured `source_id`, either known already or
discovered through search. It reuses DSA's `configured_worksheet` operation with
request ceilings of 250 records, 50,000 serialized UTF-8 bytes and 32,000 text
characters. DSA's configured limits and `allow_full_fetch` still apply; these
request ceilings do not increase source permissions. The ordinary response
validator accepts that text bound without changing governed evidence validators.
A matching, validated, nonempty worksheet response without errors, warnings or
truncation is marked complete only for that configured worksheet. Empty, partial
or failed reads do not establish absence or exhaustive totals. Full worksheet
content is delivered without the search projection's five-item/8,000-character
cut. If the existing route input budget forces compaction, completeness is revoked
and the model receives partial-result guidance, or no follow-up if it still cannot fit.

The existing source inventory, surface/provider restrictions, local-only policy,
mandatory containment, provenance and persistence checks apply to both DSA tools.
No new action authority or execution budget is introduced. Search, worksheet read
and answer fit within the existing three-round/five-call/four-inference ceilings.
The opt-in compatibility and governed paths below remain separate.

Service configuration uses:

- `DSA_ENABLED`
- `DSA_BASE_URL`
- `DSA_TIMEOUT_MS`
- `DSA_API_KEY`

The current defaults are documented in [`api/.env.example`](../api/.env.example). When `DSA_API_KEY` is set, Chat Orchestrator sends it in the DSA `X-API-Key` header and does not include it in traces.

When governed evidence acquisition is disabled, the compatibility path still
requires request-level opt-in through `external_context_enabled` or an enabled
`external_context` object. When governed evidence acquisition is enabled and
its server dependencies are available, Cognitive Runtime owns admission: the
client fields supply optional source, scope, sensitivity, exact-reference, and
result-bound inputs, but do not decide whether evidence governance applies. An
effective `local_only` policy always suppresses the external call.

Explicit `source_ids` are optional. Source selection remains owned by Data Source Aggregator; use `source_ids` only when the caller truly needs a bounded source subset.

### Basic request

```json
{
  "owner_id": "owner",
  "client_id": "client",
  "surface": "chat",
  "messages": [
    {
      "role": "user",
      "content": "Summarize the recent conversation."
    }
  ],
  "sensitivity": "private"
}
```

### Request with targeted external context

```json
{
  "owner_id": "owner",
  "client_id": "client",
  "surface": "chat",
  "messages": [
    {
      "role": "user",
      "content": "Check the maintenance source for recent service history."
    }
  ],
  "sensitivity": "private",
  "external_context": {
    "enabled": true,
    "source_ids": ["example_source"],
    "domain_tags": ["maintenance"],
    "allowed_sensitivity": "medium",
    "max_results": 5
  }
}
```

### DSA trace outcomes

The request trace reports one of these high-level outcomes:

| Status | Meaning |
| --- | --- |
| `disabled_by_service` | DSA is disabled in service configuration. |
| `disabled_by_request` | The request did not opt in. |
| `skipped_local_only` | Effective local-only policy prohibited the external call. |
| `success` | DSA returned usable items and external context was available for prompt assembly. |
| `success_no_items` | DSA returned no usable items; chat continued without external context. |
| `error` | The client was unavailable, timed out, returned an HTTP error, returned malformed data, or failed unexpectedly. |

Successful traces contain bounded fields such as item count, sources used, error codes, budget truncation, and whether context was injected. When valid diagnostics are supplied, Chat Orchestrator may also record selection mode, considered and selected source IDs, ranking mode, bounded per-source candidate counts, source score bands and reasons, and candidate truncation. Malformed diagnostics are omitted rather than copied through.

DSA failures are non-fatal to normal chat execution. Memory writes remain separate and continue to belong to Basic Memory Store.

For a manual integration check, start DSA at the configured base URL, enable it in `api/.env`, restart Chat Orchestrator, and send the targeted request above. Then stop DSA and repeat the request to confirm that chat continues with a bounded DSA error status.

## Governed targeted evidence acquisition

The first governed evidence-acquisition path is disabled by default with
`EVIDENCE_ACQUISITION_ENABLED=false`. Enabling it also requires a configured
Cognitive Runtime, enabled interaction governance, and `DSA_ENABLED=true`. It
does not make evidence planning universal. For an eligible admitted normal turn,
Chat Orchestrator asks Cognitive Runtime for the evidence shape even when the
client supplied no external-context opt-in. An effective `local_only` policy,
pending capability continuation, matched capability path, or retrieval
suppression still prevents entry.

For an eligible normal chat request, Chat Orchestrator uses the existing
interaction-governance result and first asks Cognitive Runtime to derive a broad
evidence shape. A `not_applicable` result returns to ordinary answering without
listing, searching, fetching, or expanding DSA sources. A derived result then
reads the governed DSA source inventory, adapts the neutral source capabilities,
and asks Cognitive Runtime to compile an evidence plan. Governed execution
proceeds when that ready plan selects a strategy Chat Orchestrator can execute:
`targeted_retrieval`, `exact_fetch`, `hybrid`, or the bounded structured-field
contract described below. Admission follows the selected strategy and exact
planned source scope rather than treating the reasoning task shape as an
execution allow-list. Bounded trace metadata
distinguishes `client_request`, `evidence_policy`, and `not_requested` activation
without storing the task text.

Source IDs narrow semantic retrieval to governed source registries. They do not
identify exact items and continue to use one DSA context-pack call. The optional
structured `external_context.exact_source_refs` collection instead identifies
individual opaque records, each associated with a source ID. Exact references
require explicit external-context opt-in. A supported exact plan makes one
bounded DSA fetch call per normalized reference, requests no raw connector data,
attempts every declared reference without retry, and never falls back to
semantic search. Every response must match the declared source ID and exact
reference.

Configured source inventory entries may also carry an optional strict
`scope_refs` object with bounded `time`, `version`, `domain`, and `project`
identifiers. Legacy entries without this object remain valid. A request may use
the same shape at `external_context.scope_refs`; requested dimensions match
configured values exactly and conjunctively, then narrow the source universe
already declared by exact references, source IDs, or domain tags. A selector
with no configured match stops before evidence-plan compilation or acquisition.
For an unrequested dimension, Chat Orchestrator derives a reference only when
every source in the non-empty declared universe has the same non-null configured
value. The resolved four references enter the existing declared scope and
acquisition premise sent to Cognitive Runtime. Per-source scope metadata is not
added to Cognitive Runtime source descriptors, provider evidence, retained
manifests, claim records, history output, or user-visible responses.

Context-pack items may also declare bounded `available_context` descriptors for
connector-owned expansion modes. The targeted path strictly validates and then
removes those descriptors without executing them.

The hybrid path accepts a ready plan over one to eight selected sources with no
exact references. Every selected source must be available and support both
targeted retrieval and context expansion. The same bounded executor is used for
comparison, contradiction-sensitive, historical, decision-support, and other
planning shapes when Cognitive Runtime selects `hybrid`; no task-specific
reasoning executor is introduced. Strategies not implemented by the current DSA
adapter, including native `bounded_full_context` and `structured_query`, remain
fail-closed at this caller boundary.

Hybrid execution makes one targeted context-pack request over the exact planned
source IDs. Usable authorized results are retained when another selected source
is missing or fails; the missing coverage remains explicit for sufficiency and
claim-support policy. In stable source order, it
chooses the first result that declares an expansion option and that result's
first connector-declared mode. It makes at most one sequential context call per
source, with no retry, replacement search, connector-specific inference, or
provider-selected target. Each call uses a bounded budget of five rows, 50,000
serialized bytes, and 12,000 text characters. Missing descriptors, empty or
malformed responses, dependency failure, and truncation remain explicit bounded
attempt outcomes.

Targeted items precede expanded items in the combined prompt evidence; expanded
items are grouped by planned source order, and duplicate references are removed
deterministically while preserving the targeted item. Descriptors, modes, URLs,
raw connector data, and cache internals do not enter the provider prompt.

After prompt assembly, Chat Orchestrator reports requirement outcomes based on
what was actually acquired and what external context survived into provider
reasoning.
Selected-source, candidate, contradiction-search, counterevidence, historical,
delivery, complete-scope, and truncation facts describe mechanical acquisition
coverage; they do not claim that deterministic code performed the semantic
reasoning. Ordinary bounded context is not proof of complete scope. General
reasoning may use partial retained evidence, while Cognitive Runtime remains
responsible for qualifying or withholding claims whose material coverage was
not established.
Process-failure diagnosis follows the acquisition strategy that actually ran.
It remains bounded recovery for dependency, malformed-response, retrieval-limit,
and mechanical aggregate failures; an unfamiliar downstream reasoning operation
does not trigger diagnosis, and a successful governed reasoning result does not
need the diagnostic provider.
For exact fetch, every declared reference must return a valid untruncated result,
and every returned reference must survive in the final provider prompt. Partial,
missing, malformed, failed, truncated, or prompt-filtered exact coverage cannot
authorize a provider conclusion.
Cognitive Runtime evaluates those facts. An insufficient or unknown result never
authorizes the requested factual conclusion. Most unsupported, exhaustive,
absence-sensitive, contradiction-sensitive, historical, decision-support,
clarification, malformed, or dependency-failed paths remain provider-free. Their
bounded response names actual material requirement gaps and distinguishes failed,
filtered, truncated, unsupported, unavailable, unknown, missing, partial,
excluded, not-attempted, and unresolved-contradiction outcomes.

A sufficient result enters grounded evidence mode with no capability tools. The
selected answer model must explicitly declare `structured_output: json_schema`
in the model registry; provider identity and model naming do not imply support.
An unsupported selected route is not called and fails closed without an
unstructured downgrade. A supported call receives both the required
prompt-budgeted response contract and a strict JSON-schema response format. Its
candidate contains a closed conclusion disposition and one to eight distinct
source references with exact extractive excerpts. Each reference must identify
one prompt-retained external item, and each whitespace-normalized excerpt must
be a case-preserving, token-bounded substring of that item. Returned-but-not-
retained references, forged references, paraphrases, case changes, reordered
text, duplicate references, and malformed JSON fail the unchanged local
validator.

After a successfully returned candidate fails that validator, Chat Orchestrator
may make exactly one repair call with the same model, evidence scope, strict
response format, and zero tools. The repair prompt is rebuilt through prompt
budgeting, contains only the closed validation reason and the original governed
evidence, and never contains the rejected candidate. It has no fallback and
cannot trigger another repair, acquisition, or Cognitive Runtime call. Transport
failure before any candidate retains the existing single fallback policy only
when that fallback also explicitly supports `json_schema`; otherwise the route
fails closed.

Chat Orchestrator renders the conclusion, neutral excerpt attribution,
limitation disclosure, and task-specific scope boundary from deterministic
templates. Arbitrary provider prose is never part of a governed evidence
answer. A final invalid candidate produces a degraded, user-safe response
without raw provider content while retaining the truthful acquisition manifest
and provider-call count. This does not add generic acquisition or execution
failure-cause rendering. A
`sufficient_with_limitations` result adds a deterministic disclosure derived
from optional requirement evaluations, plan limitations, and bounded trusted
inventory counts when those counts are established. Distinct causes are
deduplicated, sorted, and capped; private source identifiers and provider output
do not enter the disclosure.

Every governed successful targeted answer receives a stable statement that only
the targeted sources were checked. This applies to semantic retrieval and exact
fetch independently of provider wording.
Hybrid comparison facts are satisfied only when every planned source contributed
targeted evidence, one successful expansion, and prompt-retained evidence, with
at least two expanded source scopes surviving prompt budgeting. There is no
targeted-only fallback. Every governed successful comparison receives a stable
selected-source and bounded-context statement.
The provider candidate cannot select or upgrade the plan, acquisition facts,
sufficiency status, limitation disclosure, answer constraints, source authority,
or scope boundary. Reapplying the final-answer policy does not duplicate or
cross-apply policy-owned paragraphs.

For the exact Cognitive Runtime combination `targeted_lookup`, insufficient or
unknown evidence, unsupported conclusion withheld, and provider allowed, Chat
Orchestrator instead enters advisory evidence mode. Provider permission is not
conclusion permission. CO rebuilds the prompt once with mandatory advisory
guidance, removes the grounded JSON contract and external evidence context, and
makes one natural-language provider attempt with no tools. A transport fallback
receives the identical messages and prompt fingerprint, also with no tools.

After privacy enforcement, CO places the provider body between fixed statements
that verification was not established and that the body is only working
direction. An empty body receives a neutral next-verification suggestion. The
exact wrapped answer is degraded, source-free, bound to the acquisition manifest,
and persisted. Advisory mode exposes no capability descriptors to the provider,
parses or executes no capability request, creates no pending action or trusted
claim, appends no memory callback, and runs no claim capture or response-action
rewrite. The prompt trace retains only bounded mode, layer, tool, rebuild, and
fingerprint facts—not provider prose. CR, DSA, and next-step dependency failures
cannot be converted locally into advisory permission. Only configured DSA sources
can be acquired; this mode adds no connector or verification guarantee.

The bounded exhaustive executor accepts only a ready
`bounded_exhaustive_review` plan with no limitations, no exact references, the
sole `hybrid` strategy, complete declared-scope coverage, contradiction search,
and exactly five material requirements: authoritative inventory, complete scope
coverage, contradiction search, context delivery, and no material truncation.
Trusted DSA metadata must establish a complete `configured_sources` inventory
whose declared scope resolves to exactly one enabled, ready, authoritative
Google Sheets source advertising both search and context operations. Legacy,
partial, unknown, unavailable, multi-source, optional, supplemental, disabled,
or unavailable scope remains unsupported. Source names, categories, question
text, result content, and provider prose cannot confer authority or completeness.

This executor uses one targeted context-pack request only to discover a seed.
The response must associate that exact source across its items and diagnostics,
contain no errors, and include a result with the exact connector-declared
`configured_worksheet` mode. Descriptor descriptions are ignored; the existing
comparison path still selects its first connector-declared descriptor. The
exhaustive executor makes exactly one context call using the seed reference,
the exact named mode, and fixed limits of 20 rows, 50,000 serialized bytes, and
12,000 text characters. It does not retry, choose `nearby_rows`, try another
seed, fetch another source, or fall back to targeted evidence.

A positive context response must be untruncated and error-free and contain
exactly one raw-free, URL-free Google Sheets `spreadsheet_range` result with no
further expansion descriptors. Only that complete range enters prompt
assembly—the targeted seed is excluded. Authoritative-inventory and complete
scope facts come from trusted inventory and the successful expansion contract,
while context delivery, contradiction-search availability, and no-material-
truncation also require the complete range to survive prompt budgeting. Targeted
seed-search or candidate truncation remains visible in bounded diagnostics but
does not truncate the complete material evidence set after a successful full
expansion. Empty, missing-descriptor, malformed, failed, truncated, or
prompt-filtered outcomes remain explicit and block the provider through the
existing sufficiency gate. An empty worksheet does not prove absence.

The retained manifest records one bounded configured-worksheet attempt,
returned-versus-retained reference state, aggregate outcomes, and prompt-aware
requirement facts without storing worksheet text. Its identity changes with the
seed, mode, outcome, context query, returned count, and delivery state. Existing
identifier suppression clears sources, seed and returned references, context
modes, query identifiers, and attempt details while retaining safe aggregate
counts. Exhaustive acquisition does not broaden claim-support capture or the
historical explanation renderer. It supports neither multi-source exhaustive
review nor ready-with-limitations plans and adds no absence proof. Every
successful bounded exhaustive answer receives a stable statement that
completeness applies only to the declared source scope that was checked and not
to sources outside it.

The final request trace retains a bounded `prompt.evidence_acquisition` manifest.
It records structural shape, inventory, plan, acquisition, delivery, sufficiency,
and limitation outcomes; the exact persisted assistant-message identifier; and a
digest of the final user-visible answer. Exact manifests distinguish attempted,
returned, retained, omitted, and unsuccessful references and retain only bounded
attempt counts and outcomes. They do not copy fetch response bodies. The manifest
does not retain the question text,
source text, source titles or descriptions, provider output, credentials, raw
dependency errors, confidence values, prompts, or hidden reasoning. Existing
privacy suppression removes source and exact-reference identifiers while
retaining counts and statuses.
Hybrid manifests additionally retain one bounded expansion attempt per planned
source and aggregate satisfied, unknown, failed, filtered, truncated, and
unsupported counts. Manifest identity includes the bounded target, declared
mode, and outcome history. Privacy suppression clears source IDs, seed
references, context modes, and internal context query IDs while preserving
aggregate attempt semantics. Expanded evidence is not automatically claim
support.

For a valid governed candidate with exactly one selected excerpt and a
non-mixed disposition, Chat Orchestrator may create a narrow trusted
single-claim candidate after policy rendering and privacy enforcement. Claim
calibration receives only the policy-owned conclusion anchor and that validated
external-source reference; provider JSON, unselected retained evidence, and
merely acquired evidence are not claim support. An opaque reference that does
not fit the bounded claim identifier contract is represented by a deterministic
SHA-256-derived identifier. Multiple excerpts, mixed dispositions, compound
responses, privacy suppression, malformed candidates, actions, callbacks, and
briefs remain claim-ineligible. Existing artifact claim capture is unchanged.

The complete governed final answer is then persisted as the assistant message.
The manifest is bound to that message and to a SHA-256 digest of the exact
complete UTF-8 response. The claim-anchor digest independently identifies only
the normalized calibrated first paragraph, so the two digests truthfully differ
when a limitation or scope paragraph is present. Before a linked claim is stored,
Chat Orchestrator requires the manifest digest to match the exact final answer
and the normalized first response paragraph to match the calibrated claim
exactly. Later-only, substring, paraphrased, headed, bulleted, empty, or modified
first paragraphs fail closed.

The request trace containing the bound manifest is persisted before the claim
record is created. Only the validated manifest identifier is added at the top
level of the claim-record request. The calibrated evidence reference remains the
one validated file or external reference actually used to support the claim;
source inventories, acquisition attempts, unselected returned or retained
external references, policy paragraphs, and sufficiency details are not copied
into claim support or calibration.

Manifest association is validated independently of provider text. It requires an
attempted acquisition, a ready plan, matching sufficient top-level and nested
outcomes, exact agreement with the bound assistant-message identifier and full
response digest, and exact first-paragraph claim association. A malformed,
unsupported, insufficient, or mismatched association skips claim-record
persistence without retry or an unlinked fallback, while preserving the
assistant response and request trace. Claim diagnostics retain only bounded
association status and whether a link was established; they do not duplicate the
manifest identifier, response, or body. Ordinary non-evidence claims continue to
use the legacy unlinked payload. This association does not expand the current
single-sentence, single-file claim-capture boundary, infer which external item a
provider used, or treat every acquired item as claim support.

Ambiguous evidence tasks and unsupported plans or strategies return bounded,
provider-free responses. A `not_applicable` result continues through the existing
ordinary chat path without DSA acquisition when governed admission owns the turn.
Briefs, capability and action flows, pending-action
continuations, and claim-explanation follow-ups remain outside governed execution;
an exact-reference request at one of those boundaries fails closed instead of
entering a legacy path. Bounded full context, structured queries, hybrid
acquisition outside the bounded cross-source comparison and exact one-source
exhaustive paths, and execution of absence-sensitive, broader contradiction,
historical, or recommendation plans are not implemented here. Hybrid manifests
are retained truthfully, but
the historical `What did you check?` renderer continues to support linked
targeted and exact manifests only. For the immediately previous response it
checks the manifest digest against the exact supplied assistant message and
associates the normalized first paragraph with the retained claim anchor. A
quoted-anchor explanation continues to select the exact normalized retained
claim and relies on the immutable claim/manifest association already validated
by the memory service; it does not fetch historical message content. This is a
compatibility check, not trace-first history resolution. Hybrid-specific
historical explanation remains separate work and is never reconstructed by a
provider.
The public chat response fields are unchanged.

The semantic evidence interpreter and generic evidence reasoner use strict
provider JSON schemas plus deterministic local validation. Machine-expressible
model-owned derivation structure, including divide arity and exactly one value
or prior-derivation reference per operand, is part of the provider schema.
Cross-field interpreter relationships that the supported schema subset cannot
express are handled only in a conservative direction: multiple candidates
cannot remain resolved, no-match candidates and unusable aggregate detail are
discarded, and an unusable ambiguity remains rejected. Candidate source IDs,
aggregate field scope, evidence references, capability exclusion, deterministic
execution, and Cognitive Runtime conclusion authority remain independent local
checks and cannot be relaxed by provider output.

Rejected provider output retains the existing bounded failure behavior and may
add privacy-safe `failure_code` and `failure_detail_code` fields to the
semantic-interpreter or general-reasoning trace. Both fields use closed,
system-authored structural identifiers. The coarse codes distinguish completion
dependency, envelope, refusal, or JSON failures; proposal schema or
self-consistency failures; unauthorized references or scope; forbidden
capability output; and invalid derivation contracts. Detail codes identify the
specific parser boundary when one is safely known. Neither field contains
response content, claim or source text, prompts, credentials, or model
reasoning, and neither is rendered to the user. These checks add no retry,
repair, fallback model, acquisition, or provider call.

When generic reasoning rejects a returned completion specifically because its
message content is unusable, the failure trace may also include
`completion_content_state`, `completion_finish_reason`, `completion_tokens`,
and `reasoning_tokens`. Content state and finish reason use closed local
taxonomies; unknown provider finish strings are reduced to `other`. Token
counts are retained only as validated bounded non-negative integers. Raw
response content, unknown provider strings, and usage objects are never
recorded. These diagnostics do not change provider acceptance, retries,
authority, or user-visible behavior.

When general evidence reasoning is enabled, its shadow trace also contains a
bounded `decision_comparison`. This compares the existing evidence next-step
disposition with Cognitive Runtime's validated generic claim-support
disposition for the same governed turn. It records only comparison status,
normalized dispositions, their structural relation, sorted category names, and
sorted reason codes. An unavailable generic result is recorded as unavailable;
no generic decision is inferred from provider prose or a failed call.

The bundled `evidence_interpreter`, `diagnostic_advisory`, and `evidence_reasoning`
logical routes all use `chat_voice_openai` with provider `cloud`. LiteLLM's alias
configuration owns the backend and model-specific options, including reasoning
effort. CO omits those options so proxy defaults apply. Prompts, strict schemas,
completion caps (512, 512, and 2048 tokens respectively), and existing timeouts
remain task-owned. Cloud eligibility, local-only and surface restrictions still
apply; a local answer override does not change helper routes. Generic reasoning
and its presentation remain separately controlled and default off.

For a model replacement, update the existing LiteLLM alias configuration once;
helper source code needs no model-name change. Coordinate rollout with
[home-config #19](https://github.com/danielnguyen/home-config/issues/19): first
deploy CO's removal of helper reasoning overrides, then have the owner sync and
activate the LiteLLM options and external CO helper registry. Verify both services
use the intended configuration before declaring rollout complete. Preserve normal
and code routing, the Qwen3.5 local alias, and existing feature flags. After release,
the owner runs a minimal compatibility smoke for each enabled helper: supported
request settings, parseable schema output, and preserved policy/failure behavior.
Deterministic fixtures do not establish live inference quality. Historical quality,
latency, accuracy, and cost parity are not acceptance gates for this migration.

When a proposed claim materially uses a requested deterministic derivation,
the provider places a structural derivation placeholder in the claim instead
of authoring the mechanical result. The orchestrator resolves each placeholder
only from the matching executed derivation record's `canonical_result`, then
sends the materialized claim to Cognitive Runtime. Claim-support persistence
and presentation use that same materialized claim. Every terminal derivation
must be bound exactly once; unknown, duplicate, missing, or unresolved bindings
fail closed without another provider call.

This binding proves only that the substituted text came from deterministic
execution. Evidence interpretation and the surrounding domain prose remain
probabilistic; deterministic execution does not become a semantic truth oracle.

Cognitive Runtime remains authoritative for whether a generic claim is allowed,
qualified, or withheld. After that decision, the existing presentation selector
continues to enforce privacy, consequence, action, validated-support, and response-
composition boundaries. Qualified results summarize material interpretation,
exclusion, counterevidence, incomplete-record, and source or freshness limits in
plain language without exposing source text or internal control-plane terms.

Exact deterministic results remain in the authoritative claim, execution record,
digest, and persisted support record. For display only, presentation may shorten an
excessively precise finite decimal substituted from a validated execution result.
It does not scan or rewrite other numbers in model-authored prose. If presentation
is ineligible or cannot safely reproduce the exact derivation binding, the existing
response path remains unchanged.

When readable display text differs from the exact authoritative claim, the
system-owned reasoning presentation trace retains only a SHA-256 digest of the
normalized visible first paragraph. Basic Memory Store independently normalizes
and hashes the persisted assistant response to validate that association. The
visible digest grants no claim authority: Cognitive Runtime disposition,
presentation eligibility, and the exact claim, execution, and support records
remain unchanged and auditable.

For structured field-value reasoning, each supplied value-array element is one
source observation. Provider reasoning preserves those observation boundaries:
lexical components within one value are not independent aggregate observations,
and each direct mean operand represents one complete interpreted quantity at
the level being averaged. An observation may first feed a bounded intermediate
derivation, whose result can then feed the terminal calculation. Interpretation
remains probabilistic, while deterministic execution and claim-result binding
remain authoritative for the mechanical result actually used.

The comparison is diagnostic only. It cannot change either authority decision,
the visible response, source scope, acquisition, retries, provider routing,
claim persistence, process-failure diagnosis, or tool and action execution.
`equivalent_decision` means only that both mechanisms reached the same terminal
authority level. `claim_support_more_useful` identifies a more permissive
generic result when an existing typed representation or operation boundary
blocked the old path and no system-owned hard authority constraint is present.
`claim_support_overpermissive` and
`existing_policy_correctly_more_conservative` expose a more permissive generic
result in the presence of a system-owned privacy, consequence, required-scope,
or absent-support constraint; they do not silently select or rewrite either
result. `existing_enumeration_blocked`, `interpretation_disagreement`, and
`provenance_support_disagreement` describe differences established from typed
aggregate, derivation-basis, and CR limitation metadata.

Classification uses only existing structural authority and process facts. It
does not judge semantic truth, inspect source meaning, or score support. The
comparison telemetry stores no claim text, source values or bodies, request
text, prompts, provider output, or model reasoning.

Generic evidence-reasoning presentation has a separate default-off switch,
`GENERAL_EVIDENCE_REASONING_PRESENTATION_ENABLED`. It may be enabled only while
general evidence reasoning, governed evidence acquisition, and claim-record
capture are enabled. Turning presentation off while leaving reasoning on keeps
the shadow evaluator, decision comparison, and unpresented v2 support record
active while restoring the legacy-visible answer.

Presentation is limited to a system-owned read-only risk class. The reasoning
proposal and Cognitive Runtime result must both validate; the CR disposition
must be `allowed` or coherently `qualified`; validated supporting evidence or an
executed derivation backed by authorized evidence must exist; privacy and
consequence policy must permit presentation; and no capability or action may be
requested, pending, confirmed, dispatched, or executed. The selector does not
use task shape, operation, source, field, domain, evidence representation, or
decision-comparison category. It does not rescore support or judge semantic
truth.

An allowed result is presented as the exact governed proposed claim. A qualified
result keeps that exact claim as its first paragraph and adds one deterministic
plain-language qualification derived from broad CR limitation families. Raw
limitation codes, exclusion prose, service names, schemas, prompts, and reasoning
are not exposed. Generic-presented answers return no public source list unless a
separately proven exact mapping exists. The trace records only bounded
presentation enablement, status, reason code, qualification application, the
normalized visible-first-paragraph digest for a presented answer, and the existing
`presented_to_user` truth. It does not retain the visible claim text.

When generic presentation wins, legacy v1 capture is skipped for that assistant
message and the existing bounded v2 support record is stored as presented. When
presentation does not win, legacy behavior and the unpresented v2 shadow record
remain unchanged. Presentation itself adds no provider, Cognitive Runtime, data
source, acquisition, retry, repair, fallback, or action call. A later v2 storage
failure leaves the already-presented trace truth intact and marks the response
degraded rather than rewriting history.

Cognitive Runtime owns deterministic evidence next-step selection. After each
governed sufficiency evaluation, Chat Orchestrator submits the exact current
premise reconstructed from the compiled plan: its question-anchor digest, task
shape, declared scope, normalized trusted source inventory, and selected
strategies. It does not derive the premise or the selected next step from
provider text, evidence text, budgets, request identifiers, or result counts.
The returned selection is strictly associated with the evaluation, plan,
manifest, task shape, sufficiency status, current premise, unresolved material
requirements, and any locally validated proposed premise. A missing, malformed,
or mismatched selection fails closed before any provider call.

One narrow changed-premise follow-up is supported for a targeted lookup. When
initial evidence is insufficient or unknown, no deterministic clarification is
indicated, and a validated targeted result identifies an available eligible
source with exact-fetch capability, Chat Orchestrator deterministically selects
one source/reference pair in source-ID and opaque-reference order. It preserves
every declared scope field and user selector, adds only that discovered exact
reference, and asks Cognitive Runtime to compile the proposed plan. The
proposal is submitted only if that plan is an existing executable `exact_fetch`
composition and its premise is built from the compiled result. It never broadens
source IDs or categories, changes the question anchor or trusted inventory,
invents another scope, or treats a budget, retry identifier, or result-count
change as a new premise.

Additional acquisition occurs only when Cognitive Runtime selects
`perform_additional_acquisition` with the `changed_premise_allowed` guard and
the returned proposed-premise digest matches the local compiled proposal. Chat
Orchestrator then performs exactly one existing raw-free exact fetch, rebuilds
the prompt from the original sanitized request inputs, reapplies prompt
budgeting and reference-retention checks, reevaluates sufficiency, and requests
one final next-step selection under the promoted premise. There is no loop,
retry, alternate reference, larger budget, or second additional acquisition.
An unchanged or previously attempted premise, a failed fetch, an invalid
authorization, or another acquisition request after the one allowed attempt
remains provider-free.

The final selection controls response enforcement. A bounded sufficient answer
and an existing sufficient-with-limitations answer retain their current
provider, limitation, and task-boundary behavior. For insufficient or unknown
evidence, a CR-permitted qualified partial result is rendered
deterministically from substantive satisfied or partial requirements and actual
unresolved gaps; unrestricted provider prose is not invoked and the requested
conclusion remains withheld. Narrow clarification renders exactly one
policy-owned question. Unexamined-scope disclosure and unsupported-conclusion
withholding use the existing privacy-safe material-gap renderer. Provider and
fallback calls remain zero for those deterministic responses. The one exception
is the exact low-risk targeted advisory combination described above: the
conclusion remains withheld while bounded provider guidance is allowed.

The final manifest remains bound to the final active plan, prompt-retained
evidence, assistant message, and complete response digest. It also retains at
most two bounded structural next-step selections and a bounded initial-attempt
summary showing the initial strategy, sufficiency, result and retention counts,
and whether a changed-premise exact fetch followed. Premise bodies, evidence
text, provider text, URLs, credentials, and unrestricted dependency errors are
not retained. Identifier suppression continues to remove source and reference
details where required. The final exact-fetch evidence alone determines claim
support; the initial targeted seed is not copied into a claim. Acquisition
history rendering is unchanged and no new-verification flow is added.

## Prompt assembly and routing

Prompt assembly is explicit and budgeted. Depending on configuration and request context, the assembled messages can include:

1. profile overlay;
2. style guidance;
3. response-shape guidance;
4. enabled Cognitive Runtime guidance;
5. retrieved memory and file snippets;
6. external source context;
7. recent conversation history; and
8. current request messages.

The prompt trace records which bounded layers were included or omitted, source counts and references, budget decisions, and truncation status. Persisted traces exclude full provider prompts and raw private dependency content.

Main-chat model selection comes from the existing file at `ROUTER_RULES_PATH`.
To switch an already registered and connected model, edit `then.selected_model`
in the applicable rules (normally `default` and `code-task`, plus `local-only`
when applicable) and their `fallbacks` in that file. Keep `provider` consistent
with the registry. The router reads the file on each request, so subsequent
requests use the new selection without rebuilding or restarting CO or changing
Node-RED, G2 or Lambda. Use a directory mount when replacing files atomically;
a single-file bind mount can retain the old file.

An allowed manual override takes precedence over the rule selection. Request
and profile local-only restrictions take precedence over both; cloud overrides
are rejected. A valid explicit selection survives default, low-cost and
fast-latency profile preferences. Those preferences only choose a local
substitute when a cloud selection cannot satisfy local-only policy. If no
compatible local model exists, the request fails before inference.

Provider failure uses the first configured fallback, or the first configured
local fallback under local-only restrictions. If no configured local fallback
exists, the existing local policy substitute remains available. The attempt
count stays bounded to one primary and one fallback; this is not a retry of
every listed model.

The model registry still owns provider identity, context limits and capability
declarations; LiteLLM still owns alias-to-backend connections. Neither is a
competing main-chat selector. Unknown aliases or missing context limits fail
prompt budgeting before inference instead of being silently replaced by a
profile-selected model. A matched rule missing `selected_model` fails the
request; the router's existing no-match compatibility default is unchanged.
Models without `tools: true` do not gain ordinary read tools, and governed
structured answers still require explicit `structured_output: json_schema`.
Unsupported structured output follows the existing provider-free degraded
response. Logical helper routes and embeddings are independent and unchanged.

Provider failure may produce a policy-compatible fallback or a degraded response. It must not cause a permissioned action to execute again.

## Claim-record capture

Durable claim-record capture is disabled by default through
`CLAIM_RECORD_CAPTURE_ENABLED=false`. When enabled, it uses the configured
Cognitive Runtime client for calibration and Basic Memory Store for immutable
association with the persisted assistant message and request trace.

The initial supported path is deliberately narrow: a normal response must contain
one bounded, explicitly file-source-attributed factual sentence and exactly one
retained, user-visible file-backed source. The source identity must be present in
the normal trace reference set. A source being present is not sufficient by
itself; subjective, creative, humorous, or otherwise unattributed sentences are
skipped conservatively. Multi-sentence or structured answers, multiple or missing
sources, briefs, action responses, memory callbacks, and privacy-suppressed answers
are also skipped rather than attributed by guesswork.

Capture does not add another provider call or expose calibration metadata in the
chat response. Calibration or storage failure leaves the completed answer intact,
records only a bounded structural outcome in the request trace, and never
fabricates a durable record.

The same flag also enables a bounded follow-up explanation path. The generic
messages `How are you sure?`, `What supports that?`, `What supported that?`,
`What evidence supports that?`, and `What was that based on?` still target only
the immediately preceding bounded assistant answer. Chat Orchestrator loads only
the newest conversation-scoped claim-record group, requires exactly one claim in
that group, and requires its normalized anchor to equal that preceding answer.

An older retained claim can be targeted with one of these exact forms:

```text
What supports the statement "<exact retained claim anchor>"?
What supported the statement "<exact retained claim anchor>"?
How are you sure about the statement "<exact retained claim anchor>"?
```

The framing is case-insensitive and tolerates whitespace variation and one terminal
question mark or period. The quoted anchor uses straight double quotes and is
matched in full after whitespace normalization; its case and punctuation must
match. One lookup considers at most 20 scoped claim records. No fuzzy matching,
pagination, repeated lookup, or provider interpretation occurs, and duplicate
exact anchors are treated as ambiguous.

A supported record is rendered without retrieval or a model call, using only its
source type, claim class, confidence, evidence strength, freshness, and material
limitations. Opaque record and source identifiers, target text, and private record
content are not copied into traces or explanations. Malformed targets and missing,
ambiguous, incomplete, unsupported, or unavailable records produce an honest
deterministic fallback. A support explanation performs no fresh verification.

Acquisition-history explanations use a separate response-and-trace-first path and
do not require a claim record. The exact immediate-prior forms are `What did you
check?`, `What did you examine?`, `Did you look at everything relevant?`, `What
might you have missed?`, and `What did you not check?`. Immediate resolution sends
the complete immediately preceding assistant response digest and its normalized
first paragraph to Basic Memory Store; neither service scans backward on a
mismatch. The quoted variants use the exact straight-double-quoted first paragraph
and let Basic Memory Store perform one bounded exact lookup. Multiple exact matches
are ambiguous rather than silently resolved to the newest response.

Chat Orchestrator validates the resolver scope and its bounded manifest-only
projection. It does not list claims or fetch a request trace for acquisition
history. Support explanations such as `How are you sure?` remain claim-record
based and never call the acquisition-history resolver merely because a claim has
a manifest link. Acquisition history remains available when governed evidence is
enabled even if claim capture was disabled for the original answer.

Successful history explanations describe only retained aggregate structure.
Targeted retrieval reports considered and selected source counts plus returned and
reasoning-delivered item counts. Exact fetch reports specified-reference attempts
and material outcomes. Hybrid comparison reports selected configured sources,
bounded context-expansion outcomes, and returned and retained references without
claiming every possible source was compared. Bounded exhaustive history describes
completeness only within the declared configured scope; a sufficient coverage
answer explicitly says that it does not establish universal coverage beyond that
scope. Limited, insufficient, and unknown histories preserve their recorded
qualification or withholding status. Privacy-suppressed manifests use retained
aggregate counts without reconstructing identifiers. A targeted attempt followed
by one authorized changed-premise exact fetch is described as those two bounded
steps, not as an unbounded retry. Older manifests without next-step history remain
compatible.

A pure historical explanation is provider-free and ends by stating that it did
not perform a new verification. It performs no memory retrieval, source
acquisition, runtime evidence planning, provider call, fallback call, or claim
capture. Missing, ambiguous, invalid, malformed, or unavailable resolver outcomes
produce deterministic bounded wording without exposing storage reason codes,
identifiers, digests, target text, source details, prompts, credentials, provider
text, exceptions, or hidden reasoning.

The bounded history questions may be followed by exactly `Check again.` or
`Verify again.`, including their exact quoted-target forms. In that compound mode,
the historical lookup and the new check remain separate. Evidence planning receives
the deterministic task `Verify this prior statement with a new evidence check:
"<normalized first paragraph>"`, while the stored user message remains unchanged.
The ordinary governed acquisition, prompt-budget, sufficiency, next-step, privacy,
and answer-boundary controls then apply to the new check. Historical evidence is
not reused as fresh evidence. A successful or limited result is labelled `Original
acquisition:` and `New verification:`; an insufficient or unknown result uses `New
verification attempt:` when Cognitive Runtime grants advisory guidance, retaining
the fixed unverified wrapper; a check that cannot establish a
governed acquisition result uses `New verification unavailable:`. Compound labels
are policy-owned, the combined response is claim-capture-ineligible, and the
existing one-additional-acquisition maximum is unchanged. Provider candidate
JSON is neither reconstructed nor retained by history or compound rendering.

## Server-owned immediate-history follow-ups

`HISTORY_FOLLOWUP_ENABLED=false` keeps the established quoted and request-supplied
history behavior above unchanged. When enabled, the current user turn may enter a
server-owned immediate-history path without the client resending the previous
assistant response. Exact quoted targets are parsed first and remain on the
separately bounded exact-reference path. Recognized support, acquisition-checked,
coverage, gaps, and re-verification forms use deterministic intent detection with
no classifier or model call. Other wording follows ordinary conversation using
authorized context and the answer model; it does not trigger a classifier or a
classifier-failure clarification. The retired classifier route and timeout
setting are removed.

Every valid deterministic candidate receives one additional interaction-governance
evaluation from Cognitive Runtime. Chat Orchestrator validates the response scope
and complete closed history policy. Cognitive Runtime owns target-mode disposition
and permission to attempt immediate history. Rejected and not-applicable results
preserve ordinary handling. Clarification is provider-free.

Only an accepted immediate-previous policy with history lookup allowed makes one
`POST /v1/internal/immediate-history/resolve` call. The request contains only the
v2 schema version, current request, owner, conversation, surface, and explanation
kind. There is no automatic v1 fallback. Basic Memory Store owns selection of the
single newest durable assistant response and its exactly associated support or
acquisition record. Chat Orchestrator does not send prior response bytes or record identifiers, call the
legacy acquisition resolver for this path, list claim records, fetch traces,
search semantically, scan backward after a missing or invalid newest record, or
retry with another explanation kind.

The strict v2 response identifies whether the record was resolved directly or
through one BMS-owned root-lineage dereference. Successful responses include only
the minimal `history-root-lineage.v1` object: schema version, root assistant
message UUID, and support or acquisition kind. Chat Orchestrator validates this
envelope and its complete response invariants, but does not choose, construct,
modify, or dereference a root. The explanation kind supplied by Cognitive Runtime
remains authoritative.

Resolved support records and acquisition manifests use the existing deterministic
renderers. Support rendering accepts approved retained file, governed
external-source, tool-output, and integration-event reference shapes, but exposes
only closed structural facts such as evidence category, claim class, confidence,
strength, freshness, and bounded limitations. Acquisition rendering continues to
use the strict manifest projection for checked, coverage, and gaps questions.
Neither renderer exposes identifiers, URLs, excerpts, source names, raw summaries,
provider prose, or hidden reasoning. Pure historical output is persisted exactly
as returned with `selected_model = "not_called"`, current request identity, and
`response_kind = "claim_explanation"`. Only a successful pure history response
passes the unchanged BMS lineage through the dedicated assistant-message append
field. It is never placed in ordinary metadata or returned publicly. BMS stores
and validates it privately. A rejected lineaged append is not retried without
lineage and produces a bounded non-durable dependency response rather than a
false persistence success.

Immediate-history support responses may contain either the existing bounded
`claim-record.v1` record or the current bounded `claim-record.v2` support record.
Chat Orchestrator validates the declared version and its complete strict shape
before using the same deterministic support renderer. A presented v2 explanation
remains backed by the record Basic Memory Store already associated with the
immediately preceding answer; parsing it does not reconstruct support with a
provider or perform new evidence verification. Malformed records and unsupported
schema versions fail closed. Cognitive Runtime and Basic Memory Store retain
their existing authority over history policy and record association.

Fresh verification begins only when Cognitive Runtime explicitly permits it after
one valid immediate record resolves and that record supplies an exact bounded
target paragraph. Entry does not require client external-context opt-in. The
existing governed evidence path then runs once; historical
evidence is not reused as fresh evidence. Support-backed compounds use
`Original support:`. Acquisition-backed compounds retain `Original acquisition:`,
and the existing `New verification:`, `New verification attempt:`, and `New
verification unavailable:` labels remain policy-owned. If the governed path is
unavailable, the combined provider-free response says so rather than silently
returning only history or pretending a new check occurred.
Compound verification answers and ordinary answers never inherit an older root
lineage. A later history request therefore addresses the compound or ordinary
newest assistant response under BMS's direct-first, no-record-only rule. A bare
fresh-verification request after an acquisition-history explanation remains out
of scope because Cognitive Runtime classifies that wording as support; CO does
not infer acquisition from stored lineage.

When enabled, the request trace adds one bounded `history_followup` summary with
feature, deterministic match, eligibility, logical route, classifier status and
call count, closed candidate projection, confidence band, Cognitive Runtime
policy status and call count, lookup and clarification permissions, explicit
verification flags, Basic Memory Store status and call count, resolved record
kind, closed resolution source, zero-or-one lineage dereference count, bounded
lineage result, render status, fresh-verification entry status, and
historical-rendering answer-provider call count. It contains no turn text, prompts, raw classifier
output, lineage object, root assistant message ID, exact confidence reasoning,
record or source identifiers, provider
responses, or unrestricted exceptions. Retained classifier trace fields are inert
(zero calls); accounting is separate from answer-provider `model_calls`.

This path does not implement vague arbitrary-history search, backward scanning,
provider reconstruction of history, classifier-selected records, automatic
verification, client-cache authority, or cross-device active-thread handoff.
Production deployment and deployed-client proof remain separate validation work.

## Integration boundaries

## Situated presence during response assembly

When Cognitive Runtime, interaction governance, and restraint are all enabled,
Chat Orchestrator evaluates situated presence once for the admitted current turn.
It derives visibility and constraint only from the request's typed surface context,
sends compact governance and restraint projections without message text, and
strictly validates the complete deterministic `situated-presence.v1` result against
the request projections, including branch gates, posture, confidence, and ordered
reasons. Private desktop, mobile, Telegram, and voice categories may be normal.
Shared, public, preview, active-task, no-expansion, missing, malformed, and unknown
context is treated conservatively. Spoken output alone is not a constraint.

The result is applied after profile and request style resolution. It monotonically
caps playfulness and challenge without raising either value, and preserves resolved
directness, warmth, and technical density. Tactical, brief, and minimal postures may
shorten sentences or remove analogies as suppression-oriented constraints. A
mandatory `Situated presence guidance:` prompt layer follows restraint and precedes
privacy guidance. That layer survives optional prompt-budget reductions and evidence
prompt rebuilds. If mandatory prompt content cannot fit, the existing bounded
prompt-budget failure is used instead of dropping the policy.

The provider remains responsible for natural wording. Allowed playfulness is
optional and current-turn-grounded, and brief attunement permits only a generic
steadying acknowledgment. Tactical, humorless, minimal, and silence-preferred
results remain response-shaping constraints rather than canned responses. No
final-answer classifier, deterministic rewrite, joke, sympathy phrase, or second
provider call is added. Provider fallback reuses the identical assembled messages
and does not reevaluate situated presence.

If the mandatory situated-presence inputs or runtime response are unavailable or
malformed, CO uses a local suppression-only envelope: no commentary, humor,
attunement, or optional challenge, with a minimal posture. This fallback cannot
grant a positive permission. Runtime-disabled requests, or requests without both
upstream policies enabled, retain existing behavior and make no situated-presence
call. Existing evidence, privacy, capability, confirmation, action, claim, and
dependency-owned forced response content remains authoritative.

Trace evidence records activation, conservative surface classification, bounded
gates and posture, policy versions, fallback status, and pre/post style clamp
fields. It contains no user text or provider response. Transport reuse does not by
itself prove semantic compliance for arbitrary provider prose, and this slice does
not add persistent presence state, a complete timing policy, tuning, watches, or
anti-annoyance scheduling.

### Basic Memory Store

Basic Memory Store owns:

- conversation resolution and message persistence;
- profile resolution;
- recent, semantic, episodic, and file-backed retrieval;
- artifact ingestion and derivation; and
- request trace persistence and lookup.

Chat Orchestrator consumes these interfaces, assembles bounded context, and persists the final response and trace. It does not take ownership of memory or artifact storage.

### Cognitive Runtime

Cognitive Runtime owns:

- runtime identity, session, turn, and overlay contracts;
- interaction governance, persona containment, restraint, memory hygiene, and privacy decisions;
- world-state and relationship authority;
- canonical capability metadata, matching, action authority, confirmation, dispatch, verification policy, and action summaries; and
- companion-policy contracts and diagnostics.

Chat Orchestrator consumes enabled Cognitive Runtime results, validates them against bounded local registrations, and applies them through the shared lifecycle. Optional context and guidance integrations are disabled by default and degrade without exposing raw responses. Connector registration cannot override Cognitive Runtime policy.

Compiled companion policy is consumed as an overlay rather than redefined locally. Deterministic response review remains traceable, while response-action behavior defaults to `shadow`; `template_fallback` is an explicit opt-in mode.

### Data Source Aggregator and model providers

Data Source Aggregator owns source selection, retrieval, and its source diagnostics. Chat Orchestrator sends a bounded context-pack request and sanitizes the result before prompt assembly.

Model providers receive only the final assembled messages. Chat Orchestrator owns routing, fallback constraints, bounded provider diagnostics, response persistence, and the public API response.

## Recognized surfaces and privacy suppression

With privacy enabled, CO applies optional context suppression, privacy prompting,
and answer replacement only when `resolve_privacy_surface` resolves
`unknown_surface`. All seven existing recognized categories retain otherwise
authorized context and the actual answer, regardless of sensitivity or privacy
runtime availability. Processing cues also bypass only their privacy prerequisite;
all other feedback eligibility checks still apply. Disabling privacy retains the
existing configuration semantics.

The resolver in `api/services/privacy_context.py` is shared by request admission
and privacy metadata derivation. Existing recognized `surface_category` takes
precedence, followed by recognized `surface_type`, then the top-level category.
An explicit `unknown_surface` at those positions cannot be overridden by raw aliases.
An established category can still accompany an adapter-specific raw surface, as
with Node-RED's private Telegram requests. Missing, malformed, and unsupported
identifiers without a recognized category or alias remain unknown.

| Raw identity / alias | Category | Existing source contract |
| --- | --- | --- |
| `desktop`, `dev`, `vscode`, `web`, `chat` | `desktop_private` | `capabilities.py`, `briefing.py`, HTTP/runtime tests and replay payloads |
| `mobile` | `mobile_private` | `briefing.py` |
| `telegram`, `compact` | `telegram_private` | `style_policy.py`, `briefing.py` |
| `voice`, `alexa`, `spoken` | `voice_private` | `style_policy.py`, `response_shape.py`, `briefing.py`; voice adapter contract in #261 |
| `car` | `car_voice_possible_passenger` | Existing privacy resolver and voice formatting |
| `notification` | `notification_preview` | Existing privacy resolver and briefing formatting |
| `glasses` | `glasses_public_or_semi_public` | Existing privacy resolver |
| `g2`, `wearable_hud` | `glasses_public_or_semi_public` | G2 Gateway `src/routes/turn.ts`, referenced by #263; existing G2 composed smoke |

G2's `input_mode=voice_transcribed` maps to CO `interaction_mode=voice_mediated`,
with `surface=g2`, `surface_type=wearable_hud`, `sensitivity=private`, and
`spoken_output=false`. Unmute's existing `surface=voice` needs no category override.
No arbitrary prefix or wildcard is recognized. Recognition grants no memory,
profile, owner/conversation, provider-routing, or action permission.

The artifact composed smoke checks both unknown-surface suppression and authorized
notification context using the same private artifact. The existing nonblocking
composed p95 latency failure is separate from this presentation policy change;
functional success does not establish performance or live device acceptance.

## Conversational MCP proposals

Deferred discovery now distinguishes reads, writes and unknown effects using the
configured gateway's catalog annotations. Reads retain their existing executor.
Writes enter CR's durable proposal lifecycle and unknown effects are withheld.
No per-service source registration or new endpoint configuration is required.
The current runtime owner, conversation, session, turn, surface and persona bind
every proposal operation. Non-executing conversations, strict information-only
paths, containment, privacy suppression and local-only restrictions still deny
writes. CR applies its own action policy on every operation.

Each eligible ordinary turn can recover one pending proposal through scoped
ID-free lookup. Zero matches grant no action and do not establish that an earlier
effect never happened. Multiple matches are not guessed. A recovered accepted
proposal still needs a fresh explicit confirmation in the current turn.

Telegram text and voice-private transcriptions use the same ordinary chat path.
The deterministic preview names the tool and all argument values, with a proposal
reference and revision. It asks for missing fields, corrections, cancellation or
confirmation. “Yes, but change…” is a correction, never approval. The provider can
propose replacement arguments but cannot confirm them. Only server-retrieved
canonical history binds a plain affirmative reply to the displayed revision.
A canonical message without a promoted-memory record remains eligible with BMS
`unknown_freshness`/null lifecycle metadata, including hygiene’s non-current
framing. This binds exact saved text; it does not promote it to current memory
evidence. Scope, source identity, omission and exact-revision checks still apply.
If history or output shaping prevents that binding, CO shows the preview again
and does not execute. Existing privacy and output restrictions remain in force.

Previews and exact arguments are separate: argument restoration never parses a
preview. CR stores the private payload with its existing five-minute expiry and
bounded retention. The model receives full pending arguments only as untrusted
private context when preparing a correction. Descriptors are not copied into
traces. The `mcp_write` trace contains only bounded lifecycle status, external call
count, unsupported verification status and an available bounded failure reason.

A valid non-error write reply records `completed` with verification `unsupported`:
the invocation returned, but its external effect is not established. CO replies
“The tool responded, but I couldn't confirm the change.” and, when available,
one safe direct result URL on the next line. The shared MCP projection selects
an explicit destination field (`html_url`, `web_url`, `result_url`,
`destination_url`, `permalink`, or `url`) from a bounded JSON result, its
`result`/`data` envelope, or a standalone URL. It does not promote links from
body prose, author metadata or instructions. URLs are never fetched, invented,
or rendered under a tool-supplied label; credential-bearing URLs are omitted.
No URL means just the neutral sentence. A URL, preview, queued acknowledgement
or arbitrary result text never establishes the effect. Verification metadata stays
internal. Both historical completion sentences, historical linked replies and new
linked or unlinked replies remain recognizable in canonical history. Recovery from
a lost reply uses the same neutral sentence without a link because CR does not
retain the tool result. Authoritative CR `partial` and `failed` outcomes receive
distinct reports without claiming verification or absence of side effects; CO
does not infer those states from MCP errors or result text.

Discovery requires a turn-fixed `purpose`: `read` or `prepare_change`, declared
before catalog results. It records intent only; it grants no permission. Missing,
invalid or conflicting purposes stop discovery. Read intent cannot load write
schemas or prepare a change, including a local save. Server-loaded pending
revisions and standalone local saves retain their separate flows.

Query discovery loads up to five matching schemas together. For `prepare_change`,
it reserves one slot for a relevant annotated write. Common operation words
(such as add, request and update) still contribute to the full query score, but
cannot qualify a write on their own when the query contains other terms.
Subject matches require whole words in the tool name or description; an article
cannot match inside an unrelated word. Operation-only queries retain their full
matching behavior. A qualifying write must have the top query score or share a
described input field, including nested
fields, with a strongest matching read. Shared input-field counts break ties
between equally relevant writes and between equally relevant reads, so a write
can retain a lower-scoring prerequisite. Description length, filler words and
word order do not affect that field comparison. This is a discovery hint, not a
verified dependency or a guarantee of model choice.
Unmatched writes are excluded. Read-purpose ranking, explicit list/load and paging remain
available. Guidance favors finding a change and its needed lookup in one discovery.

Discovery and preparation retain three ordinary rounds, five calls and four
inferences. The sole round exception allows the fourth inference, after all
three ordinary rounds, to prepare one preview with a previously loaded MCP write
schema. It validates the whole call before acting and admits no batch, discovery,
read, local save, retry or dispatch. Stricter configured limits, fallback accounting
and context budgets still apply. A prepared preview ends generation after valid
same-batch work finishes; CO returns the authoritative server preview.
Every inference, including correction and fallback,
retains full provider-payload budgeting. Confirmation needs no inference and makes
at most one external MCP call. Runtime state operations are bounded separately:
one lookup (plus one read by retained ID when lookup has no eligible proposal),
one preparation/revision, or confirmation/reservation/outcome calls.
No new service, database, credential or transport confirmation widget is added.

The canonical preview retains CR's opaque proposal ID before confirmation can
permit dispatch. If ID-free recovery finds no eligible proposal but history
contains an unresolved preview, CO reads that ID within the current authorized
scope. Consumed, unknown, missing or inaccessible state blocks a
replacement; a recorded completion is reported neutrally without another
invocation. This also covers process loss before the final assistant response
was persisted.
Once a terminal report matching CR's authoritative state follows that proposal's
preview in canonical history, intervening conversation replies do not cause it
to be repeated. CR must still confirm the terminal state; an older proposal's
report cannot acknowledge a newer proposal or clear an uncertain outcome.
Arguments are always read from CR, never reconstructed from the preview. An
older preview containing only a hashed reference fails closed if it cannot be
resolved. Unknown outcomes still require checking the destination.

A retained-ID response of `expired` confirms that the old proposal was never
consumed. CO allows ordinary conversation to continue and reports expiry on
confirmation or cancellation replies. A later write needs a new preview and
confirmation. Local elapsed time, an absent proposal, and model claims of expiry
cannot clear an unknown outcome.

A failed proposal read or confirmation blocks writes for that turn without
recording an uncertain external effect. The retained preview remains recoverable:
a later turn can read CR again, establish expiry or cancellation, or re-preview
an issued/accepted proposal before fresh confirmation. A generic failure never
establishes that the old proposal expired. Reservation and external-effect
failures remain unknown and are not retried.

MCP read failures retain locally validated categories through the ordinary loop:
tool error, timeout, invalid response, transport failure, authorization rejection,
or unavailable with unknown cause. Only HTTP 401/403 establishes gateway
authorization rejection for that call; it does not establish repository-wide
access. Upstream error text and structured error bodies are withheld because
they have no trustworthy general error contract and can contain secrets or
instructions. Error results never count as successful schema-validated output.

Discovery and follow-up guidance asks for a preview directly when essential
arguments are known. Missing values can come from relevant identity/context or
a focused clarification; they are never fabricated. A distinct relevant read
can recover a prerequisite within the existing budget. Unrelated personal or
public sources are not prescribed as a repair for a connected-service failure.
Preparation receipts distinguish issued and clarification-required proposals
from dispatch, which still requires explicit latest-revision confirmation.

For a declared change without a prepared proposal, a bounded local limitation
replaces provider prose even after successful reads or early completion. Ordinary
failed reads without usable source evidence retain their local failure response.
A bounded provider response can nominate one required field from a loaded write
schema. CO renders a neutral question for that field alongside the failure
category, discarding surrounding prose and proposed values. When a declared change
has a loaded write but no usable field clarification, CO asks for the exact item
name and identifying detail. An internal selection is never offered as the detail
to supply. This also covers early prose and budget exhaustion without echoing a
near-match, claiming a match, or inviting confirmation. Safety comes from local
wording, regardless of provider punctuation. A question grants no write authority.
This prevents a generic failure from becoming a claimed access denial or
completed write. Ordinary reads retain normal model synthesis and source
references. Canonical previews and uncertain-effect responses remain authoritative. No classifier,
extra inference, retry, or increased context budget is introduced.

## Tool evidence on conversation follow-ups

Ordinary tool reads retain their projected results separately from the visible
answer in canonical assistant-message metadata (`tool_evidence`). This applies
to fixed personal-source, worksheet, notification and web reads and dynamically
loaded MCP read tools. Discovery catalogs and write proposals are excluded;
action confirmation and execution remain on their existing authority path.
There is no additional inference or backend read. Each turn retains at most five
results in 12,000 serialized characters, including explicit failures. Oversized
results become marked excerpts with bounded source references.

BMS returns this optional field only on recent canonical assistant messages.
CO accepts it only for the exact request, owner and conversation, then applies
existing containment, memory hygiene and prompt budgets. At most 12,000 evidence
characters enter recent history, preferring newer records. Source data stays in
assistant-history content with separate static guidance identifying it as
historical, untrusted and potentially partial. It never grants action authority.
Evidence travels with its message and is omitted if that message is filtered or
removed for budget; source bodies are not added to diagnostic traces.

The optional BMS projection is a rollout prerequisite. Old messages and older BMS
versions remain readable without evidence; missing evidence does not establish
that a tool was never called. Previously discarded results cannot be recovered
by this change. Live follow-up answer quality still requires owner acceptance.
