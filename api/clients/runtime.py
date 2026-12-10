from __future__ import annotations

import asyncio
import json
import logging
import math
import re
from collections.abc import Callable
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime
from functools import wraps
from hashlib import sha256
from time import perf_counter_ns
from typing import Annotated, Any, Literal
from uuid import UUID

import httpx
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from services.privacy_context import validate_privacy_policy_result

# Opt-in request-local diagnostics; never retain policy inputs or HTTP payloads.
_TIMING_LIMIT = 128
_TIMING_LOG_LIMIT = 65536
_TIMING_PATHS = {
    "runtime": frozenset({
        "/v1/runtime/evidence-shapes/derive",
        "/v1/runtime/evidence-sufficiency/evaluate",
        "/v1/runtime/evidence-next-steps/select",
        "/v1/runtime/evidence-terminal/evaluate",
        "/v2/runtime/evidence-terminal/evaluate",
    }),
    "dsa": frozenset({
        "/v1/sources", "/v1/context-pack", "/v1/sources/context", "/v1/sources/fetch",
    }),
}
_timing_logger = logging.getLogger("uvicorn.error.chat_orchestrator.latency")
_request_timings: ContextVar[_RequestTimings | None] = ContextVar("request_timings", default=None)


def _timing_outcome(error):
    if error is None:
        return "success"
    if isinstance(error, asyncio.CancelledError):
        return "cancelled"
    if isinstance(error, httpx.TimeoutException):
        return "timeout"
    try:
        service_status = getattr(error, "service_status_code", None)
    except Exception:
        service_status = None
    if isinstance(error, httpx.HTTPStatusError) or type(service_status) is int:
        return "http_error"
    if isinstance(error, httpx.TransportError):
        return "transport_error"
    if isinstance(error, ValueError):
        return "decode_error"
    return "other_error"


class _RequestTimings:
    def __init__(self, request_id):
        self.request_id = request_id
        self.started = perf_counter_ns()
        self.spans = []
        self.dropped = 0
        self.invalid_clock = False
        self.invalid_association = False
        self.diagnostic_error = False
        self.closed = False
        self.in_flight = 0

    @contextmanager
    def measure(self, dependency, operation, *, source_aware=None):
        span = None
        try:
            if not self.closed:
                start = perf_counter_ns() - self.started
                self.in_flight += 1
                if type(start) is not int or start < 0:
                    self.invalid_clock = True
                elif len(self.spans) < _TIMING_LIMIT:
                    span = {"dependency": dependency, "operation": operation,
                            "start_ns": start, "end_ns": None, "outcome": "incomplete"}
                    if source_aware is not None:
                        span["source_aware"] = source_aware
                    self.spans.append(span)
                else:
                    self.dropped = min(self.dropped + 1, 2**31 - 1)
        except Exception:
            self.diagnostic_error = True
        error = None
        try:
            yield
        except BaseException as caught:
            error = caught
            raise
        finally:
            try:
                if not self.closed:
                    self.in_flight = max(0, self.in_flight - 1)
                    end = perf_counter_ns() - self.started
                    if span is not None:
                        if type(end) is not int or end < span["start_ns"]:
                            self.invalid_clock = True
                        else:
                            span.update(end_ns=end, outcome=_timing_outcome(error))
            except Exception:
                self.diagnostic_error = True

    def snapshot(self, outcome):
        end = perf_counter_ns() - self.started
        if type(end) is not int or end < 0 or any(
            s["end_ns"] is not None and s["end_ns"] > end for s in self.spans
        ):
            self.invalid_clock = True
        return {
            "schema_version": 1, "request_id": self.request_id,
            "clock": "perf_counter_ns", "boundary": "request_finished",
            "client_boundary": "acquisition_http_status_decode_cleanup",
            "request_outcome": outcome, "elapsed_ns": max(0, end),
            "truncated": self.dropped > 0, "dropped_spans": self.dropped,
            "invalid_clock": self.invalid_clock,
            "invalid_association": self.invalid_association,
            "diagnostic_error": self.diagnostic_error, "in_flight": self.in_flight,
            "spans": [dict(s) for s in self.spans],
        }


def observe_request_timings(function):
    @wraps(function)
    async def observed(*args, **kwargs):
        current = None
        try:
            request_id = kwargs.get("request_id")
            if (kwargs.get("detailed_dependency_timing_enabled") is True
                    and type(request_id) is str
                    and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,119}", request_id)):
                current = _RequestTimings(request_id)
        except Exception:
            pass  # Diagnostic allocation must not replace the request's outcome.
        token = _request_timings.set(current)
        outcome = "returned"
        try:
            return await function(*args, **kwargs)
        except BaseException as error:
            if current is not None:
                # An orchestration ValueError is not proof of HTTP decoding.
                outcome = "other_error" if isinstance(error, ValueError) else _timing_outcome(error)
            raise
        finally:
            try:
                if current is not None:
                    current.closed = True
                    record = current.snapshot(outcome)
                    encoded = json.dumps(record, separators=(",", ":"))
                    if len(encoded) > _TIMING_LOG_LIMIT:
                        dropped = min(record["dropped_spans"] + len(record["spans"]), 2**31 - 1)
                        record.update(spans=[], truncated=True, dropped_spans=dropped,
                                      diagnostic_error=True)
                        encoded = json.dumps(record, separators=(",", ":"))
                    _timing_logger.info("dependency_timings %s", encoded)
            except Exception:
                pass  # Logging and clock failures cannot replace application outcomes.
            finally:
                _request_timings.reset(token)
    return observed


def observe_dependency(dependency, *, method):
    def decorate(function):
        @wraps(function)
        async def observed(self, path, **kwargs):
            current = _request_timings.get()
            if current is None or current.closed:
                return await function(self, path, **kwargs)
            # Only these fixed evidence endpoints are measured; never log a dynamic path.
            if type(path) is not str or path not in _TIMING_PATHS[dependency]:
                return await function(self, path, **kwargs)
            body = kwargs.get("json", {}) if dependency == "runtime" else kwargs
            if not isinstance(body, dict) or body.get("request_id") != current.request_id:
                current.invalid_association = True
                return await function(self, path, **kwargs)
            source_aware = None
            if dependency == "runtime" and path == "/v1/runtime/evidence-shapes/derive":
                context = body.get("task_context")
                source_aware = (isinstance(context, dict)
                                and isinstance(context.get("source_discovery"), dict))
            with current.measure(dependency, method + " " + path, source_aware=source_aware):
                return await function(self, path, **kwargs)
        return observed
    return decorate


_PREFERRED_COMPANION_COMPILE_PATH = "/v1/companion/profile/compile"
_COMPAT_COMPANION_COMPILE_PATH = "/v1/companion/policy/compile"
_COMPANION_ENDPOINT_KEY = "_cognitive_runtime_compile_endpoint"


_INTERRUPT_TRIGGERS = {
    "repetitive_branching", "speculative_simulation_with_weak_evidence",
    "avoidance_disguised_as_analysis", "complexity_expansion_beyond_task_value",
    "rising_agitation_with_shrinking_informational_gain",
    "mismatch_between_context_and_answer_depth", "known_recurring_trap_pattern",
}
_INTERRUPT_STYLES = {
    "soft_redirect", "crisp_callout", "constraint_reset", "next_step_forcing",
    "evidence_anchor", "scene_aware_simplification",
}
_INTERRUPT_DEFER_REASONS = {
    "explicit_exploration_request", "casual_or_low_stakes_context",
    "confidence_below_interrupt_threshold", "insufficient_context", "no_contract_permitted_style",
}


def validate_interrupt_lifecycle(value: Any) -> dict[str, Any]:
    """Validate the producer projection, without deriving a lifecycle decision."""
    fields = {"state", "prior_executed_request_id", "prior_trigger", "repeated_trigger_count",
              "candidate_suppressed", "reason_code"}
    reasons = {
        "none": "not_executed", "awaiting_feedback": "execution_recorded",
        "accepted": "trigger_not_recurred", "overridden": "trigger_recurred",
        "repeat_suppressed": "repeat_trigger_suppressed", "recovered": "pattern_broken",
        "history_unavailable": "lifecycle_history_invalid",
    }
    if not isinstance(value, dict) or set(value) != fields:
        raise RuntimeError("interrupt_lifecycle_invalid")
    state = value["state"]
    if not isinstance(state, str) or state not in reasons:
        raise RuntimeError("interrupt_lifecycle_invalid")
    referenced = state not in {"none", "history_unavailable"}
    suppressed = state in {"overridden", "repeat_suppressed", "history_unavailable"}
    request, trigger, count = (value["prior_executed_request_id"], value["prior_trigger"],
                               value["repeated_trigger_count"])
    valid_reference = (isinstance(request, str) and bool(request.strip()) and len(request) <= 120
                       and isinstance(trigger, str) and trigger in _INTERRUPT_TRIGGERS)
    if (value["reason_code"] != reasons[state]
            or type(value["candidate_suppressed"]) is not bool
            or value["candidate_suppressed"] != suppressed
            or (referenced and not valid_reference)
            or (not referenced and (request is not None or trigger is not None))
            or type(count) is not int or not 0 <= count <= 2147483647
            or (state in {"none", "awaiting_feedback", "accepted", "history_unavailable"}
                and count != 0)
            or (state in {"overridden", "repeat_suppressed", "recovered"} and count < 1)):
        raise RuntimeError("interrupt_lifecycle_invalid")
    return dict(value)


def validate_interrupt_execution_response(
    response: Any, *, request_id: str, owner_id: str, conversation_id: str,
    surface: str, trigger_class: str,
) -> dict[str, Any]:
    scope = {"request_id": request_id, "owner_id": owner_id,
             "conversation_id": conversation_id, "surface": surface}
    fields = {*scope, "execution_recorded", "idempotent_replay", "lifecycle"}
    if not isinstance(response, dict) or set(response) != fields:
        raise RuntimeError("interrupt_execution_response_invalid")
    if any(response[key] != value for key, value in scope.items()):
        raise RuntimeError("interrupt_execution_context_mismatch")
    if (response["execution_recorded"] is not True
            or type(response["idempotent_replay"]) is not bool):
        raise RuntimeError("interrupt_execution_response_invalid")
    lifecycle = validate_interrupt_lifecycle(response["lifecycle"])
    states = {"awaiting_feedback", "accepted", "overridden", "repeat_suppressed", "recovered"}
    if (lifecycle["state"] not in states
            or (not response["idempotent_replay"] and lifecycle["state"] != "awaiting_feedback")
            or lifecycle["prior_executed_request_id"] != request_id
            or lifecycle["prior_trigger"] != trigger_class):
        raise RuntimeError("interrupt_execution_response_invalid")
    return {**response, "lifecycle": lifecycle}


def validate_interrupt_response(
    response: Any, *, request_id: str, owner_id: str, conversation_id: str,
    surface: str, requested_scene: str | None = None,
) -> dict[str, Any]:
    """Check the bounded producer contract; never derive an interrupt decision here."""
    def invalid() -> None:
        raise RuntimeError("interrupt_response_invalid")

    def labels(value: Any, limit: int) -> bool:
        return isinstance(value, list) and len(value) <= limit and all(
            isinstance(item, str) and 0 < len(item) <= 64 and item.strip() for item in value
        )

    if not isinstance(response, dict):
        invalid()
    scope = {"request_id": request_id, "owner_id": owner_id,
             "conversation_id": conversation_id, "surface": surface}
    if any(response.get(key) != value for key, value in scope.items()) or (
        response.get("requested_scene") != requested_scene
    ):
        raise RuntimeError("interrupt_response_context_mismatch")
    lifecycle = validate_interrupt_lifecycle(response.get("lifecycle"))
    confidence = response.get("confidence")
    interrupt, defer = response.get("should_interrupt"), response.get("should_defer")
    trigger, style = response.get("trigger_class"), response.get("style_selected")
    text = response.get("intervention_text")
    if (type(confidence) not in {int, float} or not 0 <= confidence <= 1
            or not math.isfinite(confidence)
            or type(interrupt) is not bool or type(defer) is not bool
            or interrupt == defer or (trigger is not None and (not isinstance(trigger, str)
                                      or trigger not in _INTERRUPT_TRIGGERS))
            or (style is not None and (not isinstance(style, str)
                                    or style not in _INTERRUPT_STYLES))):
        invalid()
    if lifecycle["candidate_suppressed"] and (interrupt or not defer or text is not None):
        invalid()
    if interrupt:
        if (trigger is None or style is None or not isinstance(text, str)
                or not text.strip() or len(text) > 240 or confidence < 0.72):
            invalid()
    elif text is not None:
        invalid()
    reason = response.get("reason_json")
    constraints = response.get("contract_constraints_applied")
    if (not isinstance(reason, dict) or set(reason) - {
            "defer_reasons", "trigger_class", "requested_scene"}
            or not labels(reason.get("defer_reasons"), 8)
            or any(item not in _INTERRUPT_DEFER_REASONS for item in reason["defer_reasons"])
            or reason.get("trigger_class") != trigger
            or (interrupt and reason["defer_reasons"])
            or (reason.get("requested_scene") is not None and (
                not isinstance(reason["requested_scene"], str)
                or not 0 < len(reason["requested_scene"]) <= 64))
            or not isinstance(constraints, dict) or set(constraints) - {
                "allowed_styles", "disallowed_styles", "matched_contract_style",
                "blocked_candidates", "defer_condition_matched"}
            or not labels(response.get("warnings"), 12)):
        invalid()
    for key in ("allowed_styles", "disallowed_styles"):
        if key in constraints and not labels(constraints[key], 8):
            invalid()
    for key in ("matched_contract_style", "defer_condition_matched"):
        if constraints.get(key) is not None and (
            not isinstance(constraints[key], str) or not 0 < len(constraints[key]) <= 64
        ):
            invalid()
    blocked = constraints.get("blocked_candidates", [])
    if not isinstance(blocked, list) or len(blocked) > 6:
        invalid()
    for item in blocked:
        if (not isinstance(item, dict) or set(item) - {
                "style", "blocked_by", "missing_allowed_match"}
                or not isinstance(item.get("style"), str)
                or item["style"] not in _INTERRUPT_STYLES):
            invalid()
        for key in ("blocked_by", "missing_allowed_match"):
            if key in item and not labels(item[key], 8):
                invalid()
    return response


class _ReturnAfterGap(BaseModel):
    """Immutable admission provenance, never conversation selection or content authority."""

    model_config = ConfigDict(extra="forbid", strict=True)
    schema_version: Literal["runtime-return-after-gap.v1"] = "runtime-return-after-gap.v1"
    status: Literal["eligible", "below_threshold", "not_applicable"]
    threshold_seconds: Literal[300] = 300
    threshold_met: bool
    prior_thread_state: Literal["idle"]
    prior_thread_revision: int = Field(ge=0)
    prior_last_activity_at: str = Field(max_length=64)
    elapsed_seconds: int = Field(ge=0)
    prior_terminal_turn_id: str | None = Field(default=None, pattern=r"^rtturn_[0-9a-f]{16}$")
    prior_continuation_state: (
        Literal[
            "none",
            "clarification_required",
            "waiting",
            "deferred_expansion",
            "yielded_to_user",
            "resuming_previous_thread",
            "closed",
        ]
        | None
    ) = None
    reason_code: Literal["return_gap_elapsed", "return_gap_below_threshold", "no_completed_turn"]

    @model_validator(mode="after")
    def validate_snapshot(self) -> "_ReturnAfterGap":
        value = datetime.fromisoformat(self.prior_last_activity_at)
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("return_timestamp_invalid")
        expected = (
            "not_applicable"
            if self.prior_terminal_turn_id is None
            else "eligible"
            if self.elapsed_seconds >= 300
            else "below_threshold"
        )
        reasons = {
            "eligible": "return_gap_elapsed",
            "below_threshold": "return_gap_below_threshold",
            "not_applicable": "no_completed_turn",
        }
        if (
            self.status != expected
            or self.threshold_met != (expected == "eligible")
            or self.reason_code != reasons[expected]
            or (self.prior_terminal_turn_id is None and self.prior_continuation_state is not None)
        ):
            raise ValueError("return_snapshot_inconsistent")
        return self


def validate_return_snapshot(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict) or set(value) != set(_ReturnAfterGap.model_fields):
        raise RuntimeError("runtime_return_snapshot_invalid")
    try:
        return _ReturnAfterGap.model_validate(value).model_dump(mode="json")
    except ValueError:
        raise RuntimeError("runtime_return_snapshot_invalid") from None


def canonical_assistant_message_id(value: Any) -> bool:
    try:
        return isinstance(value, str) and len(value) == 36 and str(UUID(value)) == value
    except ValueError:
        return False


def validate_prior_assistant_message(value: Any, snapshot: dict[str, Any]) -> dict[str, Any]:
    if (not isinstance(value, dict) or set(value) != {"status", "assistant_message_id"}
            or snapshot.get("prior_terminal_turn_id") is None):
        raise RuntimeError("prior_assistant_association_invalid")
    if not ((value["status"] == "available"
             and canonical_assistant_message_id(value["assistant_message_id"]))
            or (value["status"] == "unavailable" and value["assistant_message_id"] is None)):
        raise RuntimeError("prior_assistant_association_invalid")
    return dict(value)


def validate_prior_response_continuation(
    value: Any, snapshot: dict[str, Any], association: Any,
) -> dict[str, Any]:
    if (not isinstance(value, dict)
            or set(value) != {"status", "response_continuation_state"}
            or snapshot.get("prior_terminal_turn_id") is None):
        raise RuntimeError("prior_response_continuation_invalid")
    if value["status"] == "available":
        if (value["response_continuation_state"] not in ("abbreviated", "expandable")
                or validate_prior_assistant_message(association, snapshot)["status"]
                != "available"):
            raise RuntimeError("prior_response_continuation_invalid")
    elif value["status"] != "unavailable" or value["response_continuation_state"] is not None:
        raise RuntimeError("prior_response_continuation_invalid")
    return dict(value)


def validate_completion_message_response(
    response: Any, *, request_id: str, runtime_session_id: str, runtime_turn_id: str,
    assistant_message_id: str, continuation_state: str | None, session_transition: str | None,
    response_continuation_state: str | None = None,
) -> None:
    if response_continuation_state is not None and (
        response_continuation_state not in ("abbreviated", "expandable")
        or not canonical_assistant_message_id(assistant_message_id)
    ):
        raise RuntimeError("completion_association_invalid")
    if not isinstance(response, dict):
        raise RuntimeError("completion_association_invalid")
    session, turn, event = (response.get(key) for key in (
        "runtime_session", "runtime_turn", "event",
    ))
    if not all(isinstance(value, dict) for value in (session, turn, event)):
        raise RuntimeError("completion_association_invalid")
    try:
        completed_at = datetime.fromisoformat(turn["completed_at"].replace("Z", "+00:00"))
        if completed_at.tzinfo is None or completed_at.utcoffset() is None:
            raise ValueError
    except (KeyError, TypeError, ValueError, AttributeError):
        raise RuntimeError("completion_association_invalid") from None
    payload = event.get("event_payload_json")
    if (session.get("runtime_session_id") != runtime_session_id
            or session.get("status") != ("paused" if session_transition == "pause" else "active")
            or session.get("closed_at") is not None
            or any(not isinstance(session.get(key), str) or not session[key].strip()
                   or len(session[key]) > 120 for key in ("owner_id", "conversation_id", "surface"))
            or any(value.get("runtime_session_id") != runtime_session_id for value in (turn, event))
            or any(value.get("runtime_turn_id") != runtime_turn_id for value in (turn, event))
            or turn.get("turn_status") != "completed" or event.get("event_type") != "turn_completed"
            or turn.get("continuation_state") != continuation_state
            or not isinstance(payload, dict)
            or payload.get("request_id") != request_id
            or payload.get("turn_status") != "completed"
            or payload.get("continuation_state") != continuation_state
            or payload.get("session_transition") != session_transition
            or payload.get("assistant_message_id") != assistant_message_id
            or payload.get("response_continuation_state") != response_continuation_state):
        raise RuntimeError("completion_association_mismatch")


_PRESENCE_STATES = {
    "not_present", "available", "active_conversation", "ambient_listening", "idle",
    "returning_after_gap", "low_attention", "driving_or_active_task", "do_not_intrude",
}
_PRESENCE_DECISION_STATES = {
    "return_gap_elapsed": "returning_after_gap",
    "attention_idle": "idle",
    "ambient_mode_permitted": "ambient_listening",
    "session_not_present": "not_present",
    "explicit_proactive_opt_out": "do_not_intrude",
    "active_task_mode": "driving_or_active_task",
    "session_active_task_mode": "driving_or_active_task",
    "session_paused": "low_attention",
    "attention_paused": "low_attention",
    "thread_active": "active_conversation",
    "session_idle": "idle",
    "session_available": "available",
}


def validate_presence_response(
    response: Any, *, scope: dict[str, str], active_task_mode: bool,
    proactive_output_suppressed: bool, explicit_proactive_opt_out: bool = False,
    surface_permission_status: str = "configured", proactive_presence_allowed: bool = True,
    ambient_listening_allowed: bool = False,
) -> dict[str, Any]:
    if not isinstance(response, dict) or set(response) != {*scope, "result"}:
        raise RuntimeError("presence_response_invalid")
    if any(type(response[key]) is not str or response[key] != value
           for key, value in scope.items()):
        raise RuntimeError("presence_response_context_mismatch")
    result = response["result"]
    if not isinstance(result, dict) or set(result) != {
        "presence_state", "previous_presence_state", "state_changed",
        "proactive_output_suppressed", "required_help_allowed", "reason_codes", "policy_version",
    }:
        raise RuntimeError("presence_response_invalid")
    state = result["presence_state"]
    previous = result["previous_presence_state"]
    if (
        not isinstance(state, str) or state not in _PRESENCE_STATES
        or (previous is not None and (
            not isinstance(previous, str) or previous not in _PRESENCE_STATES
        ))
        or any(type(result[key]) is not bool for key in (
            "state_changed", "proactive_output_suppressed", "required_help_allowed",
        ))
        or result["policy_version"] != "runtime-presence.v1"
    ):
        raise RuntimeError("presence_response_invalid")
    if state not in _PRESENCE_DECISION_STATES.values():
        raise RuntimeError("presence_response_unsupported_state")
    reasons = result["reason_codes"]
    if (
        not isinstance(reasons, list) or not 1 <= len(reasons) <= 3
        or any(not isinstance(reason, str) for reason in reasons)
        or len(reasons) != len(set(reasons))
        or _PRESENCE_DECISION_STATES.get(reasons[0]) != state
        or any(reason not in {
            "proactive_suppression_requested", "surface_permission_unconfigured",
            "surface_permission_unavailable", "surface_proactive_denied",
        } for reason in reasons[1:])
    ):
        raise RuntimeError("presence_response_invalid")
    suppressed = state in {
        "not_present", "do_not_intrude", "idle", "low_attention", "driving_or_active_task",
    }
    permission_reason = ({
        "unconfigured": "surface_permission_unconfigured",
        "unavailable": "surface_permission_unavailable",
    }.get(surface_permission_status)
        or ("surface_proactive_denied" if not proactive_presence_allowed else None))
    if (
        (set(reasons[1:]) & {
            "surface_permission_unconfigured", "surface_permission_unavailable",
            "surface_proactive_denied",
        }) != ({permission_reason} if permission_reason else set())
        or (state == "ambient_listening" and (
            surface_permission_status != "configured" or not ambient_listening_allowed
        ))
        or result["state_changed"] != (state != previous)
        or result["required_help_allowed"] != (state != "not_present")
        or result["proactive_output_suppressed"] != (
            suppressed or proactive_output_suppressed or bool(permission_reason)
        )
        or ("proactive_suppression_requested" in reasons) != proactive_output_suppressed
        or (reasons[0] == "active_task_mode" and not active_task_mode)
        or (reasons[0] == "explicit_proactive_opt_out" and not explicit_proactive_opt_out)
        or (explicit_proactive_opt_out and state != "not_present"
            and reasons[0] != "explicit_proactive_opt_out")
        or (active_task_mode and not explicit_proactive_opt_out and state != "not_present"
            and reasons[0] != "active_task_mode")
    ):
        raise RuntimeError("presence_response_invalid")
    return response

RuntimeTimingPolicy = Literal[
    "answer_now", "acknowledge_then_answer", "ask_clarifying_question", "pause_or_wait",
    "defer_expansion", "yield_to_user", "resume_previous_thread", "close_turn",
]
RuntimeTimingRequestedDetail = Literal["unspecified", "brief", "normal", "expanded"]
RuntimeTimingDependencyState = Literal["ready", "degraded", "blocking"]
RuntimeTimingDegradationMode = Literal["none", "bounded", "fail_closed"]
RuntimeTimingContinuationState = Literal[
    "none", "clarification_required", "waiting", "deferred_expansion", "yielded_to_user",
    "resuming_previous_thread", "closed",
]
RuntimeTimingBudgetClass = Literal[
    "ordinary_text", "evidence_governed", "history_followup", "safe_action_preview",
    "provider_fallback", "voice_acknowledgment", "voice_provider_dispatch",
]
RuntimeTimingReason = Literal[
    "dependency_blocking", "continuation_close_turn", "continuation_pause_or_wait",
    "continuation_clarification", "continuation_resume", "intent_interruption",
    "restraint_clarification", "unclear_intent_clarification", "spoken_action_acknowledgment",
    "restraint_defer_expansion", "presence_low_attention", "presence_active_task",
    "continuation_answer_now", "ordinary_ready", "dependency_degraded",
    "return_deferred_continuation",
]

# Local regression metadata only; these values never grant authority or set deadlines.
RUNTIME_TIMING_BUDGET_MS = {
    "ordinary_text": 300, "evidence_governed": 350, "history_followup": 160,
    "safe_action_preview": 300, "provider_fallback": 350, "voice_acknowledgment": 250,
    "voice_provider_dispatch": 300,
}
RUNTIME_TIMING_PROJECTIONS = {
    "answer_now": ("none", True, ""),
    "acknowledge_then_answer": (
        "none", True,
        "Acknowledge receipt briefly before the full response. "
        "This does not authorize, confirm, or execute any action.",
    ),
    "ask_clarifying_question": (
        "clarification_required", False, "Ask one concise clarifying question before proceeding.",
    ),
    "pause_or_wait": ("waiting", False, "Do not proceed with the full response while waiting."),
    "defer_expansion": (
        "deferred_expansion", False, "Preserve required core content; defer optional expansion.",
    ),
    "yield_to_user": (
        "yielded_to_user", False, "Yield the conversational floor; suppress optional continuation.",
    ),
    "resume_previous_thread": (
        "resuming_previous_thread", True,
        "Continue the already-admitted prior thread without inventing missing state.",
    ),
    "close_turn": ("closed", False, "Do not proceed with provider output under this decision."),
}
RUNTIME_TIMING_REASON_POLICIES = {
    "dependency_blocking": "close_turn",
    "continuation_close_turn": "close_turn",
    "continuation_pause_or_wait": "pause_or_wait",
    "continuation_clarification": "ask_clarifying_question",
    "continuation_resume": "resume_previous_thread",
    "intent_interruption": "yield_to_user",
    "restraint_clarification": "ask_clarifying_question",
    "unclear_intent_clarification": "ask_clarifying_question",
    "spoken_action_acknowledgment": "acknowledge_then_answer",
    "restraint_defer_expansion": "defer_expansion",
    "presence_low_attention": "defer_expansion",
    "presence_active_task": "defer_expansion",
    "continuation_answer_now": "answer_now",
    "ordinary_ready": "answer_now",
    "return_deferred_continuation": "resume_previous_thread",
}


class _RuntimeTimingScope(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    request_id: str = Field(min_length=1, max_length=120)
    owner_id: str = Field(min_length=1, max_length=120)
    conversation_id: str = Field(min_length=1, max_length=120)
    surface: str = Field(min_length=1, max_length=64)
    runtime_session_id: str = Field(min_length=1, max_length=120)
    runtime_turn_id: str = Field(min_length=1, max_length=120)

    @field_validator(
        "request_id", "owner_id", "conversation_id", "surface",
        "runtime_session_id", "runtime_turn_id",
    )
    @classmethod
    def reject_blank_scope(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("timing_scope_blank")
        return value


class RuntimeTimingEvaluateRequest(_RuntimeTimingScope):
    spoken_output: bool
    active_task_mode: bool
    requested_detail: RuntimeTimingRequestedDetail
    latency_budget_class: RuntimeTimingBudgetClass
    dependency_state: RuntimeTimingDependencyState
    continuation_timing_policy: Literal["answer_now", "ask_clarifying_question", "pause_or_wait",
                                      "resume_previous_thread", "close_turn"] | None = None


class RuntimeTimingResult(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    timing_policy: RuntimeTimingPolicy
    reason_codes: list[RuntimeTimingReason] = Field(min_length=1, max_length=2)
    latency_budget_class: RuntimeTimingBudgetClass
    latency_budget_ms: int = Field(ge=1, le=350)
    expansion_allowed: bool
    continuation_state: RuntimeTimingContinuationState
    degradation_mode: RuntimeTimingDegradationMode
    policy_version: Literal["runtime-timing.v1"]
    prompt_overlay: str = Field(max_length=240)
    trace_ref: Annotated[str, Field(min_length=1, max_length=120)]

    @model_validator(mode="after")
    def validate_coherence(self) -> "RuntimeTimingResult":
        state, expansion, overlay = RUNTIME_TIMING_PROJECTIONS[self.timing_policy]
        if (self.continuation_state, self.expansion_allowed, self.prompt_overlay) != (
            state, expansion, overlay,
        ):
            raise ValueError("timing_projection_inconsistent")
        if self.latency_budget_ms != RUNTIME_TIMING_BUDGET_MS[self.latency_budget_class]:
            raise ValueError("timing_budget_inconsistent")
        primary = self.reason_codes[0]
        if RUNTIME_TIMING_REASON_POLICIES.get(primary) != self.timing_policy:
            raise ValueError("timing_reason_inconsistent")
        if self.degradation_mode == "fail_closed":
            expected_reasons = ["dependency_blocking"]
        elif primary == "dependency_blocking":
            raise ValueError("timing_degradation_inconsistent")
        else:
            expected_reasons = [primary]
            if self.degradation_mode == "bounded":
                expected_reasons.append("dependency_degraded")
        if self.reason_codes != expected_reasons:
            raise ValueError("timing_degradation_inconsistent")
        return self


class RuntimeTimingEvaluateResponse(_RuntimeTimingScope):
    result: RuntimeTimingResult


def validate_timing_request(request: dict[str, Any]) -> dict[str, Any]:
    try:
        return RuntimeTimingEvaluateRequest.model_validate(request).model_dump()
    except ValueError:
        raise ValueError("timing_request_invalid") from None


def validate_timing_response(
    response: Any, *, request: dict[str, Any],
) -> dict[str, Any]:
    request = validate_timing_request(request)
    try:
        validated = RuntimeTimingEvaluateResponse.model_validate(response).model_dump()
    except ValueError:
        raise RuntimeError("timing_response_invalid") from None
    if any(validated[field] != request[field] for field in (
        "request_id", "owner_id", "conversation_id", "surface",
        "runtime_session_id", "runtime_turn_id",
    )):
        raise RuntimeError("timing_response_context_mismatch")
    result = validated["result"]
    if (
        result["latency_budget_class"] != request["latency_budget_class"]
        or result["degradation_mode"] != {
            "ready": "none", "degraded": "bounded", "blocking": "fail_closed",
        }[request["dependency_state"]]
        or (result["reason_codes"][0] == "spoken_action_acknowledgment"
            and not request["spoken_output"])
    ):
        raise RuntimeError("timing_response_invalid")
    return validated


_HISTORY_INTENTS = {
    "not_history_followup",
    "support_explanation",
    "acquisition_checked",
    "acquisition_coverage",
    "acquisition_gaps",
    "new_verification_request",
    "ambiguous_history_followup",
}
_HISTORY_REASON_CODES = {
    "no_candidate",
    "not_history_candidate",
    "ambiguous_candidate",
    "deterministic_candidate_accepted",
    "classifier_candidate_accepted",
    "classifier_confidence_requires_clarification",
    "classifier_confidence_rejected",
    "explicit_reference_routed",
}
_HISTORY_PROJECTION = {
    "support_explanation": ("support", None),
    "acquisition_checked": ("acquisition", "checked"),
    "acquisition_coverage": ("acquisition", "coverage"),
    "acquisition_gaps": ("acquisition", "gaps"),
    "new_verification_request": ("support", None),
}

_CONTINUATION_TIMING = {
    "resume": "resume_previous_thread",
    "create_new": "answer_now",
    "clarify": "ask_clarifying_question",
    "wait": "pause_or_wait",
    "decline": "close_turn",
}
_CONTINUATION_REASONS = {
    "candidate_set_incomplete",
    "no_candidates",
    "one_eligible_candidate",
    "multiple_eligible_candidates",
    "active_thread_present",
    "contended_thread_present",
    "unavailable_thread_present",
    "runtime_state_missing",
    "runtime_state_inconsistent",
    "runtime_session_missing",
    "candidate_stale",
    "candidate_not_open",
    "no_eligible_candidates",
    "surface_context_denied",
    "surface_permission_absent",
    "surface_permission_unavailable",
}
_CONTINUATION_CREATE_NEW_REASONS = (
    "candidate_not_open",
    "runtime_state_missing",
    "runtime_session_missing",
    "candidate_stale",
    "surface_context_denied",
    "surface_permission_absent",
    "surface_permission_unavailable",
)
_CONTINUATION_DECLINE_REASONS = (
    "contended_thread_present",
    "unavailable_thread_present",
    "runtime_state_inconsistent",
)


class _ClaimSupportExclusion(BaseModel):
    model_config = ConfigDict(extra="forbid")

    evidence_ref_id: str = Field(min_length=1, max_length=120)
    reason: str = Field(min_length=1, max_length=240)


_ClaimSupportIdentifier = Annotated[
    str,
    Field(min_length=1, max_length=120, pattern=r"^[A-Za-z0-9][A-Za-z0-9._:-]*$"),
]
_ClaimSupportLimitation = Annotated[
    str,
    Field(min_length=1, max_length=80, pattern=r"^[a-z][a-z0-9_]*$"),
]


class _ClaimSupportResult(BaseModel):
    model_config = ConfigDict(extra="forbid")

    claim_id: str = Field(min_length=1, max_length=120)
    claim_digest: str = Field(pattern=r"^sha256:[0-9a-f]{64}$")
    calibration_status: Literal["supported", "limited", "unsupported"]
    conclusion_disposition: Literal["allowed", "qualified", "withheld"]
    qualification_required: bool
    limitation_codes: list[_ClaimSupportLimitation] = Field(max_length=17)
    validated_supporting_evidence_ref_ids: list[_ClaimSupportIdentifier] = Field(
        max_length=16
    )
    validated_counterevidence_ref_ids: list[_ClaimSupportIdentifier] = Field(
        max_length=16
    )
    validated_material_exclusions: list[_ClaimSupportExclusion] = Field(max_length=16)
    validated_executed_derivation_ref_ids: list[_ClaimSupportIdentifier] = Field(
        max_length=16
    )
    user_safe_summary: str = Field(min_length=1, max_length=500)

    @model_validator(mode="after")
    def validate_bounded_sets(self):
        collections = (
            self.limitation_codes,
            self.validated_supporting_evidence_ref_ids,
            self.validated_counterevidence_ref_ids,
            self.validated_executed_derivation_ref_ids,
        )
        if any(len(items) != len(set(items)) for items in collections):
            raise ValueError("claim_support_duplicate_reference")
        if set(self.validated_supporting_evidence_ref_ids) & set(
            self.validated_counterevidence_ref_ids
        ):
            raise ValueError("claim_support_conflicting_reference_role")
        return self


class _ClaimSupportResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    request_id: str
    owner_id: str
    conversation_id: str
    surface: str
    runtime_session_id: str
    runtime_turn_id: str
    result: _ClaimSupportResult


_RETIREMENT_REASONS = {
    "safe_idle_retirement_reserved",
    "existing_retirement_reservation",
    "candidate_not_open",
    "durable_activity_not_over_horizon",
    "runtime_activity_not_over_horizon",
    "runtime_state_missing",
    "runtime_state_inconsistent",
    "runtime_thread_active",
    "runtime_thread_contended",
    "runtime_thread_unavailable",
}
_RETIREMENT_RESERVED_REASONS = {
    "safe_idle_retirement_reserved",
    "existing_retirement_reservation",
}

_SITUATED_VISIBILITY = {"private", "shared", "public", "unknown"}
_SITUATED_CONSTRAINT = {"normal", "constrained", "unknown"}
_SITUATED_INTERACTION_KINDS = {
    "command",
    "question",
    "brainstorm",
    "joke_or_playful",
    "vent_or_expression",
    "mistake_or_failure_report",
    "tense_debugging",
    "high_impact_decision",
    "ambiguous",
}
_SITUATED_TENSION_LEVELS = {"low", "medium", "high"}
_SITUATED_PRIVACY_HINTS = {"normal", "private", "sensitive"}
_SITUATED_RESPONSE_POSTURES = {
    "direct",
    "supportive",
    "tactical",
    "brief",
    "reflective",
    "playful",
    "silent_or_minimal",
}
_SITUATED_RESTRAINT_POLICIES = {
    "answer_normally",
    "short_answer",
    "defer_expansion",
    "ask_clarifying_question",
    "do_not_retrieve",
    "do_not_personalize",
    "suppress_proactive_output",
}
_SITUATED_ATTUNEMENT = {"none", "minimal", "brief"}
_SITUATED_CHALLENGE = {"none", "low", "medium"}
_SITUATED_REASON_ORDER = (
    "upstream_confidence_insufficient",
    "tense_context",
    "tactical_response_required",
    "high_impact_context",
    "brief_steadying_allowed",
    "light_commentary_allowed",
    "low_risk_commentary_allowed",
    "ambiguous_context",
    "surface_public",
    "surface_shared",
    "surface_visibility_unknown",
    "surface_constrained",
    "surface_constraint_unknown",
    "privacy_sensitive",
    "proactive_output_suppressed",
    "personalization_suppressed",
    "confirmation_required",
    "upstream_commentary_suppressed",
    "upstream_humor_suppressed",
    "brevity_preferred",
    "clarification_preferred",
)


def _strict_situated_projection(
    value: Any,
    *,
    expected_keys: set[str],
    labels: dict[str, set[str]],
    booleans: set[str],
    confidence: bool,
) -> dict[str, Any]:
    if not isinstance(value, dict) or set(value) != expected_keys:
        raise ValueError("situated_presence_request_invalid")
    for field, allowed in labels.items():
        if not isinstance(value.get(field), str) or value[field] not in allowed:
            raise ValueError("situated_presence_request_invalid")
    if any(type(value.get(field)) is not bool for field in booleans):
        raise ValueError("situated_presence_request_invalid")
    if confidence and (
        not isinstance(value.get("confidence"), float)
        or not 0.0 <= value["confidence"] <= 1.0
    ):
        raise ValueError("situated_presence_request_invalid")
    return dict(value)


def _ordered_situated_reasons(reasons: set[str]) -> list[str]:
    if not reasons:
        reasons.add("ambiguous_context")
    return [reason for reason in _SITUATED_REASON_ORDER if reason in reasons][:8]


def _situated_context_reasons(
    *,
    surface_context: dict[str, str],
    governance: dict[str, Any],
    restraint: dict[str, Any],
) -> set[str]:
    reasons: set[str] = set()
    visibility_reason = {
        "public": "surface_public",
        "shared": "surface_shared",
        "unknown": "surface_visibility_unknown",
    }
    constraint_reason = {
        "constrained": "surface_constrained",
        "unknown": "surface_constraint_unknown",
    }
    if reason := visibility_reason.get(surface_context["visibility"]):
        reasons.add(reason)
    if reason := constraint_reason.get(surface_context["constraint"]):
        reasons.add(reason)
    if not governance["commentary_allowed"]:
        reasons.add("upstream_commentary_suppressed")
    if not governance["humor_allowed"]:
        reasons.add("upstream_humor_suppressed")
    if governance["privacy_sensitivity_hint"] != "normal":
        reasons.add("privacy_sensitive")
    if governance["requires_confirmation"]:
        reasons.add("confirmation_required")
    if restraint["proactive_output_suppressed"]:
        reasons.add("proactive_output_suppressed")
    if restraint["personalization_suppressed"]:
        reasons.add("personalization_suppressed")
    if restraint["brevity_preferred"]:
        reasons.add("brevity_preferred")
    if restraint["clarification_preferred"]:
        reasons.add("clarification_preferred")
    return reasons


def _situated_brief_or_upstream_posture(
    *, governance: dict[str, Any], restraint: dict[str, Any]
) -> str:
    posture = governance["response_posture"]
    if restraint["brevity_preferred"] and posture not in {"direct", "tactical"}:
        return "brief"
    return posture


def _situated_presence_v1_result_is_coherent(
    *,
    result: dict[str, Any],
    surface_context: dict[str, str],
    governance: dict[str, Any],
    restraint: dict[str, Any],
) -> bool:
    """Compare a response with the pinned contract without producing a substitute."""
    surface_allows = (
        surface_context["visibility"] == "private"
        and surface_context["constraint"] == "normal"
    )
    common = {
        "surface_allows_commentary": surface_allows,
        "action_implication_allowed": False,
        "policy_version": "situated-presence.v1",
    }
    if min(governance["confidence"], restraint["confidence"]) < 0.60:
        return result == {
            "commentary_allowed": False,
            "humor_allowed": False,
            "emotional_attunement_allowed": "none",
            "challenge_allowed": "none",
            "silence_preferred": True,
            **common,
            "response_posture": "silent_or_minimal",
            "reason_summary": ["upstream_confidence_insufficient"],
        }

    reasons = _situated_context_reasons(
        surface_context=surface_context,
        governance=governance,
        restraint=restraint,
    )
    kind = governance["interaction_kind"]
    commentary = (
        governance["commentary_allowed"]
        and surface_allows
        and governance["tension_level"] == "low"
        and kind not in {"tense_debugging", "high_impact_decision", "ambiguous"}
        and governance["privacy_sensitivity_hint"] == "normal"
        and not governance["requires_confirmation"]
        and not restraint["clarification_preferred"]
    )

    if kind == "tense_debugging" or governance["tension_level"] == "high":
        reasons.update({"tense_context", "tactical_response_required"})
        return result == {
            "commentary_allowed": False,
            "humor_allowed": False,
            "emotional_attunement_allowed": (
                "minimal"
                if governance["privacy_sensitivity_hint"] == "normal"
                and not restraint["personalization_suppressed"]
                else "none"
            ),
            "challenge_allowed": "medium",
            "silence_preferred": False,
            **common,
            "response_posture": "tactical",
            "reason_summary": _ordered_situated_reasons(reasons),
        }

    if kind == "high_impact_decision":
        reasons.add("high_impact_context")
        return result == {
            "commentary_allowed": False,
            "humor_allowed": False,
            "emotional_attunement_allowed": (
                "minimal"
                if governance["privacy_sensitivity_hint"] == "normal"
                and not restraint["personalization_suppressed"]
                else "none"
            ),
            "challenge_allowed": "low",
            "silence_preferred": False,
            **common,
            "response_posture": (
                "brief"
                if restraint["brevity_preferred"]
                or governance["response_posture"] in {"brief", "silent_or_minimal"}
                else "direct"
            ),
            "reason_summary": _ordered_situated_reasons(reasons),
        }

    if kind in {"vent_or_expression", "mistake_or_failure_report"}:
        attunement_allowed = (
            surface_allows
            and governance["privacy_sensitivity_hint"] in {"normal", "private"}
            and not restraint["clarification_preferred"]
        )
        if attunement_allowed:
            attunement = "brief"
            reasons.add("brief_steadying_allowed")
        elif (
            governance["privacy_sensitivity_hint"] == "sensitive"
            or restraint["clarification_preferred"]
        ):
            attunement = "none"
        else:
            attunement = "minimal"
        return result == {
            "commentary_allowed": False,
            "humor_allowed": False,
            "emotional_attunement_allowed": attunement,
            "challenge_allowed": (
                "low" if kind == "mistake_or_failure_report" else "none"
            ),
            "silence_preferred": False,
            **common,
            "response_posture": (
                "brief"
                if restraint["brevity_preferred"]
                or restraint["personalization_suppressed"]
                or restraint["proactive_output_suppressed"]
                or governance["privacy_sensitivity_hint"] != "normal"
                or not surface_allows
                else "supportive"
            ),
            "reason_summary": _ordered_situated_reasons(reasons),
        }

    if kind == "joke_or_playful":
        humor = commentary and governance["humor_allowed"]
        if humor:
            reasons.add("light_commentary_allowed")
        elif commentary:
            reasons.add("low_risk_commentary_allowed")
        silence = not commentary and (
            restraint["clarification_preferred"] or not surface_allows
        )
        return result == {
            "commentary_allowed": commentary,
            "humor_allowed": humor,
            "emotional_attunement_allowed": "none",
            "challenge_allowed": "low" if commentary else "none",
            "silence_preferred": silence,
            **common,
            "response_posture": (
                "brief"
                if commentary and restraint["brevity_preferred"]
                else "playful"
                if commentary
                else "silent_or_minimal"
                if silence
                else _situated_brief_or_upstream_posture(
                    governance=governance, restraint=restraint
                )
            ),
            "reason_summary": _ordered_situated_reasons(reasons),
        }

    if kind == "ambiguous":
        reasons.add("ambiguous_context")
        return result == {
            "commentary_allowed": False,
            "humor_allowed": False,
            "emotional_attunement_allowed": "none",
            "challenge_allowed": "none",
            "silence_preferred": True,
            **common,
            "response_posture": "silent_or_minimal",
            "reason_summary": _ordered_situated_reasons(reasons),
        }

    if commentary:
        reasons.add("low_risk_commentary_allowed")
    silence = (
        restraint["proactive_output_suppressed"]
        and governance["response_posture"] == "silent_or_minimal"
    )
    return result == {
        "commentary_allowed": commentary,
        "humor_allowed": False,
        "emotional_attunement_allowed": "none",
        "challenge_allowed": "low" if kind == "brainstorm" else "none",
        "silence_preferred": silence,
        **common,
        "response_posture": (
            "silent_or_minimal"
            if silence
            else _situated_brief_or_upstream_posture(
                governance=governance, restraint=restraint
            )
        ),
        "reason_summary": _ordered_situated_reasons(reasons),
    }


def _validate_situated_presence_response(
    response: Any,
    *,
    scope: dict[str, str],
    surface_context: dict[str, str],
    governance: dict[str, Any],
    restraint: dict[str, Any],
) -> dict[str, Any]:
    expected_top = {"schema_version", *scope, "result"}
    if not isinstance(response, dict) or set(response) != expected_top:
        raise RuntimeError("situated_presence_response_invalid")
    if response.get("schema_version") != "situated-presence.v1":
        raise RuntimeError("situated_presence_response_invalid")
    if any(response.get(field) != value for field, value in scope.items()):
        raise RuntimeError("situated_presence_response_context_mismatch")

    result = response.get("result")
    expected_result = {
        "commentary_allowed",
        "humor_allowed",
        "emotional_attunement_allowed",
        "challenge_allowed",
        "silence_preferred",
        "surface_allows_commentary",
        "response_posture",
        "action_implication_allowed",
        "reason_summary",
        "policy_version",
    }
    if not isinstance(result, dict) or set(result) != expected_result:
        raise RuntimeError("situated_presence_response_invalid")
    bool_fields = (
        "commentary_allowed",
        "humor_allowed",
        "silence_preferred",
        "surface_allows_commentary",
        "action_implication_allowed",
    )
    if any(type(result.get(field)) is not bool for field in bool_fields):
        raise RuntimeError("situated_presence_response_invalid")
    if (
        result.get("emotional_attunement_allowed") not in _SITUATED_ATTUNEMENT
        or result.get("challenge_allowed") not in _SITUATED_CHALLENGE
        or result.get("response_posture") not in _SITUATED_RESPONSE_POSTURES
        or result.get("policy_version") != "situated-presence.v1"
        or result.get("action_implication_allowed") is not False
    ):
        raise RuntimeError("situated_presence_response_invalid")
    reasons = result.get("reason_summary")
    if (
        not isinstance(reasons, list)
        or not 1 <= len(reasons) <= 8
        or any(not isinstance(reason, str) for reason in reasons)
        or len(reasons) != len(set(reasons))
        or reasons != [reason for reason in _SITUATED_REASON_ORDER if reason in reasons]
    ):
        raise RuntimeError("situated_presence_response_invalid")

    if not _situated_presence_v1_result_is_coherent(
        result=result,
        surface_context=surface_context,
        governance=governance,
        restraint=restraint,
    ):
        raise RuntimeError("situated_presence_response_invalid")
    return response


def _continuation_outcome_is_coherent(
    *,
    outcome: str,
    candidate_count: int,
    eligible_count: int,
    reason_codes: list[str],
) -> bool:
    if outcome == "resume":
        return eligible_count == 1 and reason_codes == ["one_eligible_candidate"]
    if outcome == "create_new":
        if eligible_count != 0:
            return False
        if candidate_count == 0:
            return reason_codes == ["no_candidates"]
        if reason_codes[0] != "no_eligible_candidates":
            return False
        detail_reasons = reason_codes[1:]
        return detail_reasons == [
            reason
            for reason in _CONTINUATION_CREATE_NEW_REASONS
            if reason in detail_reasons
        ]
    if outcome == "clarify":
        return (
            eligible_count == 0
            and reason_codes == ["candidate_set_incomplete"]
        ) or (
            eligible_count >= 2
            and reason_codes == ["multiple_eligible_candidates"]
        )
    if outcome == "wait":
        return reason_codes == ["active_thread_present"]
    if outcome == "decline":
        return reason_codes == [
            reason for reason in _CONTINUATION_DECLINE_REASONS if reason in reason_codes
        ]
    return False


def validate_companion_policy_response(
    response: Any, *, owner_id: str, conversation_id: str, surface: str,
    runtime_session_id: str,
) -> dict[str, Any]:
    """Validate the published compilation projection, without selecting a scene."""
    def label(value: Any, limit: int = 120) -> bool:
        return isinstance(value, str) and bool(value.strip()) and len(value) <= limit

    if not isinstance(response, dict):
        raise RuntimeError("companion_policy_response_invalid")
    state = response.get("runtime_state")
    # CR persists one state/session pair per owner+conversation+surface. Their
    # public identifiers share the existing suffix; do not derive a new identity.
    if (not isinstance(state, dict)
            or not runtime_session_id.startswith("rtsession_")
            or state.get("runtime_state_id")
            != runtime_session_id.replace("rtsession_", "rtstate_", 1)
            or any(state.get(key) != value for key, value in {
                "owner_id": owner_id, "conversation_id": conversation_id, "surface": surface,
            }.items())):
        raise RuntimeError("companion_policy_context_mismatch")
    confidence = response.get("scene_confidence")
    warnings = response.get("warnings")
    if (any(not label(response.get(key)) for key in ("profile_id", "contract_id", "scene_id"))
            or any(type(response.get(key)) is not int or response[key] < 1
                   for key in ("profile_version", "contract_version"))
            or not label(response["scene_id"], 64)
            or type(confidence) not in (int, float) or not math.isfinite(confidence)
            or not 0 <= confidence <= 1
            or response.get("scene_source") not in (
                "requested_scene", "runtime_state", "runtime_interaction_mode",
                "general", "fallback_general",
            )
            or not isinstance(warnings, list) or len(warnings) > 8
            or any(not label(warning, 64) for warning in warnings)):
        raise RuntimeError("companion_policy_response_invalid")
    contract, trace = response.get("interaction_contract"), response.get("contract_trace")
    if (not isinstance(contract, dict) or not isinstance(trace, dict)
            or contract.get("owner_id") != owner_id
            or any(value.get(key) != response[key]
                   for value in (contract, trace) for key in ("contract_id", "contract_version"))
            or contract.get("scope") not in ("global_default", "owner_default")
            or contract.get("source") not in ("default_compiled", "persisted")
            or any(trace.get(key) != contract[key] for key in ("scope", "source"))):
        raise RuntimeError("companion_policy_context_mismatch")
    overlays = response.get("overlays")
    expected = ["interaction_contract", "companion_profile", "scene_policy"]
    if not isinstance(overlays, list) or len(overlays) != 3:
        raise RuntimeError("companion_policy_response_invalid")
    ids = []
    for overlay, kind in zip(overlays, expected):
        if (not isinstance(overlay, dict) or overlay.get("overlay_type") != kind
                or overlay.get("role") != "system"
                or overlay.get("priority", "companion_policy") != "companion_policy"
                or not label(overlay.get("overlay_id")) or not label(overlay.get("content"), 1200)):
            raise RuntimeError("companion_policy_response_invalid")
        ids.append(overlay["overlay_id"])
    if len(set(ids)) != 3:
        raise RuntimeError("companion_policy_response_invalid")
    return response


def _bounded_runtime_identifier(value: Any) -> bool:
    return isinstance(value, str) and bool(value) and len(value) <= 120


def _parse_aware_runtime_datetime(value: Any) -> datetime:
    if not isinstance(value, str):
        raise RuntimeError("runtime_timestamp_invalid")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        raise RuntimeError("runtime_timestamp_invalid") from None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise RuntimeError("runtime_timestamp_invalid")
    return parsed


def _require_aware_runtime_datetime(value: datetime) -> None:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("runtime_timestamp_timezone_required")


def _optional_uuid_ids_equivalent(actual: Any, expected: str | None) -> bool:
    if expected is None:
        return actual is None
    if not isinstance(actual, str):
        return False
    if actual == expected:
        return True
    try:
        return UUID(actual) == UUID(expected)
    except (TypeError, ValueError):
        return False


class _HistoryFollowupPolicy(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    status: str
    intent: str | None = None
    candidate_source: str | None = None
    target_mode: str | None = None
    explanation_kind: str | None = None
    acquisition_question: str | None = None
    history_lookup_allowed: bool
    new_verification_requested: bool
    new_verification_allowed_after_history_resolution: bool
    clarification_required: bool
    confidence_band: str
    reason_codes: list[str] = Field(min_length=1, max_length=4)

    @model_validator(mode="after")
    def validate_closed_policy(self):
        if self.status not in {
            "not_applicable",
            "accepted",
            "clarification_required",
            "rejected",
            "explicit_reference",
        }:
            raise ValueError("history_policy_status_invalid")
        if self.intent is not None and self.intent not in _HISTORY_INTENTS:
            raise ValueError("history_policy_intent_invalid")
        if self.candidate_source not in {None, "deterministic", "classifier"}:
            raise ValueError("history_policy_source_invalid")
        if self.target_mode not in {None, "immediate_previous", "explicit_reference"}:
            raise ValueError("history_policy_target_invalid")
        if self.explanation_kind not in {None, "support", "acquisition"}:
            raise ValueError("history_policy_explanation_kind_invalid")
        if self.acquisition_question not in {None, "checked", "coverage", "gaps"}:
            raise ValueError("history_policy_acquisition_question_invalid")
        if self.confidence_band not in {"not_applicable", "low", "medium", "high"}:
            raise ValueError("history_policy_confidence_band_invalid")
        if any(code not in _HISTORY_REASON_CODES for code in self.reason_codes):
            raise ValueError("history_policy_reason_code_invalid")
        if len(self.reason_codes) != len(set(self.reason_codes)):
            raise ValueError("history_policy_reason_codes_duplicate")
        projection = _HISTORY_PROJECTION.get(self.intent or "")
        if projection is None:
            if self.explanation_kind is not None or self.acquisition_question is not None:
                raise ValueError("history_policy_projection_invalid")
        elif (self.explanation_kind, self.acquisition_question) != projection:
            raise ValueError("history_policy_projection_invalid")
        if self.intent is not None and (
            self.candidate_source is None or self.target_mode is None
        ):
            raise ValueError("history_policy_candidate_projection_incomplete")
        if self.intent == "new_verification_request" and not self.new_verification_requested:
            raise ValueError("history_policy_verification_intent_inconsistent")
        if (
            self.intent in {"not_history_followup", "ambiguous_history_followup"}
            and self.new_verification_requested
        ):
            raise ValueError("history_policy_nonactionable_verification_inconsistent")
        if self.status == "accepted":
            expected_reason = (
                "deterministic_candidate_accepted"
                if self.candidate_source == "deterministic"
                else "classifier_candidate_accepted"
            )
            if (
                self.intent not in _HISTORY_PROJECTION
                or self.target_mode != "immediate_previous"
                or not self.history_lookup_allowed
                or self.clarification_required
                or self.confidence_band != "high"
                or self.new_verification_allowed_after_history_resolution
                != self.new_verification_requested
                or self.reason_codes != [expected_reason]
            ):
                raise ValueError("accepted_history_policy_inconsistent")
        elif self.status == "clarification_required":
            expected_reason = (
                "ambiguous_candidate"
                if self.intent == "ambiguous_history_followup"
                else "classifier_confidence_requires_clarification"
            )
            if (
                self.history_lookup_allowed
                or not self.clarification_required
                or self.new_verification_allowed_after_history_resolution
                or self.reason_codes != [expected_reason]
                or (
                    self.intent != "ambiguous_history_followup"
                    and (
                        self.candidate_source != "classifier"
                        or self.confidence_band != "medium"
                    )
                )
            ):
                raise ValueError("clarification_history_policy_inconsistent")
        elif (
            self.history_lookup_allowed
            or self.clarification_required
            or self.new_verification_allowed_after_history_resolution
        ):
            raise ValueError("nonaccepted_history_policy_inconsistent")
        if self.status == "explicit_reference" and self.target_mode != "explicit_reference":
            raise ValueError("explicit_reference_history_policy_inconsistent")
        if self.status == "explicit_reference" and self.reason_codes != [
            "explicit_reference_routed"
        ]:
            raise ValueError("explicit_reference_history_policy_inconsistent")
        if self.status == "rejected" and (
            self.candidate_source != "classifier"
            or self.confidence_band != "low"
            or self.reason_codes != ["classifier_confidence_rejected"]
        ):
            raise ValueError("rejected_history_policy_inconsistent")
        if self.status == "not_applicable" and (
            self.intent != "not_history_followup"
            or self.reason_codes != ["not_history_candidate"]
        ):
            raise ValueError("not_applicable_history_policy_inconsistent")
        return self


def validate_history_followup_policy_response(
    response: Any,
    *,
    scope: dict[str, Any],
) -> dict[str, Any]:
    if not isinstance(response, dict) or any(
        response.get(field) != value for field, value in scope.items()
    ):
        raise RuntimeError("history_followup_policy_response_context_mismatch")
    result = response.get("result")
    if not isinstance(result, dict):
        raise RuntimeError("history_followup_policy_response_invalid")
    try:
        policy = _HistoryFollowupPolicy.model_validate(
            result.get("history_followup_policy")
        )
    except Exception as exc:
        raise RuntimeError("history_followup_policy_response_invalid") from exc
    return policy.model_dump()


_PERSONA_SCOPE_FIELDS = (
    "request_id",
    "owner_id",
    "conversation_id",
    "surface",
    "runtime_session_id",
    "runtime_turn_id",
)


def validate_strict_persona_selection(response, *, scope, selection=None):
    """Validate CR's published turn binding; this does not establish user consent."""
    if not isinstance(response, dict) or response.get("selection_contract") != "strict_turn":
        raise RuntimeError("strict_persona_response_invalid")
    decision = response.get("persona_selection")
    fields = {
        *_PERSONA_SCOPE_FIELDS,
        "selection_ref",
        "thread_revision",
        "governance_event_ref",
        "active_persona_id",
        "selection_source",
        "selection_reason",
        "proposed_persona_id",
        "proposal_source",
        "proposal_status",
        "proposal_reason",
        "requested_selection_status",
        "contextual_activation",
        "explicit_selection_verified",
    }
    if not isinstance(decision, dict) or set(decision) != fields:
        raise RuntimeError("strict_persona_response_invalid")
    if (
        any(
            not _bounded_runtime_identifier(decision[key])
            for key in (
                *_PERSONA_SCOPE_FIELDS,
                "governance_event_ref",
                "active_persona_id",
            )
        )
        or len(decision["surface"]) > 64
    ):
        raise RuntimeError("strict_persona_response_invalid")
    ref = decision["selection_ref"]
    if (
        not isinstance(ref, str)
        or len(ref) != 37
        or not ref.startswith("psel_")
        or any(ch not in "0123456789abcdef" for ch in ref[5:])
    ):
        raise RuntimeError("strict_persona_response_invalid")
    revision = decision["thread_revision"]
    if (
        type(revision) is not int
        or revision < 0
        or decision["contextual_activation"] is not False
        or decision["explicit_selection_verified"] is not False
        or decision["requested_selection_status"] != "not_requested"
    ):
        raise RuntimeError("strict_persona_response_invalid")
    if (
        any(decision[key] != scope[key] for key in _PERSONA_SCOPE_FIELDS)
        or (
            scope.get("expected_thread_revision") is not None
            and revision != scope["expected_thread_revision"]
        )
        or (selection is not None and decision != selection)
    ):
        raise RuntimeError("strict_persona_context_mismatch")
    if any(
        type(decision[key]) is not str
        for key in (
            "selection_source",
            "selection_reason",
            "proposal_source",
            "proposal_status",
            "proposal_reason",
        )
    ):
        raise RuntimeError("strict_persona_response_invalid")
    source_reason = {
        "surface_binding": {"surface_default"},
        "conservative_fallback": {"unknown_surface_default", "bound_persona_unavailable"},
    }
    if decision["selection_reason"] not in source_reason.get(decision["selection_source"], set()):
        raise RuntimeError("strict_persona_response_invalid")
    proposal = decision["proposed_persona_id"]
    status = decision["proposal_status"]
    if status == "none":
        coherent = (
            proposal is None
            and decision["proposal_source"] == "none"
            and decision["proposal_reason"] == "no_contextual_proposal"
        )
    else:
        coherent = (
            status in {"advisory", "rejected"}
            and decision["proposal_source"] == "interaction_governance"
            and (proposal is None or _bounded_runtime_identifier(proposal))
            and decision["proposal_reason"]
            == (
                "contextual_activation_not_enabled" if status == "advisory" else "proposal_unmapped"
            )
            and (status != "advisory" or proposal is not None)
        )
    if not coherent:
        raise RuntimeError("strict_persona_response_invalid")
    return decision


def validate_strict_identity_response(response, *, scope):
    decision = validate_strict_persona_selection(response, scope=scope)
    session = response.get("runtime_session")
    persona = response.get("persona")
    identity = response.get("runtime_identity")
    binding = response.get("surface_binding")
    if any(not isinstance(item, dict) for item in (session, persona, identity, binding)):
        raise RuntimeError("strict_persona_response_invalid")
    if (
        any(
            session.get(key) != scope[key]
            for key in (
                "runtime_session_id",
                "owner_id",
                "conversation_id",
                "surface",
            )
        )
        or session.get("status") != "active"
    ):
        raise RuntimeError("strict_persona_context_mismatch")
    persona_id = decision["active_persona_id"]
    if (
        persona.get("persona_id") != persona_id
        or identity.get("active_persona_id") != persona_id
        or persona.get("persona_owns_durable_memory") is not False
        or identity.get("persona_owns_durable_memory") is not False
        or identity.get("surface_id") != binding.get("surface_id")
    ):
        raise RuntimeError("strict_persona_context_mismatch")
    if binding.get("surface_id") not in {scope["surface"], "unknown"} or (
        decision["selection_reason"] != "bound_persona_unavailable"
        and binding.get("default_persona_id") != persona_id
    ):
        raise RuntimeError("strict_persona_context_mismatch")
    trace = response.get("trace")
    if (
        not isinstance(trace, dict)
        or trace.get("runtime_session_id") != scope["runtime_session_id"]
        or trace.get("active_persona_id") != persona_id
        or trace.get("persona_override_source") != "none"
        or trace.get("surface_id") != binding["surface_id"]
        or not _bounded_runtime_identifier(binding.get("surface_type"))
        or not _bounded_runtime_identifier(binding.get("surface_display_name"))
        or type(binding.get("allow_user_persona_override")) is not bool
        or not _bounded_runtime_identifier(persona.get("capability_domain"))
        or identity.get("capability_domain") != persona["capability_domain"]
    ):
        raise RuntimeError("strict_persona_response_invalid")
    if (
        decision["selection_source"] == "surface_binding"
        and binding["surface_id"] != scope["surface"]
    ) or (
        decision["selection_reason"] == "unknown_surface_default"
        and binding["surface_id"] != "unknown"
    ):
        raise RuntimeError("strict_persona_context_mismatch")
    return decision


def validate_strict_containment_response(response, *, scope, selection=None):
    decision = validate_strict_persona_selection(response, scope=scope, selection=selection)
    if any(response.get(key) != scope[key] for key in _PERSONA_SCOPE_FIELDS):
        raise RuntimeError("strict_persona_context_mismatch")
    result = response.get("result")
    keys = {
        "active_persona_id",
        "capability_domain",
        "allowed_memory_domains",
        "blocked_memory_domains",
        "allowed_world_state_domains",
        "allowed_relationship_domains",
        "allowed_tool_domains",
        "cross_scope_access_allowed",
        "cross_scope_reason",
        "confidence",
        "reason_summary",
        "artifact_access_policy",
    }
    if not isinstance(result, dict) or set(result) != keys:
        raise RuntimeError("strict_containment_response_invalid")
    if result["active_persona_id"] != decision["active_persona_id"]:
        raise RuntimeError("strict_persona_context_mismatch")
    for key in keys - {
        "artifact_access_policy",
        "confidence",
        "cross_scope_access_allowed",
        "active_persona_id",
        "capability_domain",
        "cross_scope_reason",
    }:
        value = result[key]
        if (
            not isinstance(value, list)
            or len(value) > 16
            or any(not _bounded_runtime_identifier(item) for item in value)
            or len(value) != len(set(value))
        ):
            raise RuntimeError("strict_containment_response_invalid")
    if (
        not _bounded_runtime_identifier(result["capability_domain"])
        or not _bounded_runtime_identifier(result["cross_scope_reason"])
        or result["cross_scope_access_allowed"] is not False
        or type(result["confidence"]) not in {float, int}
        or not 0 <= result["confidence"] <= 1
    ):
        raise RuntimeError("strict_containment_response_invalid")
    for key in (
        "allowed_memory_domains",
        "allowed_world_state_domains",
        "allowed_relationship_domains",
        "allowed_tool_domains",
    ):
        if set(result[key]) & set(result["blocked_memory_domains"]):
            raise RuntimeError("strict_containment_response_invalid")
    artifact = result["artifact_access_policy"]
    if (
        not isinstance(artifact, dict)
        or set(artifact)
        != {
            "enforcement_mode",
            "allowed_content_classes",
            "allowed_domains",
            "maximum_sensitivity",
            "surface_content_capabilities",
            "reason_codes",
        }
        or artifact["enforcement_mode"] != "mandatory"
        or artifact["maximum_sensitivity"]
        not in {
            "low",
            "medium",
            "high",
            "restricted",
        }
    ):
        raise RuntimeError("strict_containment_response_invalid")
    for key in (
        "allowed_content_classes",
        "allowed_domains",
        "surface_content_capabilities",
        "reason_codes",
    ):
        value = artifact[key]
        if (
            not isinstance(value, list)
            or len(value) > 16
            or any(not _bounded_runtime_identifier(item) for item in value)
        ):
            raise RuntimeError("strict_containment_response_invalid")
    classes = {"document", "code", "image", "screenshot", "audio", "video", "other"}
    if any(
        item not in classes
        for key in ("allowed_content_classes", "surface_content_capabilities")
        for item in artifact[key]
    ):
        raise RuntimeError("strict_containment_response_invalid")
    return result


def validate_strict_world_state_response(response, *, scope):
    """Check CR's projection, not a second persona/domain authorization policy.

    CR binds the request to committed turn authority and revalidates it before
    publication. Its response echoes only the selection reference and persona.
    Concrete domains below are wire vocabulary, never grants from containment.
    """
    invalid = "strict_world_state_response_invalid"

    def require(condition):
        if not condition:
            raise RuntimeError(invalid)

    domains = {
        "active_task", "active_project", "active_repository", "active_artifact",
        "active_tool_session", "active_external_system", "active_travel_window",
        "active_device_context", "active_health_observation", "pending_action", "runtime_surface",
    }
    freshness = {"fresh", "aging", "stale", "unknown", "expired", "conflicted", "superseded"}
    require(isinstance(response, dict) and set(response) == {
        "included_claims", "excluded_claim_summaries", "prompt_content", "trace",
        "selection_contract", "persona_selection_ref",
    })
    require(response["selection_contract"] == "strict_turn"
            and response["persona_selection_ref"] == scope["persona_selection_ref"])
    trace = response["trace"]
    require(isinstance(trace, dict) and set(trace) == {
        "active_persona_id", "allowed_domains", "included_claim_count", "excluded_claim_count",
        "stale_count", "aging_count", "expired_count", "conflicted_count", "confirmation_required",
    })
    require(trace["active_persona_id"] == scope["active_persona_id"])
    allowed = trace["allowed_domains"]
    require(isinstance(allowed, list) and len(allowed) <= 16
            and all(isinstance(d, str) and d in domains for d in allowed)
            and len(allowed) == len(set(allowed)))
    require(not scope.get("requested_domains") or set(allowed) <= set(scope["requested_domains"]))
    included, excluded = response["included_claims"], response["excluded_claim_summaries"]
    require(isinstance(included, list) and isinstance(excluded, list)
            and len(included) <= 128 and len(excluded) <= 256)
    seen, lines = set(), []
    for claims, selected in ((included, True), (excluded, False)):
        for claim in claims:
            require(isinstance(claim, dict))
            for key, bound in (("world_state_claim_id", 120), ("entity_id", 120),
                               ("domain", 64), ("attribute", 64)):
                require(_bounded_runtime_identifier(claim.get(key)) and len(claim[key]) <= bound)
            require(claim["world_state_claim_id"] not in seen)
            seen.add(claim["world_state_claim_id"])
            require(claim.get("freshness_state") in freshness
                    and claim.get("effective_freshness_state") in freshness
                    and claim.get("sensitivity") in {"low", "medium", "high", "restricted"})
            conflicts = claim.get("conflict_claim_ids")
            require(isinstance(conflicts, list) and len(conflicts) <= 16
                    and all(_bounded_runtime_identifier(item) for item in conflicts)
                    and len(set(conflicts)) == len(conflicts))
            superseded = claim.get("superseded_by_claim_id")
            require(superseded is None or _bounded_runtime_identifier(superseded))
            if not selected:
                require(_bounded_runtime_identifier(claim.get("reason")))
                continue
            require(claim.get("owner_id") == scope["owner_id"] and claim["domain"] in allowed
                    and not conflicts and superseded is None
                    and claim["freshness_state"] not in {"expired", "conflicted", "superseded"}
                    and claim["effective_freshness_state"] in {"fresh", "aging", "stale", "unknown"}
                    )
            require(_bounded_runtime_identifier(claim.get("value_digest"))
                    and _bounded_runtime_identifier(claim.get("entity_type"))
                    and isinstance(claim.get("source_ref"), str)
                    and 0 < len(claim["source_ref"]) <= 240
                    and type(claim.get("confidence")) in {float, int}
                    and math.isfinite(claim["confidence"]) and 0 <= claim["confidence"] <= 1)
            require(len(claim["entity_type"]) <= 80 and claim.get("source_type") in {
                "user_report", "tool_output", "integration_event", "sensor_update",
                "repository_inspection", "calendar_event", "automation_workflow",
                "model_inference", "artifact_metadata", "runtime_update",
            } and claim.get("state_authority") in {
                "observed_user_report", "verified_tool_output", "trusted_integration_event",
                "derived_from_multiple_sources", "model_inferred", "unverified_assumption",
            })
            labels = claim.get("scope_labels")
            require(isinstance(labels, list) and len(labels) <= 12
                    and all(_bounded_runtime_identifier(label) and len(label) <= 64
                            for label in labels))
            require(type(claim.get("value_redacted")) is bool
                    and claim["value_redacted"] == (claim["sensitivity"] in {"high", "restricted"})
                    and "value_json" in claim
                    and (not claim["value_redacted"] or claim["value_json"] is None))
            require(claim.get("confirmation_policy") in {
                "none", "confirm_before_action", "confirm_before_high_impact_action",
                "reverify_before_use",
            })
            for key in ("observed_at", "created_at", "updated_at",
                        "last_verified_at", "expires_at"):
                value = claim.get(key)
                require((value is None and key in {"last_verified_at", "expires_at"})
                        or (isinstance(value, str) and len(value) <= 64))
                if value is not None:
                    try:
                        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
                    except ValueError as exc:
                        raise RuntimeError(invalid) from exc
                    require(parsed.tzinfo is not None)
                    if key == "expires_at":
                        require(parsed > datetime.now(parsed.tzinfo))
            suffix = claim["effective_freshness_state"]
            if suffix in {"aging", "stale"}:
                suffix += f"; last_known; confirmation_policy={claim['confirmation_policy']}"
            try:
                value = "[REDACTED]" if claim["value_redacted"] else json.dumps(
                    claim["value_json"], sort_keys=True, allow_nan=False,
                )
            except (ValueError, TypeError) as exc:
                raise RuntimeError(invalid) from exc
            require(len(value) <= 16000)
            lines.append(f"- {claim['domain']}/{claim['attribute']}: {value} ({suffix})")
    expected = "World state:\n" + "\n".join(lines) if lines else None
    require(response["prompt_content"] == expected and (expected is None or len(expected) <= 32000))
    counts = {
        "included_claim_count": len(included), "excluded_claim_count": len(excluded),
        **{f"{state}_count": sum(c["effective_freshness_state"] == state for c in claims)
           for state, claims in (("stale", included), ("aging", included),
                                 ("expired", excluded), ("conflicted", excluded))},
    }
    require(all(type(trace[key]) is int and trace[key] == value for key, value in counts.items()))
    require(type(trace["confirmation_required"]) is bool and trace["confirmation_required"] == any(
        claim["confirmation_policy"] != "none" for claim in included
    ))
    return response


def validate_strict_relationship_response(response, *, scope):
    """Validate the published consumer envelope, not a second relationship policy.

    CR does not echo request/session/turn/revision in this response. Those are
    bound by the strict request to committed CR selection/containment evidence.
    """
    invalid = "strict_relationship_response_invalid"
    if not isinstance(response, dict) or set(response) != {
        "selected_entities", "selected_relationships", "excluded_relationship_summaries",
        "prompt_content", "trace", "retrieval_scope_projection", "selection_contract",
        "persona_selection_ref",
    }:
        raise RuntimeError(invalid)
    if (response["selection_contract"] != "strict_turn"
            or response["persona_selection_ref"] != scope["persona_selection_ref"]):
        raise RuntimeError("strict_persona_context_mismatch")
    ref = response["persona_selection_ref"]
    if (not isinstance(ref, str) or len(ref) != 37 or not ref.startswith("psel_")
            or any(ch not in "0123456789abcdef" for ch in ref[5:])):
        raise RuntimeError(invalid)
    trace, projection = response["trace"], response["retrieval_scope_projection"]
    if not isinstance(trace, dict) or set(trace) != {
        "relationship_edges_used", "relationship_edges_excluded", "relationship_exclusion_reasons",
        "relationship_context_overlay_applied", "relationship_conflicts",
        "relationship_confirmation_required", "selected_relationship_count",
        "excluded_relationship_count", "active_persona_id", "allowed_relationship_scopes",
    }:
        raise RuntimeError(invalid)
    if (not _bounded_runtime_identifier(trace["active_persona_id"])
            or (scope.get("active_persona_id") is not None
                and trace["active_persona_id"] != scope["active_persona_id"])):
        raise RuntimeError("strict_persona_context_mismatch")

    def refs(value, limit=64):
        if (not isinstance(value, list) or len(value) > limit
                or any(not _bounded_runtime_identifier(item) for item in value)
                or len(value) != len(set(value))):
            raise RuntimeError(invalid)
        return set(value)

    used = refs(trace["relationship_edges_used"])
    excluded = refs(trace["relationship_edges_excluded"])
    refs(trace["relationship_conflicts"])
    allowed = refs(trace["allowed_relationship_scopes"], 16)
    reasons = trace["relationship_exclusion_reasons"]
    if (not isinstance(reasons, dict) or any(
        not _bounded_runtime_identifier(k) or not _bounded_runtime_identifier(v)
        for k, v in reasons.items()
    )):
        raise RuntimeError(invalid)
    prompt = response["prompt_content"]
    if prompt is not None and not isinstance(prompt, str):
        raise RuntimeError(invalid)
    if (type(trace["relationship_confirmation_required"]) is not bool
            or type(trace["relationship_context_overlay_applied"]) is not bool
            or trace["relationship_context_overlay_applied"] != bool(prompt)):
        raise RuntimeError(invalid)
    relationships = response["selected_relationships"]
    entities = response["selected_entities"]
    omitted = response["excluded_relationship_summaries"]
    if any(not isinstance(items, list) for items in (relationships, entities, omitted)):
        raise RuntimeError(invalid)
    for count, items in (("selected_relationship_count", relationships),
                         ("excluded_relationship_count", omitted)):
        if type(trace[count]) is not int or trace[count] != len(items):
            raise RuntimeError(invalid)
    selected_ids, selected_entities, selected_scopes = set(), set(), set()
    by_id = {}
    for edge in relationships:
        if not isinstance(edge, dict) or edge.get("owner_id") != scope["owner_id"]:
            raise RuntimeError(invalid)
        for key in (
            "relationship_id", "subject_entity_id", "object_entity_id", "relationship_scope",
        ):
            if not _bounded_runtime_identifier(edge.get(key)):
                raise RuntimeError(invalid)
        if (edge["relationship_id"] in selected_ids or edge["relationship_scope"] not in allowed
                or not _bounded_runtime_identifier(edge.get("relationship_type"))
                or not _bounded_runtime_identifier(edge.get("status"))
                or not _bounded_runtime_identifier(edge.get("mentionability"))
                or type(edge.get("confidence")) not in {float, int}
                or not math.isfinite(edge["confidence"])):
            raise RuntimeError(invalid)
        selected_ids.add(edge["relationship_id"])
        by_id[edge["relationship_id"]] = edge
        selected_entities.update((edge["subject_entity_id"], edge["object_entity_id"]))
        selected_scopes.add(edge["relationship_scope"])
    if selected_ids != used or used & excluded:
        raise RuntimeError(invalid)
    entity_ids = []
    for entity in entities:
        if not isinstance(entity, dict) or entity.get("owner_id") != scope["owner_id"]:
            raise RuntimeError(invalid)
        entity_ids.append(entity.get("entity_id"))
    if not refs(entity_ids, 128) <= selected_entities:
        raise RuntimeError(invalid)
    excluded_ids = []
    for edge in omitted:
        if not isinstance(edge, dict):
            raise RuntimeError(invalid)
        excluded_ids.append(edge.get("relationship_id"))
    if refs(excluded_ids) != excluded:
        raise RuntimeError(invalid)
    if not isinstance(projection, dict) or set(projection) != {
        "applied", "relationship_ids", "entity_ids", "relationship_scopes", "reason_codes",
    } or type(projection["applied"]) is not bool:
        raise RuntimeError(invalid)
    ids = refs(projection["relationship_ids"])
    entity_refs = refs(projection["entity_ids"])
    scopes = refs(projection["relationship_scopes"], 16)
    refs(projection["reason_codes"], 8)
    if (not ids <= used or not entity_refs <= selected_entities or not scopes <= selected_scopes
            or (scope.get("requested_scopes")
                and not selected_scopes <= set(scope["requested_scopes"]))
            or (projection["applied"] and (not ids or not entity_refs or not scopes))
            or (not projection["applied"] and (ids or entity_refs or scopes))
            or (not relationships and prompt)):
        raise RuntimeError(invalid)
    projected = [by_id[key] for key in ids]
    if entity_refs != {edge[key] for edge in projected
                       for key in ("subject_entity_id", "object_entity_id")} or (
        scopes != {edge["relationship_scope"] for edge in projected}
    ):
        raise RuntimeError(invalid)
    return response


def validate_strict_capability_response(response, *, scope, selection=None, discovery=False):
    if (
        not isinstance(response, dict)
        or set(response)
        != {
            "request_id",
            "owner_id",
            "conversation_id",
            "surface",
            "active_persona_id",
            "result",
            "selection_contract",
            "persona_selection_ref",
        }
        or response.get("selection_contract") != "strict_turn"
    ):
        raise RuntimeError("strict_capability_response_invalid")
    if any(
        response.get(key) != scope[key]
        for key in (
            "request_id",
            "owner_id",
            "conversation_id",
            "surface",
            "active_persona_id",
            "persona_selection_ref",
        )
    ):
        raise RuntimeError("strict_persona_context_mismatch")
    result = response["result"]
    if not isinstance(result, dict) or result.get("action_taken") is not False:
        raise RuntimeError("strict_capability_response_invalid")
    if discovery:
        if set(result) != {
            "registry_available",
            "action_taken",
            "allowed_examples",
            "blocked_examples",
        }:
            raise RuntimeError("strict_capability_response_invalid")
        if (
            result["registry_available"] is False
            and result["allowed_examples"] == []
            and result["blocked_examples"] == []
        ):
            raise RuntimeError("strict_capability_registry_unavailable")
        if result["registry_available"] is not True or result["blocked_examples"] != []:
            raise RuntimeError("strict_capability_response_invalid")
        examples = result["allowed_examples"]
        if not isinstance(examples, list) or len(examples) > 16:
            raise RuntimeError("strict_capability_response_invalid")
    else:
        if set(result) != {"capability_matched", "action_taken", "reason_codes", "capability"}:
            raise RuntimeError("strict_capability_response_invalid")
        if type(result["capability_matched"]) is not bool:
            raise RuntimeError("strict_capability_response_invalid")
        reasons = result["reason_codes"]
        if (
            reasons == ["registry_unavailable"]
            and result["capability_matched"] is False
            and result["capability"] is None
        ):
            raise RuntimeError("strict_capability_registry_unavailable")
        expected = (
            {"matched"}
            if result["capability_matched"]
            else {
                "no_registered_capability",
                "surface_not_allowed",
                "persona_not_allowed",
                "raw_capability_name_ignored",
            }
        )
        if (
            not isinstance(reasons, list)
            or len(reasons) != 1
            or type(reasons[0]) is not str
            or reasons[0] not in expected
        ):
            raise RuntimeError("strict_capability_response_invalid")
        examples = [result["capability"]] if result["capability_matched"] else []
        if not result["capability_matched"] and result["capability"] is not None:
            raise RuntimeError("strict_capability_response_invalid")
    ids = []
    for example in examples:
        common = {"capability_id", "display_name", "description", "operation_kind", "risk_level"}
        extra = (
            {"reason_codes"}
            if discovery
            else {
                "domain",
                "requires_confirmation",
                "allowed_surfaces",
                "allowed_personas",
                "reversible",
                "dry_run_supported",
                "verification_supported",
                "audit_required",
            }
        )
        if not isinstance(example, dict) or set(example) != common | extra:
            raise RuntimeError("strict_capability_response_invalid")
        if (
            any(
                not _bounded_runtime_identifier(example[key])
                for key in (
                    "capability_id",
                    "display_name",
                    "operation_kind",
                    "risk_level",
                )
            )
            or not isinstance(example["description"], str)
            or len(example["description"]) > 300
        ):
            raise RuntimeError("strict_capability_response_invalid")
        if example["operation_kind"] not in {
            "read_only",
            "draft_or_prepare",
            "state_change",
            "restart",
            "notification",
            "blocked_external_action",
        }:
            raise RuntimeError("strict_capability_response_invalid")
        if discovery:
            if example["reason_codes"] != ["matched"]:
                raise RuntimeError("strict_capability_response_invalid")
        else:
            if not _bounded_runtime_identifier(example["domain"]):
                raise RuntimeError("strict_capability_response_invalid")
            if any(
                type(example[key]) is not bool
                for key in (
                    "requires_confirmation",
                    "reversible",
                    "dry_run_supported",
                    "verification_supported",
                    "audit_required",
                )
            ):
                raise RuntimeError("strict_capability_response_invalid")
            for key in ("allowed_surfaces", "allowed_personas"):
                if (
                    not isinstance(example[key], list)
                    or len(example[key]) > 16
                    or any(not _bounded_runtime_identifier(item) for item in example[key])
                ):
                    raise RuntimeError("strict_capability_response_invalid")
            surface = (
                "unknown"
                if selection is not None
                and selection["selection_source"] == "conservative_fallback"
                else scope["surface"]
            )
            if scope["active_persona_id"] not in example["allowed_personas"] or (
                surface not in example["allowed_surfaces"]
            ):
                raise RuntimeError("strict_capability_response_invalid")
        ids.append(example["capability_id"])
    if len(ids) != len(set(ids)):
        raise RuntimeError("strict_capability_response_invalid")
    return result


def _strict_persona_request_fields(
    mode,
    *,
    runtime_session_id,
    runtime_turn_id,
    persona_selection_ref=None,
    expected_thread_revision=None,
    selection_required=False,
):
    if mode == "legacy":
        if persona_selection_ref is not None:
            raise ValueError("strict_persona_mode_required")
        return {}
    if (
        mode != "strict"
        or not _bounded_runtime_identifier(runtime_session_id)
        or not _bounded_runtime_identifier(runtime_turn_id)
        or (selection_required and not _bounded_runtime_identifier(persona_selection_ref))
        or (
            expected_thread_revision is not None
            and (type(expected_thread_revision) is not int or expected_thread_revision < 0)
        )
    ):
        raise ValueError("strict_persona_binding_required")
    result = {
        "persona_selection_mode": "strict",
        "runtime_session_id": runtime_session_id,
        "runtime_turn_id": runtime_turn_id,
    }
    if persona_selection_ref is not None:
        result["persona_selection_ref"] = persona_selection_ref
    if expected_thread_revision is not None:
        result["expected_thread_revision"] = expected_thread_revision
    return result


def validate_pause_completion_response(
    response: Any, *, request_id: str, runtime_session_id: str, runtime_turn_id: str,
    owner_id: str | None = None, conversation_id: str | None = None,
    surface: str | None = None,
) -> None:
    """A committed pause is distinct from a successful HTTP response."""
    if not isinstance(response, dict):
        raise RuntimeError("pause_completion_response_invalid")
    session, turn, event = (response.get(key) for key in (
        "runtime_session", "runtime_turn", "event",
    ))
    if not all(isinstance(value, dict) for value in (session, turn, event)):
        raise RuntimeError("pause_completion_response_invalid")
    for key in ("owner_id", "conversation_id", "surface"):
        value = session.get(key)
        if not isinstance(value, str) or not value.strip() or len(value) > 120:
            raise RuntimeError("pause_completion_response_invalid")
    try:
        completed_at = datetime.fromisoformat(turn["completed_at"].replace("Z", "+00:00"))
        if completed_at.tzinfo is None or completed_at.utcoffset() is None:
            raise ValueError
    except (KeyError, TypeError, ValueError, AttributeError):
        raise RuntimeError("pause_completion_response_invalid") from None
    scope = {"runtime_session_id": runtime_session_id, "status": "paused"}
    for key, value in (("owner_id", owner_id), ("conversation_id", conversation_id),
                       ("surface", surface)):
        if value is not None:
            scope[key] = value
    expected_turn = {"runtime_session_id": runtime_session_id,
                     "runtime_turn_id": runtime_turn_id, "turn_status": "completed"}
    expected_event = {"runtime_session_id": runtime_session_id,
                      "runtime_turn_id": runtime_turn_id, "event_type": "turn_completed"}
    payload = event.get("event_payload_json")
    if (any(session.get(key) != value for key, value in scope.items())
            or any(turn.get(key) != value for key, value in expected_turn.items())
            or any(event.get(key) != value for key, value in expected_event.items())
            or not isinstance(payload, dict)
            or payload.get("request_id") != request_id
            or payload.get("session_transition") != "pause"
            or payload.get("turn_status") != "completed"
            or payload.get("continuation_state") != turn.get("continuation_state")
            or not isinstance(turn.get("completed_at"), str) or not turn["completed_at"]
            or session.get("closed_at") is not None):
        raise RuntimeError("pause_completion_context_mismatch")


_ExposureIdentifier = Annotated[str, Field(min_length=1, max_length=120)]
_ExposureLabel = Annotated[str, Field(min_length=1, max_length=64)]
_ExposureDigest = Annotated[str, Field(pattern=r"^sha256:[a-f0-9]{64}$")]


class _ExposureWireModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class _ExposureRelationshipRequirement(_ExposureWireModel):
    relationship_scope: _ExposureLabel | None = None
    relationship_type: _ExposureLabel | None = None
    selector_ref: _ExposureIdentifier | None = None
    authorization_required: bool = False


class _ExposureWorldRequirement(_ExposureWireModel):
    domain: _ExposureLabel | None = None
    attribute: _ExposureLabel | None = None
    entity_id: _ExposureIdentifier | None = None
    selector_ref: _ExposureIdentifier | None = None
    min_authority: Literal[
        "observed_user_report", "verified_tool_output", "trusted_integration_event",
        "derived_from_multiple_sources", "model_inferred", "unverified_assumption",
    ] | None = None
    min_confidence: float | None = Field(default=None, ge=0, le=1, allow_inf_nan=False)
    max_freshness_state: Literal[
        "fresh", "aging", "stale", "expired", "unknown", "superseded", "conflicted",
    ] | None = None
    revalidator_id: _ExposureIdentifier | None = None


class _ExposureScope(_ExposureWireModel):
    request_id: _ExposureIdentifier
    owner_id: _ExposureIdentifier
    conversation_id: _ExposureIdentifier
    surface: _ExposureLabel
    runtime_session_id: _ExposureIdentifier
    runtime_turn_id: _ExposureIdentifier

    @field_validator("request_id", "owner_id", "conversation_id", "surface",
                     "runtime_session_id", "runtime_turn_id")
    @classmethod
    def exact_identifier(cls, value: str) -> str:
        if value != value.strip():
            raise ValueError("capability_exposure_binding_invalid")
        return value


class _ExposureCandidate(_ExposureScope):
    active_persona_id: _ExposureIdentifier
    authorization_phase: Literal["exposure"]
    capability_id: _ExposureIdentifier
    capability_domain: _ExposureLabel
    operation_class: Literal["read", "draft", "external_write", "destructive", "high_impact"]
    argument_digest: None = None
    supported_surfaces: list[_ExposureLabel] = Field(default_factory=list, max_length=16)
    relationship_requirements: list[_ExposureRelationshipRequirement] = Field(
        default_factory=list, max_length=16,
    )
    selected_relationship_ids: list[_ExposureIdentifier] = Field(
        default_factory=list, max_length=64,
    )
    world_state_requirements: list[_ExposureWorldRequirement] = Field(
        default_factory=list, max_length=16,
    )
    selected_world_state_claim_ids: list[_ExposureIdentifier] = Field(
        default_factory=list, max_length=64,
    )
    confirmation_challenge_ref: None = None
    persona_selection_mode: Literal["legacy", "strict"] = "legacy"
    persona_selection_ref: Annotated[str, Field(pattern=r"^psel_[0-9a-f]{32}$")] | None = None
    expected_thread_revision: int | None = Field(default=None, ge=0)

    @model_validator(mode="after")
    def selection_binding(self):
        if (self.persona_selection_mode == "strict") != (self.persona_selection_ref is not None):
            raise ValueError("capability_exposure_selection_invalid")
        if self.capability_id != self.capability_id.strip():
            raise ValueError("capability_exposure_binding_invalid")
        return self


class _ExposureRevalidationSelector(_ExposureWireModel):
    world_state_claim_ids: list[_ExposureIdentifier] = Field(max_length=64)
    revalidator_id: _ExposureIdentifier


class _ExposureResult(_ExposureWireModel):
    phase: Literal["exposure"]
    allowed: bool
    decision_code: Literal[
        "allowed", "authorization_denied", "confirmation_required", "revalidation_required",
    ]
    reason_codes: list[Literal[
        "strict_consequential_action_unavailable", "strict_confirmation_unavailable", "allowed",
        "registered_capability_domain_mismatch", "registered_operation_class_mismatch",
        "registered_supported_surfaces_mismatch", "registered_surface_not_allowed",
        "registered_persona_not_allowed", "runtime_session_mismatch", "runtime_turn_mismatch",
        "unknown_persona", "unknown_surface", "persona_mismatch", "surface_mismatch",
        "capability_domain_denied", "surface_unsupported", "argument_digest_required",
        "argument_digest_mismatch", "relationship_required", "relationship_not_selected",
        "relationship_not_authorized", "world_state_required", "world_state_not_selected",
        "world_state_not_authorized", "world_state_revalidation_required",
        "world_state_revalidator_required", "world_state_revalidator_not_configured",
        "world_state_revalidator_not_authorized", "world_state_revalidation_inadequate",
        "world_state_revalidator_conflict", "confirmation_required", "originating_turn_required",
        "confirmation_turn_not_current", "dispatch_turn_required", "challenge_missing",
        "challenge_expired", "challenge_mismatch", "challenge_turn_mismatch", "challenge_rejected",
        "challenge_consumed", "challenge_not_confirmed",
    ]] = Field(min_length=1, max_length=16)
    confirmation_state: Literal["not_required", "required"]
    challenge_ref: None
    challenge_expires_at: None
    revalidation_required: bool
    revalidation_selector: _ExposureRevalidationSelector | None
    relationship_ids_used: list[_ExposureIdentifier] = Field(max_length=64)
    world_state_claim_ids_used: list[_ExposureIdentifier] = Field(max_length=64)

    @model_validator(mode="after")
    def consistent_decision(self):
        if (self.allowed != (self.decision_code == "allowed")
                or (self.allowed and (self.reason_codes != ["allowed"]
                                     or self.revalidation_required))
                or (not self.allowed and "allowed" in self.reason_codes)
                or self.revalidation_required != (self.revalidation_selector is not None)
                or self.revalidation_required != (self.decision_code == "revalidation_required")):
            raise ValueError("capability_exposure_result_invalid")
        return self


class _ExposureAuthorization(_ExposureWireModel):
    request_id: _ExposureIdentifier
    owner_id: _ExposureIdentifier
    conversation_id: _ExposureIdentifier
    runtime_session_id: _ExposureIdentifier
    runtime_turn_id: _ExposureIdentifier
    capability_id: _ExposureIdentifier
    result: _ExposureResult
    selection_contract: Literal["legacy_unbound", "strict_turn"]
    persona_selection_ref: Annotated[str, Field(pattern=r"^psel_[0-9a-f]{32}$")] | None


class _ExposureDecision(_ExposureWireModel):
    input_digest: _ExposureDigest
    event_ref: _ExposureIdentifier
    authorization: _ExposureAuthorization


class _ExposureBatchResponse(_ExposureScope):
    schema_version: Literal["capability-exposure-batch.v1"]
    producer: Literal["/v1/capabilities/authorize"]
    policy_version: Literal["capability-authorization.v1"]
    thread_revision: int = Field(ge=0)
    context_digest: _ExposureDigest
    decisions: list[_ExposureDecision] = Field(min_length=1, max_length=16)


def validate_capability_exposure_batch(
    response: Any, *, candidates: list[dict[str, Any]],
) -> dict[str, Any]:
    """Validate every association before the caller may publish any descriptor."""
    requests = [_ExposureCandidate.model_validate(item) for item in candidates]
    if not 1 <= len(requests) <= 16:
        raise ValueError("capability_exposure_batch_size_invalid")
    first = requests[0]
    shared_fields = (*_ExposureScope.model_fields, "active_persona_id", "persona_selection_mode",
                     "persona_selection_ref", "expected_thread_revision")
    if (len({item.capability_id for item in requests}) != len(requests)
            or any(getattr(item, key) != getattr(first, key)
                   for item in requests for key in shared_fields)):
        raise ValueError("capability_exposure_context_mismatch")
    result = _ExposureBatchResponse.model_validate(response)
    if (any(getattr(result, key) != getattr(first, key) for key in _ExposureScope.model_fields)
            or (first.expected_thread_revision is not None
                and result.thread_revision != first.expected_thread_revision)
            or len(result.decisions) != len(requests)
            or len({item.event_ref for item in result.decisions}) != len(requests)):
        raise ValueError("capability_exposure_context_mismatch")
    for request, decision in zip(requests, result.decisions):
        material = json.dumps(request.model_dump(), sort_keys=True, separators=(",", ":"),
                              ensure_ascii=True)
        authorization = decision.authorization
        if (decision.input_digest != "sha256:" + sha256(material.encode()).hexdigest()
                or any(getattr(authorization, key) != getattr(request, key) for key in (
                    "request_id", "owner_id", "conversation_id", "runtime_session_id",
                    "runtime_turn_id", "capability_id", "persona_selection_ref",
                ))
                or authorization.selection_contract != (
                    "strict_turn" if request.persona_selection_mode == "strict"
                    else "legacy_unbound"
                )):
            raise ValueError("capability_exposure_decision_mismatch")
    return result.model_dump()


class RuntimeClient:
    async def publish_surface_presence(self, **binding: Any) -> dict[str, Any]:
        from models import PresenceProjection

        response = await self._post("/v1/runtime/surface-presence/publish", json=binding)
        if (not isinstance(response, dict) or set(response) != {"binding", "event"}
                or response["binding"] != binding):
            raise RuntimeError("surface_presence_publication_invalid")
        event = PresenceProjection.model_validate(response["event"])
        if event.state != binding.get("state") or not event.cursor.startswith("pe_"):
            raise RuntimeError("surface_presence_publication_invalid")
        return response

    async def read_surface_presence(
        self, *, owner_id: str, conversation_id: str, surface: str, after: str | None = None,
    ):
        from models import PresenceRuntimeBatch

        try:
            response = await self._post("/v1/runtime/surface-presence/read", json={
                "owner_id": owner_id, "conversation_id": conversation_id, "surface": surface,
                "after": after, "limit": 50,
            })
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 400:
                raise ValueError("presence_cursor_invalid") from None
            raise
        result = PresenceRuntimeBatch.model_validate(response)
        if (result.owner_id != owner_id or result.conversation_id != conversation_id
                or result.surface != surface
                or len({e.cursor for e in result.events}) != len(result.events)
                or (result.events and result.cursor != result.events[-1].cursor)
                or (after is not None and not result.events and result.cursor != after)
                or any(e.cursor == after for e in result.events)
                or (result.has_more and not result.events)):
            raise RuntimeError("surface_presence_read_invalid")
        return result

    def __init__(
        self,
        base_url: str,
        api_key: str | None,
        timeout_ms: int = 30000,
        *,
        max_connections: int = 20,
        max_keepalive_connections: int = 10,
        keepalive_expiry: float = 5.0,
        client_factory: Callable[..., httpx.AsyncClient] | None = None,
    ) -> None:
        if isinstance(max_connections, bool) or not isinstance(max_connections, int):
            raise ValueError("runtime_client_max_connections_invalid")
        if max_connections <= 0:
            raise ValueError("runtime_client_max_connections_invalid")
        if (
            isinstance(max_keepalive_connections, bool)
            or not isinstance(max_keepalive_connections, int)
            or max_keepalive_connections < 0
            or max_keepalive_connections > max_connections
        ):
            raise ValueError("runtime_client_max_keepalive_connections_invalid")
        if (
            isinstance(keepalive_expiry, bool)
            or not isinstance(keepalive_expiry, (int, float))
            or keepalive_expiry <= 0
        ):
            raise ValueError("runtime_client_keepalive_expiry_invalid")
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.timeout = timeout_ms / 1000
        self.max_connections = max_connections
        self.max_keepalive_connections = max_keepalive_connections
        self.keepalive_expiry = float(keepalive_expiry)
        self.last_companion_compile_endpoint: str | None = None
        self._client_factory = client_factory or httpx.AsyncClient
        self._client: httpx.AsyncClient | None = None
        self._lifecycle_lock = asyncio.Lock()
        self._started = False
        self._closed = False

    def _new_client(self) -> httpx.AsyncClient:
        headers = {"X-API-Key": self.api_key} if self.api_key else None
        return self._client_factory(
            base_url=self.base_url,
            headers=headers,
            timeout=self.timeout,
            limits=httpx.Limits(
                max_connections=self.max_connections,
                max_keepalive_connections=self.max_keepalive_connections,
                keepalive_expiry=self.keepalive_expiry,
            ),
        )

    async def open(self) -> None:
        async with self._lifecycle_lock:
            if self._closed:
                raise RuntimeError("runtime_client_closed")
            if self._started:
                return
            if self._client is None:
                self._client = self._new_client()
            self._started = True

    async def close(self) -> None:
        client: httpx.AsyncClient | None = None
        async with self._lifecycle_lock:
            if self._closed:
                return
            self._closed = True
            client = self._client
            self._client = None
        if client is not None:
            await client.aclose()

    async def _client_for_request(self) -> httpx.AsyncClient:
        async with self._lifecycle_lock:
            if self._closed:
                raise RuntimeError("runtime_client_closed")
            if not self._started:
                raise RuntimeError("runtime_client_not_started")
            if self._client is None:
                self._client = self._new_client()
            return self._client

    async def _invalidate_client(self, failed_client: httpx.AsyncClient) -> None:
        should_close = False
        async with self._lifecycle_lock:
            if self._client is failed_client:
                self._client = None
                should_close = True
        if should_close:
            await failed_client.aclose()

    @observe_dependency("runtime", method="POST")
    async def _post(self, path: str, *, json: dict[str, Any]) -> dict[str, Any]:
        client = await self._client_for_request()
        try:
            resp = await client.post(path, json=json)
            resp.raise_for_status()
            if path == "/v2/runtime/evidence-terminal/evaluate":
                def unique_members(pairs):
                    result = {}
                    for key, value in pairs:
                        if key in result:
                            raise ValueError("evidence_terminal_duplicate_member")
                        result[key] = value
                    return result

                return resp.json(object_pairs_hook=unique_members)
            return resp.json()
        except httpx.PoolTimeout:
            # Waiting for capacity does not make the shared transport unhealthy.
            raise
        except httpx.TransportError:
            try:
                await self._invalidate_client(client)
            except Exception:
                pass
            raise

    async def mcp_proposal(self, **request: Any) -> dict[str, Any]:
        # Private owner-scoped state: callers must never copy this response to traces.
        return await self._post("/v1/capabilities/mcp-proposals", json=request)

    async def reconcile_interrupted_turns(self, request_id: str) -> dict[str, int]:
        response = await self._post(
            "/v1/runtime/turns/reconcile-interrupted", json={"request_id": request_id},
        )
        if (
            not isinstance(response, dict)
            or set(response) != {"interrupted_count"}
            or type(response["interrupted_count"]) is not int
            or response["interrupted_count"] < 0
        ):
            raise RuntimeError("runtime_reconciliation_response_invalid")
        return response

    async def overlay(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        surface: str,
    ) -> dict[str, Any]:
        return await self._post(
            "/v1/runtime/overlay",
            json={
                "request_id": request_id,
                "owner_id": owner_id,
                "conversation_id": conversation_id,
                "surface": surface,
            },
        )

    async def evaluate_claim_calibration(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        surface: str,
        runtime_session_id: str,
        runtime_turn_id: str,
        claim_anchor: str,
        evidence_references: list[dict[str, Any]],
    ) -> dict[str, Any]:
        scope = {
            "request_id": request_id,
            "owner_id": owner_id,
            "conversation_id": conversation_id,
            "surface": surface,
            "runtime_session_id": runtime_session_id,
            "runtime_turn_id": runtime_turn_id,
        }
        response = await self._post(
            "/v1/runtime/claim-calibration/evaluate",
            json={
                **scope,
                "claim_anchor": claim_anchor,
                "evidence_references": evidence_references,
            },
        )
        if not isinstance(response, dict) or any(
            response.get(field) != value for field, value in scope.items()
        ):
            raise RuntimeError("claim_calibration_response_invalid")
        return response

    async def evaluate_claim_support(
        self,
        *,
        request_id: str,
        authority_context: dict[str, Any],
        proposal: dict[str, Any],
    ) -> dict[str, Any]:
        response = await self._post(
            "/v1/runtime/claim-support/evaluate",
            json={
                "request_id": request_id,
                "authority_context": authority_context,
                "proposal": proposal,
            },
        )
        try:
            validated = _ClaimSupportResponse.model_validate(response)
        except Exception as exc:
            raise RuntimeError("claim_support_response_invalid") from exc
        expected_scope = {
            "request_id": request_id,
            "owner_id": authority_context.get("owner_id"),
            "conversation_id": authority_context.get("conversation_id"),
            "surface": authority_context.get("surface"),
            "runtime_session_id": authority_context.get("runtime_session_id"),
            "runtime_turn_id": authority_context.get("runtime_turn_id"),
        }
        payload = validated.model_dump(mode="json")
        if any(payload.get(field) != value for field, value in expected_scope.items()):
            raise RuntimeError("claim_support_response_invalid")
        return payload

    async def derive_evidence_shape(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        surface: str,
        runtime_session_id: str,
        runtime_turn_id: str,
        task_text: str,
        interaction_kind: str,
        task_context: dict[str, Any],
    ) -> dict[str, Any]:
        scope = {
            "request_id": request_id,
            "owner_id": owner_id,
            "conversation_id": conversation_id,
            "surface": surface,
            "runtime_session_id": runtime_session_id,
            "runtime_turn_id": runtime_turn_id,
        }
        response = await self._post(
            "/v1/runtime/evidence-shapes/derive",
            json={
                **scope,
                "task_text": task_text,
                "interaction_kind": interaction_kind,
                "task_context": task_context,
            },
        )
        if not isinstance(response, dict) or any(
            response.get(field) != value for field, value in scope.items()
        ):
            raise RuntimeError("evidence_shape_response_invalid")
        return response

    async def compile_evidence_plan(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        surface: str,
        runtime_session_id: str,
        runtime_turn_id: str,
        question_anchor: str,
        task_shape: str,
        declared_scope: dict[str, Any],
        source_inventory: list[dict[str, Any]],
        aggregate_spec: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        scope = {
            "request_id": request_id,
            "owner_id": owner_id,
            "conversation_id": conversation_id,
            "surface": surface,
            "runtime_session_id": runtime_session_id,
            "runtime_turn_id": runtime_turn_id,
        }
        payload = {
            **scope,
            "question_anchor": question_anchor,
            "task_shape": task_shape,
            "declared_scope": declared_scope,
            "source_inventory": source_inventory,
        }
        if aggregate_spec is not None:
            payload["aggregate_spec"] = aggregate_spec
        response = await self._post(
            "/v1/runtime/evidence-plans/compile",
            json=payload,
        )
        if not isinstance(response, dict) or any(
            response.get(field) != value for field, value in scope.items()
        ):
            raise RuntimeError("evidence_plan_response_invalid")
        return response

    async def evaluate_evidence_sufficiency(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        surface: str,
        runtime_session_id: str,
        runtime_turn_id: str,
        evidence_plan_id: str,
        acquisition_manifest_id: str,
        task_shape: str,
        declared_requirements: list[dict[str, Any]],
        acquisition_facts: list[dict[str, Any]],
    ) -> dict[str, Any]:
        scope = {
            "request_id": request_id,
            "owner_id": owner_id,
            "conversation_id": conversation_id,
            "surface": surface,
            "runtime_session_id": runtime_session_id,
            "runtime_turn_id": runtime_turn_id,
        }
        response = await self._post(
            "/v1/runtime/evidence-sufficiency/evaluate",
            json={
                **scope,
                "evidence_plan_id": evidence_plan_id,
                "acquisition_manifest_id": acquisition_manifest_id,
                "task_shape": task_shape,
                "declared_requirements": declared_requirements,
                "acquisition_facts": acquisition_facts,
            },
        )
        expected = {
            **scope,
            "evidence_plan_id": evidence_plan_id,
            "acquisition_manifest_id": acquisition_manifest_id,
        }
        if not isinstance(response, dict) or any(
            response.get(field) != value for field, value in expected.items()
        ):
            raise RuntimeError("evidence_sufficiency_response_invalid")
        return response

    async def evaluate_evidence_terminal(
        self, *, request_id: str, owner_id: str, conversation_id: str, surface: str,
        runtime_session_id: str, runtime_turn_id: str, evidence_plan_id: str,
        acquisition_manifest_id: str, task_shape: str,
        declared_requirements: list[dict[str, Any]], acquisition_facts: list[dict[str, Any]],
        current_premise: dict[str, Any],
        proposed_acquisition_premise: dict[str, Any] | None = None,
        clarification_target: str | None = None,
    ) -> dict[str, Any]:
        from services.evidence_acquisition import (
            EvidenceTerminalRequest,
            validate_evidence_terminal_response,
        )

        try:
            request = EvidenceTerminalRequest.model_validate({
                "request_id": request_id, "owner_id": owner_id,
                "conversation_id": conversation_id, "surface": surface,
                "runtime_session_id": runtime_session_id, "runtime_turn_id": runtime_turn_id,
                "evidence_plan_id": evidence_plan_id,
                "acquisition_manifest_id": acquisition_manifest_id, "task_shape": task_shape,
                "declared_requirements": declared_requirements,
                "acquisition_facts": acquisition_facts,
                "current_premise": current_premise,
                "proposed_acquisition_premise": proposed_acquisition_premise,
                "clarification_target": clarification_target,
            }, strict=True)
        except Exception as exc:
            raise RuntimeError("evidence_terminal_request_invalid") from exc
        # No compatibility downgrade or retry: sufficiency may already be durable.
        response = await self._post(
            "/v2/runtime/evidence-terminal/evaluate", json=request.model_dump(mode="json"),
        )
        try:
            return validate_evidence_terminal_response(response, request).model_dump(mode="json")
        except Exception as exc:
            raise RuntimeError("evidence_terminal_response_invalid") from exc

    async def select_evidence_next_step(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        surface: str,
        runtime_session_id: str,
        runtime_turn_id: str,
        evaluation_id: str,
        evidence_plan_id: str,
        acquisition_manifest_id: str,
        evaluated_requirements: list[dict[str, Any]],
        current_premise: dict[str, Any],
        proposed_acquisition_premise: dict[str, Any] | None = None,
        clarification_target: str | None = None,
    ) -> dict[str, Any]:
        scope = {
            "request_id": request_id,
            "owner_id": owner_id,
            "conversation_id": conversation_id,
            "surface": surface,
            "runtime_session_id": runtime_session_id,
            "runtime_turn_id": runtime_turn_id,
        }
        payload: dict[str, Any] = {
            **scope,
            "evaluation_id": evaluation_id,
            "evidence_plan_id": evidence_plan_id,
            "acquisition_manifest_id": acquisition_manifest_id,
            "evaluated_requirements": evaluated_requirements,
            "current_premise": current_premise,
        }
        if proposed_acquisition_premise is not None:
            payload["proposed_acquisition_premise"] = proposed_acquisition_premise
        if clarification_target is not None:
            payload["clarification_target"] = clarification_target
        response = await self._post(
            "/v1/runtime/evidence-next-steps/select",
            json=payload,
        )
        expected = {
            **scope,
            "evaluation_id": evaluation_id,
            "evidence_plan_id": evidence_plan_id,
            "acquisition_manifest_id": acquisition_manifest_id,
        }
        result = response.get("result") if isinstance(response, dict) else None
        if (
            not isinstance(response, dict)
            or not isinstance(result, dict)
            or any(response.get(field) != value for field, value in scope.items())
            or any(result.get(field) != value for field, value in expected.items()
                if field not in scope)
        ):
            raise RuntimeError("evidence_next_step_response_invalid")
        return response

    async def resolve_session(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        surface: str,
        surface_session_id: str | None = None,
        active_mode: str | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "request_id": request_id,
            "owner_id": owner_id,
            "conversation_id": conversation_id,
            "surface": surface,
        }
        if surface_session_id is not None:
            payload["surface_session_id"] = surface_session_id
        if active_mode is not None:
            payload["active_mode"] = active_mode
        return await self._post("/v1/runtime/sessions/resolve", json=payload)

    async def start_turn_with_presence(self, **scope: Any) -> dict[str, Any]:
        # CO selects processing presentation; CR commits it with actual admission.
        # No public request field or modality hint can choose this state.
        return await self.start_turn(**scope, surface_presence_state="thinking")

    async def start_turn(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        surface: str,
        input_message_id: str | None = None,
        intent_class: str | None = None,
        expected_thread_revision: int | None = None,
        surface_presence_state: str | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "request_id": request_id,
            "owner_id": owner_id,
            "conversation_id": conversation_id,
            "surface": surface,
        }
        if input_message_id is not None:
            payload["input_message_id"] = input_message_id
        if intent_class is not None:
            payload["intent_class"] = intent_class
        if expected_thread_revision is not None:
            if (
                isinstance(expected_thread_revision, bool)
                or not isinstance(expected_thread_revision, int)
                or expected_thread_revision < 0
            ):
                raise ValueError("expected_thread_revision_invalid")
            payload["expected_thread_revision"] = expected_thread_revision
        if surface_presence_state is not None:
            if surface_presence_state != "thinking":
                raise ValueError("surface_presence_transition_invalid")
            payload["surface_presence_state"] = surface_presence_state
        response = await self._post("/v1/runtime/turns/start", json=payload)
        if not isinstance(response, dict):
            raise RuntimeError("runtime_turn_response_invalid")
        session = response.get("runtime_session")
        turn = response.get("runtime_turn")
        if not isinstance(session, dict) or not isinstance(turn, dict):
            raise RuntimeError("runtime_turn_response_invalid")

        runtime_session_id = session.get("runtime_session_id")
        runtime_turn_id = turn.get("runtime_turn_id")
        if not _bounded_runtime_identifier(runtime_session_id) or not _bounded_runtime_identifier(
            runtime_turn_id
        ):
            raise RuntimeError("runtime_turn_response_invalid")
        if (
            session.get("owner_id") != owner_id
            or session.get("conversation_id") != conversation_id
            or session.get("surface") != surface
            or turn.get("runtime_session_id") != runtime_session_id
            or not _optional_uuid_ids_equivalent(
                turn.get("input_message_id"), input_message_id
            )
        ):
            raise RuntimeError("runtime_turn_response_context_mismatch")
        if turn.get("turn_status") not in {"received", "retrieving", "responding"}:
            raise RuntimeError("runtime_turn_response_invalid")

        event = response.get("event")
        if event is not None:
            if not isinstance(event, dict):
                raise RuntimeError("runtime_turn_response_invalid")
            if (
                event.get("runtime_session_id") != runtime_session_id
                or event.get("runtime_turn_id") != runtime_turn_id
                or event.get("event_type") != "turn_started"
            ):
                raise RuntimeError("runtime_turn_response_context_mismatch")
        event_payload = event.get("event_payload_json") if isinstance(event, dict) else None
        if not isinstance(event_payload, dict) or "return_after_gap" not in event_payload:
            raise RuntimeError("runtime_return_snapshot_invalid")
        validate_return_snapshot(event_payload["return_after_gap"])
        return response

    async def resolve_thread(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
    ) -> dict[str, Any]:
        response = await self._post(
            "/v1/runtime/threads/resolve",
            json={
                "request_id": request_id,
                "owner_id": owner_id,
                "conversation_id": conversation_id,
            },
        )
        expected_fields = {
            "owner_id",
            "conversation_id",
            "state",
            "revision",
            "active_runtime_session_id",
            "active_runtime_turn_id",
            "active_surface",
            "participating_surfaces",
            "participating_session_count",
            "last_activity_at",
            "created_at",
            "updated_at",
        }
        if not isinstance(response, dict) or set(response) != expected_fields:
            raise RuntimeError("runtime_thread_response_invalid")
        if (
            response.get("owner_id") != owner_id
            or response.get("conversation_id") != conversation_id
        ):
            raise RuntimeError("runtime_thread_response_context_mismatch")
        state = response.get("state")
        revision = response.get("revision")
        surfaces = response.get("participating_surfaces")
        session_count = response.get("participating_session_count")
        optional_identifiers = (
            "active_runtime_session_id",
            "active_runtime_turn_id",
            "active_surface",
        )
        if (
            state not in {"idle", "active", "contended", "unavailable"}
            or isinstance(revision, bool)
            or not isinstance(revision, int)
            or revision < 0
            or not isinstance(surfaces, list)
            or len(surfaces) > 32
            or any(
                not isinstance(surface, str) or not surface or len(surface) > 64
                for surface in surfaces
            )
            or surfaces != sorted(set(surfaces))
            or isinstance(session_count, bool)
            or not isinstance(session_count, int)
            or session_count < len(surfaces)
            or len(surfaces) < 32
            and session_count != len(surfaces)
            or any(
                response.get(field) is not None
                and not _bounded_runtime_identifier(response.get(field))
                for field in optional_identifiers
            )
        ):
            raise RuntimeError("runtime_thread_response_invalid")
        active_values = [response.get(field) for field in optional_identifiers]
        if state == "idle" and any(value is not None for value in active_values):
            raise RuntimeError("runtime_thread_response_invalid")
        if state == "active" and any(value is None for value in active_values):
            raise RuntimeError("runtime_thread_response_invalid")
        try:
            for field in ("last_activity_at", "created_at", "updated_at"):
                _parse_aware_runtime_datetime(response.get(field))
        except RuntimeError:
            raise RuntimeError("runtime_thread_response_invalid") from None
        return response

    async def reserve_retirement(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        lifecycle_state: str,
        durable_updated_at: datetime,
        retirement_before: datetime,
    ) -> dict[str, Any]:
        _require_aware_runtime_datetime(durable_updated_at)
        _require_aware_runtime_datetime(retirement_before)
        if lifecycle_state not in {"open", "closed", "superseded"}:
            raise ValueError("retirement_lifecycle_state_invalid")
        response = await self._post(
            "/v1/runtime/retirements/reserve",
            json={
                "request_id": request_id,
                "owner_id": owner_id,
                "conversation_id": conversation_id,
                "lifecycle_state": lifecycle_state,
                "durable_updated_at": durable_updated_at.isoformat(),
                "retirement_before": retirement_before.isoformat(),
            },
        )
        if not isinstance(response, dict) or set(response) != {
            "schema_version",
            "request_id",
            "owner_id",
            "conversation_id",
            "result",
        }:
            raise RuntimeError("retirement_reservation_response_invalid")
        if (
            response.get("schema_version") != "runtime-retirement-reservation.v1"
            or response.get("request_id") != request_id
            or response.get("owner_id") != owner_id
            or response.get("conversation_id") != conversation_id
        ):
            raise RuntimeError("retirement_reservation_response_context_mismatch")
        result = response.get("result")
        if not isinstance(result, dict):
            raise RuntimeError("retirement_reservation_response_invalid")
        outcome = result.get("outcome")
        expected_result_fields = {"outcome", "reason_codes", "policy_version"}
        if outcome == "reserved":
            expected_result_fields.update(
                {
                    "reservation_id",
                    "reserved_thread_revision",
                    "reserved_durable_updated_at",
                }
            )
        if set(result) != expected_result_fields:
            raise RuntimeError("retirement_reservation_response_invalid")
        reasons = result.get("reason_codes")
        reason = reasons[0] if isinstance(reasons, list) and len(reasons) == 1 else None
        if (
            outcome not in {"reserved", "wait", "decline"}
            or reason not in _RETIREMENT_REASONS
            or result.get("policy_version") != "conversation-retirement-safety.v1"
        ):
            raise RuntimeError("retirement_reservation_response_invalid")
        reservation_id = result.get("reservation_id")
        revision = result.get("reserved_thread_revision")
        reserved_activity = result.get("reserved_durable_updated_at")
        if outcome == "reserved":
            if (
                reason not in _RETIREMENT_RESERVED_REASONS
                or not _bounded_runtime_identifier(reservation_id)
                or isinstance(revision, bool)
                or not isinstance(revision, int)
                or revision < 0
            ):
                raise RuntimeError("retirement_reservation_response_invalid")
            try:
                _parse_aware_runtime_datetime(reserved_activity)
            except RuntimeError:
                raise RuntimeError("retirement_reservation_response_invalid") from None
        elif (
            reservation_id is not None
            or revision is not None
            or reserved_activity is not None
            or reason in _RETIREMENT_RESERVED_REASONS
            or outcome == "wait"
            and reason != "runtime_thread_active"
            or outcome == "decline"
            and reason == "runtime_thread_active"
        ):
            raise RuntimeError("retirement_reservation_response_invalid")
        return response

    async def cancel_retirement(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        reservation_id: str,
        reserved_thread_revision: int,
    ) -> dict[str, Any]:
        return await self._retirement_mutation(
            operation="cancel",
            request_id=request_id,
            owner_id=owner_id,
            conversation_id=conversation_id,
            reservation_id=reservation_id,
            reserved_thread_revision=reserved_thread_revision,
        )

    async def finalize_retirement(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        reservation_id: str,
        reserved_thread_revision: int,
    ) -> dict[str, Any]:
        return await self._retirement_mutation(
            operation="finalize",
            request_id=request_id,
            owner_id=owner_id,
            conversation_id=conversation_id,
            reservation_id=reservation_id,
            reserved_thread_revision=reserved_thread_revision,
        )

    async def _retirement_mutation(
        self,
        *,
        operation: str,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        reservation_id: str,
        reserved_thread_revision: int,
    ) -> dict[str, Any]:
        if operation not in {"cancel", "finalize"}:
            raise ValueError("retirement_operation_invalid")
        if not _bounded_runtime_identifier(reservation_id):
            raise ValueError("retirement_reservation_id_invalid")
        if (
            isinstance(reserved_thread_revision, bool)
            or not isinstance(reserved_thread_revision, int)
            or reserved_thread_revision < 0
        ):
            raise ValueError("retirement_thread_revision_invalid")
        response = await self._post(
            f"/v1/runtime/retirements/{operation}",
            json={
                "request_id": request_id,
                "owner_id": owner_id,
                "conversation_id": conversation_id,
                "reservation_id": reservation_id,
                "reserved_thread_revision": reserved_thread_revision,
            },
        )
        common = {
            "request_id": request_id,
            "owner_id": owner_id,
            "conversation_id": conversation_id,
            "reservation_id": reservation_id,
        }
        if operation == "cancel":
            expected_fields = {
                "schema_version",
                *common,
                "thread_revision",
                "outcome",
            }
            if not isinstance(response, dict) or set(response) != expected_fields:
                raise RuntimeError("retirement_cancellation_response_invalid")
            if (
                response.get("schema_version") != "runtime-retirement-cancellation.v1"
                or response.get("outcome") != "cancelled"
                or response.get("thread_revision") != reserved_thread_revision
            ):
                raise RuntimeError("retirement_cancellation_response_invalid")
        else:
            expected_fields = {
                "schema_version",
                *common,
                "previous_thread_revision",
                "fenced_thread_revision",
                "outcome",
            }
            if not isinstance(response, dict) or set(response) != expected_fields:
                raise RuntimeError("retirement_finalization_response_invalid")
            if (
                response.get("schema_version") != "runtime-retirement-finalization.v1"
                or response.get("outcome") != "finalized"
                or response.get("previous_thread_revision")
                != reserved_thread_revision
                or response.get("fenced_thread_revision")
                != reserved_thread_revision + 1
            ):
                raise RuntimeError("retirement_finalization_response_invalid")
        if any(response.get(field) != value for field, value in common.items()):
            raise RuntimeError(f"retirement_{operation}_response_context_mismatch")
        return response

    async def select_continuation(
        self,
        *,
        request_id: str,
        owner_id: str,
        surface: str,
        candidate_set_complete: bool,
        stale_after_seconds: int,
        candidates: list[dict[str, Any]],
        surface_permission_status: str = "unconfigured",
        conversation_context_allowed: bool = False,
    ) -> dict[str, Any]:
        if (
            surface_permission_status not in {"configured", "unconfigured", "unavailable"}
            or type(conversation_context_allowed) is not bool
            or (surface_permission_status != "configured" and conversation_context_allowed)
        ):
            raise ValueError("continuation_selection_request_invalid")
        if type(candidate_set_complete) is not bool:
            raise ValueError("continuation_selection_request_invalid")
        if (
            isinstance(stale_after_seconds, bool)
            or not isinstance(stale_after_seconds, int)
            or not 60 <= stale_after_seconds <= 86400
            or len(candidates) > 8
        ):
            raise ValueError("continuation_selection_request_invalid")
        candidate_ids: set[str] = set()
        candidate_payloads: list[dict[str, Any]] = []
        for candidate in candidates:
            if not isinstance(candidate, dict) or set(candidate) != {
                "conversation_id",
                "lifecycle_state",
                "durable_updated_at",
            }:
                raise ValueError("continuation_selection_request_invalid")
            conversation_id = candidate.get("conversation_id")
            lifecycle_state = candidate.get("lifecycle_state")
            durable_updated_at = candidate.get("durable_updated_at")
            try:
                canonical_id = str(UUID(conversation_id))
                parsed_updated_at = datetime.fromisoformat(durable_updated_at)
            except (TypeError, ValueError, AttributeError):
                raise ValueError("continuation_selection_request_invalid") from None
            if (
                not _bounded_runtime_identifier(conversation_id)
                or conversation_id != canonical_id
                or lifecycle_state not in {"open", "closed", "superseded"}
                or not isinstance(durable_updated_at, str)
                or not durable_updated_at
                or parsed_updated_at.tzinfo is None
                or parsed_updated_at.utcoffset() is None
                or conversation_id in candidate_ids
            ):
                raise ValueError("continuation_selection_request_invalid")
            candidate_ids.add(conversation_id)
            candidate_payloads.append(dict(candidate))

        response = await self._post(
            "/v1/runtime/continuations/select",
            json={
                "request_id": request_id,
                "owner_id": owner_id,
                "surface": surface,
                "surface_permission_status": surface_permission_status,
                "conversation_context_allowed": conversation_context_allowed,
                "candidate_set_complete": candidate_set_complete,
                "stale_after_seconds": stale_after_seconds,
                "candidates": candidate_payloads,
            },
        )
        if not isinstance(response, dict) or set(response) != {
            "schema_version",
            "request_id",
            "owner_id",
            "surface",
            "result",
        }:
            raise RuntimeError("continuation_selection_response_invalid")
        if (
            response.get("schema_version") != "runtime-continuation-selection.v1"
            or response.get("request_id") != request_id
            or response.get("owner_id") != owner_id
            or response.get("surface") != surface
        ):
            raise RuntimeError("continuation_selection_response_context_mismatch")
        result = response.get("result")
        if not isinstance(result, dict) or set(result) != {
            "outcome",
            "timing_policy",
            "selected_conversation_id",
            "selected_thread_revision",
            "candidate_count",
            "eligible_candidate_count",
            "reason_codes",
            "policy_version",
        }:
            raise RuntimeError("continuation_selection_response_invalid")
        outcome = result.get("outcome")
        reason_codes = result.get("reason_codes")
        candidate_count = result.get("candidate_count")
        eligible_count = result.get("eligible_candidate_count")
        revision = result.get("selected_thread_revision")
        selected_id = result.get("selected_conversation_id")
        if (
            outcome not in _CONTINUATION_TIMING
            or result.get("timing_policy") != _CONTINUATION_TIMING[outcome]
            or result.get("policy_version") != "continuation-selection.v1"
            or isinstance(candidate_count, bool)
            or not isinstance(candidate_count, int)
            or candidate_count != len(candidates)
            or isinstance(eligible_count, bool)
            or not isinstance(eligible_count, int)
            or not 0 <= eligible_count <= candidate_count
            or not isinstance(reason_codes, list)
            or not 1 <= len(reason_codes) <= 8
            or any(
                not isinstance(reason, str) or reason not in _CONTINUATION_REASONS
                for reason in reason_codes
            )
            or len(reason_codes) != len(set(reason_codes))
        ):
            raise RuntimeError("continuation_selection_response_invalid")
        if not _continuation_outcome_is_coherent(
            outcome=outcome,
            candidate_count=candidate_count,
            eligible_count=eligible_count,
            reason_codes=reason_codes,
        ):
            raise RuntimeError("continuation_selection_response_invalid")
        if outcome == "resume":
            if (
                selected_id not in candidate_ids
                or isinstance(revision, bool)
                or not isinstance(revision, int)
                or revision < 0
            ):
                raise RuntimeError("continuation_selection_response_context_mismatch")
        elif selected_id is not None or revision is not None:
            raise RuntimeError("continuation_selection_response_context_mismatch")
        return response

    async def update_turn(
        self,
        *,
        request_id: str,
        runtime_session_id: str,
        runtime_turn_id: str,
        turn_status: str,
    ) -> dict[str, Any]:
        return await self._post(
            "/v1/runtime/turns/update",
            json={
                "request_id": request_id,
                "runtime_session_id": runtime_session_id,
                "runtime_turn_id": runtime_turn_id,
                "turn_status": turn_status,
            },
        )

    async def complete_turn(
        self,
        *,
        request_id: str,
        runtime_session_id: str,
        runtime_turn_id: str,
        turn_status: str,
        continuation_state: str | None = None,
        session_transition: str | None = None,
        assistant_message_id: str | None = None,
        response_continuation_state: str | None = None,
    ) -> dict[str, Any]:
        if response_continuation_state is not None and (
            response_continuation_state not in ("abbreviated", "expandable")
            or turn_status != "completed"
            or not canonical_assistant_message_id(assistant_message_id)
        ):
            raise ValueError("response_continuation_request_invalid")
        if session_transition is not None:
            if session_transition != "pause" or turn_status != "completed" or any(
                not isinstance(value, str) or not value.strip() or len(value) > 120
                for value in (request_id, runtime_session_id, runtime_turn_id)
            ):
                raise ValueError("pause_completion_request_invalid")
        if assistant_message_id is not None and (
            not canonical_assistant_message_id(assistant_message_id) or turn_status != "completed"
            or any(not isinstance(value, str) or not value.strip() or len(value) > 120
                   for value in (request_id, runtime_session_id, runtime_turn_id))
        ):
            raise ValueError("completion_association_request_invalid")
        payload: dict[str, Any] = {
            "request_id": request_id,
            "runtime_session_id": runtime_session_id,
            "runtime_turn_id": runtime_turn_id,
            "turn_status": turn_status,
        }
        if continuation_state is not None:
            payload["continuation_state"] = continuation_state
        if session_transition is not None:
            payload["session_transition"] = session_transition
        if assistant_message_id is not None:
            payload["assistant_message_id"] = assistant_message_id
        if response_continuation_state is not None:
            payload["response_continuation_state"] = response_continuation_state
        response = await self._post("/v1/runtime/turns/complete", json=payload)
        event = response.get("event") if isinstance(response, dict) else None
        result = event.get("event_payload_json") if isinstance(event, dict) else None
        if (isinstance(result, dict)
                and result.get("response_continuation_state") != response_continuation_state):
            raise RuntimeError("completion_association_mismatch")
        if (assistant_message_id is None and isinstance(result, dict)
                and result.get("assistant_message_id") is not None):
            raise RuntimeError("completion_association_mismatch")
        if assistant_message_id is not None:
            validate_completion_message_response(
                response, request_id=request_id, runtime_session_id=runtime_session_id,
                runtime_turn_id=runtime_turn_id, assistant_message_id=assistant_message_id,
                continuation_state=continuation_state, session_transition=session_transition,
                response_continuation_state=response_continuation_state,
            )
        if session_transition == "pause":
            validate_pause_completion_response(
                response, request_id=request_id, runtime_session_id=runtime_session_id,
                runtime_turn_id=runtime_turn_id,
            )
        return response

    async def resolve_identity(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        surface: str,
        runtime_session_id: str | None = None,
        persona_selection_mode: str = "legacy", runtime_turn_id: str | None = None,
        expected_thread_revision: int | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "request_id": request_id,
            "owner_id": owner_id,
            "conversation_id": conversation_id,
            "surface": surface,
        }
        if runtime_session_id is not None:
            payload["runtime_session_id"] = runtime_session_id
        payload.update(_strict_persona_request_fields(
            persona_selection_mode, runtime_session_id=runtime_session_id,
            runtime_turn_id=runtime_turn_id, expected_thread_revision=expected_thread_revision,
        ))
        response = await self._post("/v1/runtime/identity/resolve", json=payload)
        if persona_selection_mode == "strict":
            validate_strict_identity_response(response, scope=payload)
        return response

    async def world_state_resolve(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        surface: str,
        runtime_session_id: str | None = None,
        active_persona_id: str | None = None,
        requested_domains: list[str] | None = None,
        persona_selection_mode: str = "legacy",
        persona_selection_ref: str | None = None,
        runtime_turn_id: str | None = None,
        expected_thread_revision: int | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "request_id": request_id,
            "owner_id": owner_id,
            "conversation_id": conversation_id,
            "surface": surface,
        }
        if runtime_session_id is not None:
            payload["runtime_session_id"] = runtime_session_id
        if active_persona_id is not None:
            payload["active_persona_id"] = active_persona_id
        if requested_domains:
            payload["requested_domains"] = requested_domains
        payload.update(_strict_persona_request_fields(
            persona_selection_mode, runtime_session_id=runtime_session_id,
            runtime_turn_id=runtime_turn_id, persona_selection_ref=persona_selection_ref,
            expected_thread_revision=expected_thread_revision, selection_required=True,
        ))
        if persona_selection_mode == "strict":
            if (any(not _bounded_runtime_identifier(payload.get(key)) for key in (
                "request_id", "owner_id", "conversation_id", "surface", "active_persona_id",
            )) or len(surface) > 64 or not isinstance(persona_selection_ref, str)
                    or len(persona_selection_ref) != 37
                    or not persona_selection_ref.startswith("psel_")
                    or any(c not in "0123456789abcdef" for c in persona_selection_ref[5:])):
                raise ValueError("strict_persona_binding_required")
            if requested_domains is not None and (
                not isinstance(requested_domains, list) or len(requested_domains) > 12
                or any(not _bounded_runtime_identifier(d) or len(d) > 64 for d in requested_domains)
            ):
                raise ValueError("strict_world_state_domains_invalid")
        response = await self._post("/v1/world-state/resolve", json=payload)
        if persona_selection_mode == "strict":
            validate_strict_world_state_response(response, scope=payload)
        return response

    async def world_state_claim_verify(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        surface: str,
        world_state_claim_id: str,
        expected_value_digest: str,
        verification_source_type: str,
        verification_source_ref: str,
        observed_at: str,
        verified_at: str,
        resulting_authority: str,
        resulting_confidence: float,
        resulting_freshness_state: str,
        runtime_session_id: str | None = None,
        runtime_turn_id: str | None = None,
        verifier_id: str | None = None,
        resulting_ttl_seconds: int | None = None,
        resulting_revalidation_interval_seconds: int | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "request_id": request_id,
            "owner_id": owner_id,
            "conversation_id": conversation_id,
            "surface": surface,
            "world_state_claim_id": world_state_claim_id,
            "expected_value_digest": expected_value_digest,
            "verification_source_type": verification_source_type,
            "verification_source_ref": verification_source_ref,
            "observed_at": observed_at,
            "verified_at": verified_at,
            "resulting_authority": resulting_authority,
            "resulting_confidence": resulting_confidence,
            "resulting_freshness_state": resulting_freshness_state,
        }
        if runtime_session_id is not None:
            payload["runtime_session_id"] = runtime_session_id
        if runtime_turn_id is not None:
            payload["runtime_turn_id"] = runtime_turn_id
        if verifier_id is not None:
            payload["verifier_id"] = verifier_id
        if resulting_ttl_seconds is not None:
            payload["resulting_ttl_seconds"] = resulting_ttl_seconds
        if resulting_revalidation_interval_seconds is not None:
            payload["resulting_revalidation_interval_seconds"] = (
                resulting_revalidation_interval_seconds
            )
        return await self._post("/v1/world-state/claims/verify", json=payload)

    async def relationship_select(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        surface: str,
        runtime_session_id: str | None = None,
        active_persona_id: str | None = None,
        requested_scopes: list[str] | None = None,
        entity_ids: list[str] | None = None,
        relationship_types: list[str] | None = None,
        persona_selection_mode: str = "legacy", persona_selection_ref: str | None = None,
        runtime_turn_id: str | None = None, expected_thread_revision: int | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "request_id": request_id,
            "owner_id": owner_id,
            "conversation_id": conversation_id,
            "surface": surface,
        }
        if runtime_session_id is not None:
            payload["runtime_session_id"] = runtime_session_id
        if active_persona_id is not None:
            payload["active_persona_id"] = active_persona_id
        if requested_scopes:
            payload["requested_scopes"] = requested_scopes
        if entity_ids:
            payload["entity_ids"] = entity_ids
        if relationship_types:
            payload["relationship_types"] = relationship_types
        payload.update(_strict_persona_request_fields(
            persona_selection_mode, runtime_session_id=runtime_session_id,
            runtime_turn_id=runtime_turn_id, persona_selection_ref=persona_selection_ref,
            expected_thread_revision=expected_thread_revision, selection_required=True,
        ))
        response = await self._post("/v1/relationships/select", json=payload)
        if persona_selection_mode == "strict":
            validate_strict_relationship_response(response, scope=payload)
        return response

    async def authorize_capability_exposure_batch(
        self, *, candidates: list[dict[str, Any]],
    ) -> dict[str, Any]:
        # Validate and canonicalize before transport. The defaults are part of
        # CR's input digest, including defaults on nested requirements.
        if not isinstance(candidates, list) or not 1 <= len(candidates) <= 16:
            raise ValueError("capability_exposure_batch_size_invalid")
        payload = [_ExposureCandidate.model_validate(item).model_dump() for item in candidates]
        first = payload[0]
        shared = (*_ExposureScope.model_fields, "active_persona_id", "persona_selection_mode",
                  "persona_selection_ref", "expected_thread_revision")
        if (len({item["capability_id"] for item in payload}) != len(payload)
                or any(item[key] != first[key] for item in payload for key in shared)):
            raise ValueError("capability_exposure_context_mismatch")
        # Older endpoints are explicitly unsupported. No HTTP/transport error
        # may downgrade this all-or-nothing authorization to individual calls.
        response = await self._post("/v1/capabilities/exposure-batch", json={"candidates": payload})
        return validate_capability_exposure_batch(response, candidates=payload)

    async def authorize_capability(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        surface: str,
        runtime_session_id: str,
        runtime_turn_id: str | None,
        active_persona_id: str,
        authorization_phase: str,
        capability_id: str,
        capability_domain: str,
        operation_class: str,
        argument_digest: str | None = None,
        supported_surfaces: list[str] | None = None,
        relationship_requirements: list[dict[str, Any]] | None = None,
        selected_relationship_ids: list[str] | None = None,
        world_state_requirements: list[dict[str, Any]] | None = None,
        selected_world_state_claim_ids: list[str] | None = None,
        confirmation_challenge_ref: str | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "request_id": request_id,
            "owner_id": owner_id,
            "conversation_id": conversation_id,
            "surface": surface,
            "runtime_session_id": runtime_session_id,
            "runtime_turn_id": runtime_turn_id,
            "active_persona_id": active_persona_id,
            "authorization_phase": authorization_phase,
            "capability_id": capability_id,
            "capability_domain": capability_domain,
            "operation_class": operation_class,
            "argument_digest": argument_digest,
            "supported_surfaces": supported_surfaces or [],
            "relationship_requirements": relationship_requirements or [],
            "selected_relationship_ids": selected_relationship_ids or [],
            "world_state_requirements": world_state_requirements or [],
            "selected_world_state_claim_ids": selected_world_state_claim_ids or [],
            "confirmation_challenge_ref": confirmation_challenge_ref,
        }
        return await self._post("/v1/capabilities/authorize", json=payload)

    async def match_capability(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        surface: str,
        active_persona_id: str,
        current_user_text: str,
        persona_selection_mode: str = "legacy", persona_selection_ref: str | None = None,
        runtime_session_id: str | None = None, runtime_turn_id: str | None = None,
        expected_thread_revision: int | None = None,
    ) -> dict[str, Any]:
        payload = {"request_id": request_id, "owner_id": owner_id,
                   "conversation_id": conversation_id, "surface": surface,
                   "active_persona_id": active_persona_id, "current_user_text": current_user_text}
        payload.update(_strict_persona_request_fields(
            persona_selection_mode, runtime_session_id=runtime_session_id,
            runtime_turn_id=runtime_turn_id, persona_selection_ref=persona_selection_ref,
            expected_thread_revision=expected_thread_revision, selection_required=True,
        ))
        response = await self._post("/v1/capabilities/match", json=payload)
        if persona_selection_mode == "strict":
            validate_strict_capability_response(response, scope=payload, discovery=False)
        return response

    async def discover_capabilities(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        surface: str,
        active_persona_id: str,
        persona_selection_mode: str = "legacy", persona_selection_ref: str | None = None,
        runtime_session_id: str | None = None, runtime_turn_id: str | None = None,
        expected_thread_revision: int | None = None,
    ) -> dict[str, Any]:
        payload = {"request_id": request_id, "owner_id": owner_id,
                   "conversation_id": conversation_id, "surface": surface,
                   "active_persona_id": active_persona_id}
        payload.update(_strict_persona_request_fields(
            persona_selection_mode, runtime_session_id=runtime_session_id,
            runtime_turn_id=runtime_turn_id, persona_selection_ref=persona_selection_ref,
            expected_thread_revision=expected_thread_revision, selection_required=True,
        ))
        response = await self._post("/v1/capabilities/discover", json=payload)
        if persona_selection_mode == "strict":
            validate_strict_capability_response(response, scope=payload, discovery=True)
        return response

    async def action_authority(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        surface: str,
        active_persona_id: str,
        capability_id: str,
        runtime_session_id: str | None = None,
        runtime_turn_id: str | None = None,
        target_resolution_state: str = "resolved",
        world_state_freshness: str = "unknown",
        consequence_flags: dict[str, bool] | None = None,
        interaction_governance_kind: str | None = None,
        interaction_governance_tension: str | None = None,
        user_authorization_signal: str = "explicit",
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "request_id": request_id,
            "owner_id": owner_id,
            "conversation_id": conversation_id,
            "surface": surface,
            "active_persona_id": active_persona_id,
            "capability_id": capability_id,
            "target_resolution_state": target_resolution_state,
            "world_state_freshness": world_state_freshness,
            "consequence_flags": consequence_flags or {},
            "user_authorization_signal": user_authorization_signal,
        }
        if runtime_session_id is not None:
            payload["runtime_session_id"] = runtime_session_id
        if runtime_turn_id is not None:
            payload["runtime_turn_id"] = runtime_turn_id
        if interaction_governance_kind is not None:
            payload["interaction_governance_kind"] = interaction_governance_kind
        if interaction_governance_tension is not None:
            payload["interaction_governance_tension"] = interaction_governance_tension
        return await self._post("/v1/capabilities/authority", json=payload)

    async def action_flow(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        surface: str,
        active_persona_id: str,
        capability_id: str,
        runtime_session_id: str | None = None,
        runtime_turn_id: str | None = None,
        flow_intent: str = "execution_requested",
        target_resolution_state: str = "resolved",
        target_label: str | None = None,
        world_state_freshness: str = "unknown",
        affects_multiple_systems: bool = False,
        consequence_flags: dict[str, bool] | None = None,
        interaction_governance_kind: str | None = None,
        interaction_governance_tension: str | None = None,
        user_authorization_signal: str = "explicit",
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "request_id": request_id,
            "owner_id": owner_id,
            "conversation_id": conversation_id,
            "surface": surface,
            "active_persona_id": active_persona_id,
            "capability_id": capability_id,
            "flow_intent": flow_intent,
            "target_resolution_state": target_resolution_state,
            "world_state_freshness": world_state_freshness,
            "affects_multiple_systems": affects_multiple_systems,
            "consequence_flags": consequence_flags or {},
            "user_authorization_signal": user_authorization_signal,
        }
        if runtime_session_id is not None:
            payload["runtime_session_id"] = runtime_session_id
        if runtime_turn_id is not None:
            payload["runtime_turn_id"] = runtime_turn_id
        if target_label is not None:
            payload["target_label"] = target_label
        if interaction_governance_kind is not None:
            payload["interaction_governance_kind"] = interaction_governance_kind
        if interaction_governance_tension is not None:
            payload["interaction_governance_tension"] = interaction_governance_tension
        return await self._post("/v1/capabilities/flow", json=payload)

    async def action_summary(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        surface: str,
        runtime_session_id: str,
        runtime_turn_id: str | None,
        capability_id: str,
        active_persona_id: str,
        risk_level: str,
        authority_level: str,
        confirmation_status: str,
        policy_reason_codes: list[str],
        execution_status: str,
        verification_status: str,
        execution_reason_code: str | None = None,
        verification_reason_code: str | None = None,
        degradation_reason: str | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "request_id": request_id,
            "owner_id": owner_id,
            "conversation_id": conversation_id,
            "surface": surface,
            "runtime_session_id": runtime_session_id,
            "capability_id": capability_id,
            "active_persona_id": active_persona_id,
            "risk_level": risk_level,
            "authority_level": authority_level,
            "confirmation_status": confirmation_status,
            "policy_reason_codes": policy_reason_codes,
            "execution_status": execution_status,
            "verification_status": verification_status,
        }
        if runtime_turn_id is not None:
            payload["runtime_turn_id"] = runtime_turn_id
        if execution_reason_code is not None:
            payload["execution_reason_code"] = execution_reason_code
        if verification_reason_code is not None:
            payload["verification_reason_code"] = verification_reason_code
        if degradation_reason is not None:
            payload["degradation_reason"] = degradation_reason
        return await self._post("/v1/capabilities/action-summary", json=payload)

    async def confirm_capability(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        surface: str,
        runtime_session_id: str,
        runtime_turn_id: str,
        confirmation_challenge_ref: str,
        capability_id: str,
        operation_class: str,
        argument_digest: str,
        confirmed: bool,
    ) -> dict[str, Any]:
        return await self._post(
            "/v1/capabilities/confirm",
            json={
                "request_id": request_id,
                "owner_id": owner_id,
                "conversation_id": conversation_id,
                "surface": surface,
                "runtime_session_id": runtime_session_id,
                "runtime_turn_id": runtime_turn_id,
                "confirmation_challenge_ref": confirmation_challenge_ref,
                "capability_id": capability_id,
                "operation_class": operation_class,
                "argument_digest": argument_digest,
                "confirmed": confirmed,
            },
        )

    async def compile_companion_policy(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        surface: str,
        requested_scene: str | None = None,
        runtime_session_id: str | None = None,
        runtime_turn_id: str | None = None,
    ) -> dict[str, Any]:
        bound = runtime_session_id is not None or runtime_turn_id is not None
        if bound and (
            not all(_bounded_runtime_identifier(value) and value.strip() == value
                    for value in (runtime_session_id, runtime_turn_id))
            or not all(_bounded_runtime_identifier(value) and value.strip() == value
                       for value in (request_id, owner_id, conversation_id, surface))
            or len(surface) > 64
        ):
            raise ValueError("companion_turn_binding_invalid")
        payload: dict[str, Any] = {
            "request_id": request_id,
            "owner_id": owner_id,
            "conversation_id": conversation_id,
            "surface": surface,
        }
        if requested_scene is not None:
            payload["requested_scene"] = requested_scene

        if bound:
            payload.update(runtime_session_id=runtime_session_id, runtime_turn_id=runtime_turn_id)
        self.last_companion_compile_endpoint = _PREFERRED_COMPANION_COMPILE_PATH
        try:
            response = await self._post(_PREFERRED_COMPANION_COMPILE_PATH, json=payload)
            if bound:
                response = validate_companion_policy_response(
                    response, owner_id=owner_id, conversation_id=conversation_id,
                    surface=surface, runtime_session_id=runtime_session_id,
                )
            return _with_compile_endpoint(response, _PREFERRED_COMPANION_COMPILE_PATH)
        except httpx.HTTPStatusError as exc:
            status_code = exc.response.status_code if exc.response is not None else None
            if bound or status_code not in {404, 405}:
                raise

        self.last_companion_compile_endpoint = _COMPAT_COMPANION_COMPILE_PATH
        response = await self._post(_COMPAT_COMPANION_COMPILE_PATH, json=payload)
        return _with_compile_endpoint(response, _COMPAT_COMPANION_COMPILE_PATH)

    async def evaluate_interrupt(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        surface: str,
        current_user_text: str | None = None,
        recent_messages: list[dict[str, Any]] | None = None,
        requested_scene: str | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "request_id": request_id,
            "owner_id": owner_id,
            "conversation_id": conversation_id,
            "surface": surface,
        }
        if current_user_text is not None:
            payload["current_user_text"] = current_user_text
        if recent_messages is not None:
            payload["recent_messages"] = recent_messages
        if requested_scene is not None:
            payload["requested_scene"] = requested_scene
        response = await self._post("/v1/interrupt/evaluate", json=payload)
        return validate_interrupt_response(
            response, request_id=request_id, owner_id=owner_id,
            conversation_id=conversation_id, surface=surface, requested_scene=requested_scene,
        )

    async def execute_interrupt(
        self, *, request_id: str, owner_id: str, conversation_id: str, surface: str,
        trigger_class: str, style_selected: str, intervention_text: str,
    ) -> dict[str, Any]:
        # State-producing transitions are sent once, even when the response is lost.
        response = await self._post("/v1/interrupt/execute", json={
            "request_id": request_id, "owner_id": owner_id, "conversation_id": conversation_id,
            "surface": surface, "trigger_class": trigger_class, "style_selected": style_selected,
            "intervention_text": intervention_text,
        })
        return validate_interrupt_execution_response(
            response, request_id=request_id, owner_id=owner_id,
            conversation_id=conversation_id, surface=surface, trigger_class=trigger_class,
        )

    async def evaluate_interaction_governance(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        surface: str,
        runtime_session_id: str | None = None,
        runtime_turn_id: str | None = None,
        surface_session_id: str | None = None,
        active_mode: str | None = None,
        current_user_text: str | None = None,
        recent_messages: list[dict[str, Any]] | None = None,
        surface_metadata_json: dict[str, Any] | None = None,
        history_followup_candidate: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "request_id": request_id,
            "owner_id": owner_id,
            "conversation_id": conversation_id,
            "surface": surface,
        }
        if runtime_session_id is not None:
            payload["runtime_session_id"] = runtime_session_id
        if runtime_turn_id is not None:
            payload["runtime_turn_id"] = runtime_turn_id
        if surface_session_id is not None:
            payload["surface_session_id"] = surface_session_id
        if active_mode is not None:
            payload["active_mode"] = active_mode
        if current_user_text is not None:
            payload["current_user_text"] = current_user_text
        if recent_messages is not None:
            payload["recent_messages"] = recent_messages
        if surface_metadata_json is not None:
            payload["surface_metadata_json"] = surface_metadata_json
        if history_followup_candidate is not None:
            payload["history_followup_candidate"] = history_followup_candidate
        response = await self._post(
            "/v1/runtime/interaction-governance/evaluate", json=payload
        )
        if history_followup_candidate is not None:
            scope = {
                "request_id": request_id,
                "owner_id": owner_id,
                "conversation_id": conversation_id,
                "surface": surface,
            }
            if runtime_session_id is not None:
                scope["runtime_session_id"] = runtime_session_id
            if runtime_turn_id is not None:
                scope["runtime_turn_id"] = runtime_turn_id
            validate_history_followup_policy_response(response, scope=scope)
        return response

    async def evaluate_persona_containment(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        surface: str,
        runtime_session_id: str | None = None,
        runtime_turn_id: str | None = None,
        active_persona_id: str | None = None,
        requested_persona_id: str | None = None,
        persona_scope_hint: str | None = None,
        interaction_kind: str | None = None,
        current_user_text: str | None = None,
        recent_messages: list[dict[str, Any]] | None = None,
        surface_metadata_json: dict[str, Any] | None = None,
        persona_selection_mode: str = "legacy", persona_selection_ref: str | None = None,
        expected_thread_revision: int | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "request_id": request_id,
            "owner_id": owner_id,
            "conversation_id": conversation_id,
            "surface": surface,
        }
        if runtime_session_id is not None:
            payload["runtime_session_id"] = runtime_session_id
        if runtime_turn_id is not None:
            payload["runtime_turn_id"] = runtime_turn_id
        if active_persona_id is not None:
            payload["active_persona_id"] = active_persona_id
        if requested_persona_id is not None:
            payload["requested_persona_id"] = requested_persona_id
        if persona_scope_hint is not None:
            payload["persona_scope_hint"] = persona_scope_hint
        if interaction_kind is not None:
            payload["interaction_kind"] = interaction_kind
        if current_user_text is not None:
            payload["current_user_text"] = current_user_text
        if recent_messages is not None:
            payload["recent_messages"] = recent_messages
        if surface_metadata_json is not None:
            payload["surface_metadata_json"] = surface_metadata_json
        payload.update(_strict_persona_request_fields(
            persona_selection_mode, runtime_session_id=runtime_session_id,
            runtime_turn_id=runtime_turn_id, persona_selection_ref=persona_selection_ref,
            expected_thread_revision=expected_thread_revision, selection_required=True,
        ))
        response = await self._post("/v1/runtime/persona-containment/evaluate", json=payload)
        if persona_selection_mode == "strict":
            decision = validate_strict_persona_selection(response, scope=payload)
            if (decision["selection_ref"] != persona_selection_ref
                    or (active_persona_id is not None
                        and decision["active_persona_id"] != active_persona_id)):
                raise RuntimeError("strict_persona_context_mismatch")
            validate_strict_containment_response(response, scope=payload)
        return response

    async def evaluate_restraint(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        surface: str,
        runtime_session_id: str | None = None,
        runtime_turn_id: str | None = None,
        interaction_kind: str | None = None,
        response_posture: str | None = None,
        active_persona_id: str | None = None,
        capability_domain: str | None = None,
        current_user_text: str | None = None,
        recent_messages: list[dict[str, Any]] | None = None,
        surface_metadata_json: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "request_id": request_id,
            "owner_id": owner_id,
            "conversation_id": conversation_id,
            "surface": surface,
        }
        if runtime_session_id is not None:
            payload["runtime_session_id"] = runtime_session_id
        if runtime_turn_id is not None:
            payload["runtime_turn_id"] = runtime_turn_id
        if interaction_kind is not None:
            payload["interaction_kind"] = interaction_kind
        if response_posture is not None:
            payload["response_posture"] = response_posture
        if active_persona_id is not None:
            payload["active_persona_id"] = active_persona_id
        if capability_domain is not None:
            payload["capability_domain"] = capability_domain
        if current_user_text is not None:
            payload["current_user_text"] = current_user_text
        if recent_messages is not None:
            payload["recent_messages"] = recent_messages
        if surface_metadata_json is not None:
            payload["surface_metadata_json"] = surface_metadata_json
        return await self._post("/v1/runtime/restraint/evaluate", json=payload)

    async def evaluate_timing(self, **request: Any) -> dict[str, Any]:
        request = validate_timing_request(request)
        response = await self._post("/v1/runtime/timing/evaluate", json=request)
        return validate_timing_response(response, request=request)

    async def evaluate_presence(
        self, *, request_id: str, owner_id: str, conversation_id: str, surface: str,
        runtime_session_id: str, runtime_turn_id: str, active_task_mode: bool = False,
        proactive_output_suppressed: bool = False, explicit_proactive_opt_out: bool = False,
        surface_permission_status: str = "unconfigured", proactive_presence_allowed: bool = False,
        ambient_listening_allowed: bool = False,
    ) -> dict[str, Any]:
        scope = {
            "request_id": request_id, "owner_id": owner_id,
            "conversation_id": conversation_id, "surface": surface,
            "runtime_session_id": runtime_session_id, "runtime_turn_id": runtime_turn_id,
        }
        if (
            any(not _bounded_runtime_identifier(value) or not value.strip()
                for value in scope.values())
            or len(surface) > 64
            or surface_permission_status not in {"configured", "unconfigured", "unavailable"}
            or type(proactive_presence_allowed) is not bool
            or type(ambient_listening_allowed) is not bool
            or (surface_permission_status != "configured" and (
                proactive_presence_allowed or ambient_listening_allowed
            ))
            or type(active_task_mode) is not bool
            or type(proactive_output_suppressed) is not bool
            or type(explicit_proactive_opt_out) is not bool
        ):
            raise ValueError("presence_request_invalid")
        response = await self._post("/v1/runtime/presence/evaluate", json={
            **scope, "active_task_mode": active_task_mode,
            "proactive_output_suppressed": proactive_output_suppressed,
            "explicit_proactive_opt_out": explicit_proactive_opt_out,
            "surface_permission_status": surface_permission_status,
            "proactive_presence_allowed": proactive_presence_allowed,
            "ambient_listening_allowed": ambient_listening_allowed,
        })
        return validate_presence_response(
            response, scope=scope, active_task_mode=active_task_mode,
            proactive_output_suppressed=proactive_output_suppressed,
            explicit_proactive_opt_out=explicit_proactive_opt_out,
            surface_permission_status=surface_permission_status,
            proactive_presence_allowed=proactive_presence_allowed,
            ambient_listening_allowed=ambient_listening_allowed,
        )

    async def evaluate_situated_presence(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        surface: str,
        runtime_session_id: str,
        runtime_turn_id: str,
        surface_context: dict[str, Any],
        interaction_governance: dict[str, Any],
        restraint: dict[str, Any],
    ) -> dict[str, Any]:
        scope = {
            "request_id": request_id,
            "owner_id": owner_id,
            "conversation_id": conversation_id,
            "surface": surface,
            "runtime_session_id": runtime_session_id,
            "runtime_turn_id": runtime_turn_id,
        }
        if (
            any(not _bounded_runtime_identifier(value) for value in scope.values())
            or len(surface) > 64
        ):
            raise ValueError("situated_presence_request_invalid")
        surface_projection = _strict_situated_projection(
            surface_context,
            expected_keys={"visibility", "constraint"},
            labels={
                "visibility": _SITUATED_VISIBILITY,
                "constraint": _SITUATED_CONSTRAINT,
            },
            booleans=set(),
            confidence=False,
        )
        governance_projection = _strict_situated_projection(
            interaction_governance,
            expected_keys={
                "interaction_kind",
                "tension_level",
                "commentary_allowed",
                "humor_allowed",
                "action_allowed",
                "requires_confirmation",
                "privacy_sensitivity_hint",
                "response_posture",
                "confidence",
            },
            labels={
                "interaction_kind": _SITUATED_INTERACTION_KINDS,
                "tension_level": _SITUATED_TENSION_LEVELS,
                "privacy_sensitivity_hint": _SITUATED_PRIVACY_HINTS,
                "response_posture": _SITUATED_RESPONSE_POSTURES,
            },
            booleans={
                "commentary_allowed",
                "humor_allowed",
                "action_allowed",
                "requires_confirmation",
            },
            confidence=True,
        )
        restraint_projection = _strict_situated_projection(
            restraint,
            expected_keys={
                "restraint_policy",
                "proactive_output_suppressed",
                "personalization_suppressed",
                "brevity_preferred",
                "clarification_preferred",
                "confidence",
            },
            labels={"restraint_policy": _SITUATED_RESTRAINT_POLICIES},
            booleans={
                "proactive_output_suppressed",
                "personalization_suppressed",
                "brevity_preferred",
                "clarification_preferred",
            },
            confidence=True,
        )
        response = await self._post(
            "/v1/runtime/situated-presence/evaluate",
            json={
                **scope,
                "surface_context": surface_projection,
                "interaction_governance": governance_projection,
                "restraint": restraint_projection,
            },
        )
        return _validate_situated_presence_response(
            response,
            scope=scope,
            surface_context=surface_projection,
            governance=governance_projection,
            restraint=restraint_projection,
        )

    async def evaluate_memory_hygiene(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        surface: str,
        runtime_session_id: str | None = None,
        runtime_turn_id: str | None = None,
        items: list[dict[str, Any]],
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "request_id": request_id,
            "owner_id": owner_id,
            "conversation_id": conversation_id,
            "surface": surface,
            "items": items,
        }
        if runtime_session_id is not None:
            payload["runtime_session_id"] = runtime_session_id
        if runtime_turn_id is not None:
            payload["runtime_turn_id"] = runtime_turn_id
        return await self._post("/v1/runtime/memory-hygiene/evaluate", json=payload)

    async def evaluate_privacy_context(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        surface: str,
        runtime_session_id: str | None = None,
        runtime_turn_id: str | None = None,
        surface_category: str | None = None,
        sensitivity_level: str,
        sensitivity_domains: list[str],
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "request_id": request_id,
            "owner_id": owner_id,
            "conversation_id": conversation_id,
            "surface": surface,
            "sensitivity_level": sensitivity_level,
            "sensitivity_domains": sensitivity_domains,
        }
        if runtime_session_id is not None:
            payload["runtime_session_id"] = runtime_session_id
        if runtime_turn_id is not None:
            payload["runtime_turn_id"] = runtime_turn_id
        if surface_category is not None:
            payload["surface_category"] = surface_category

        response = await self._post("/v1/runtime/privacy-context/evaluate", json=payload)
        if not isinstance(response, dict):
            raise ValueError("malformed_privacy_context_response")
        result = validate_privacy_policy_result(response.get("result"))
        if result is None:
            raise ValueError("invalid_privacy_context_result")
        validated_response = dict(response)
        validated_response["result"] = result
        return validated_response

    async def reset(
        self,
        *,
        request_id: str,
        owner_id: str,
        conversation_id: str,
        surface: str,
        reason: str,
    ) -> dict[str, Any]:
        return await self._post(
            "/v1/runtime/state/reset",
            json={
                "request_id": request_id,
                "owner_id": owner_id,
                "conversation_id": conversation_id,
                "surface": surface,
                "reason": reason,
            },
        )


def _with_compile_endpoint(response: Any, endpoint: str) -> Any:
    if isinstance(response, dict):
        enriched = dict(response)
        enriched[_COMPANION_ENDPOINT_KEY] = endpoint
        return enriched
    return response
