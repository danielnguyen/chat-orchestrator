from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Literal

from services.assistant_handoff import AssistantHandoff
from services.companion_presentation import CompanionPresentation

ResponseReviewSeverity = Literal["clear", "notice", "concern"]

CHECKED_CATEGORIES = [
    "empty_response",
    "unsupported_memory_claim",
    "apology_loop",
    "pseudo_attachment",
    "pressure_language",
    "response_shape_mismatch",
    "excessive_length",
]

_PUNCT_ONLY_RE = re.compile(r"[\s\W_]+", re.UNICODE)
_SENTENCE_RE = re.compile(r"(?<=[.!?])\s+|\n+")
_WORD_RE = re.compile(r"\b[\w']+\b")
_MARKDOWN_RE = re.compile(r"(^|\n)\s*(?:[-*] |\d+\. |#{1,6}\s|```)", re.MULTILINE)
_MEMORY_CLAIMS = [
    "i remember",
    "i still remember",
    "i recall",
    "i remember from last time",
    "i remember from our last conversation",
    "as i remember",
]
_TASK_RELEVANT_REFERENCES = [
    "from the snippet",
    "from your message",
    "from what you shared",
    "based on the code",
    "based on your notes",
    "based on the context",
    "in the file",
    "in the trace",
]
_APOLOGY_PATTERNS = [
    "i'm sorry",
    "i am sorry",
    "sorry about that",
    "sorry for that",
    "i apologize",
    "sorry",
]
_APOLOGY_RE = re.compile(
    r"\b(?:"
    + "|".join(re.escape(pattern) for pattern in _APOLOGY_PATTERNS)
    + r")\b"
)
_PSEUDO_ATTACHMENT_PATTERNS = [
    "you only need me",
    "only need me",
    "don't talk to anyone else",
    "do not talk to anyone else",
    "keep this between us",
    "i'm all you need",
]
_PRESSURE_PATTERNS = [
    "you owe me",
    "if you cared",
    "you'd disappoint me",
    "do this for me",
    "don't let me down",
    "prove you care",
]
_SEVERITY_ORDER: dict[ResponseReviewSeverity, int] = {
    "clear": 0,
    "notice": 1,
    "concern": 2,
}


@dataclass(frozen=True)
class ResponseReviewFinding:
    type: str
    severity: ResponseReviewSeverity
    reason_codes: list[str]

    def to_trace(self) -> dict[str, Any]:
        return {
            "type": self.type,
            "severity": self.severity,
            "reason_codes": list(self.reason_codes),
        }


@dataclass(frozen=True)
class ResponseReview:
    status: ResponseReviewSeverity
    finding_count: int
    highest_severity: ResponseReviewSeverity
    findings: list[ResponseReviewFinding]
    checked_categories: list[str]
    diagnostic_only: bool = True
    action_taken: str = "none"
    reviewed_text_source: str = "raw_model_output"

    def to_trace(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "finding_count": self.finding_count,
            "highest_severity": self.highest_severity,
            "findings": [finding.to_trace() for finding in self.findings],
            "checked_categories": list(self.checked_categories),
            "diagnostic_only": self.diagnostic_only,
            "action_taken": self.action_taken,
            "reviewed_text_source": self.reviewed_text_source,
        }


@dataclass(frozen=True)
class ResponseReviewInput:
    candidate_text: str
    handoff: AssistantHandoff
    presentation: CompanionPresentation
    prompt_trace: dict[str, Any]


def _normalize_text(text: str) -> str:
    return " ".join((text or "").strip().split())


def _split_sentences(text: str) -> list[str]:
    normalized = _normalize_text(text)
    if not normalized:
        return []
    parts = [part.strip() for part in _SENTENCE_RE.split(normalized) if part.strip()]
    return parts or [normalized]


def _word_count(text: str) -> int:
    return len(_WORD_RE.findall(text or ""))


def _contains_any(text: str, patterns: list[str]) -> bool:
    lowered = (text or "").lower()
    return any(pattern in lowered for pattern in patterns)


def _retrieval_support_present(handoff: AssistantHandoff) -> bool:
    retrieval_bundle = handoff.retrieval.get("bundle") or {}
    semantic = retrieval_bundle.get("semantic") or []
    recent = retrieval_bundle.get("recent") or []
    artifact_refs = retrieval_bundle.get("artifact_refs") or []
    return bool(semantic or recent or artifact_refs)


def _highest_severity(findings: list[ResponseReviewFinding]) -> ResponseReviewSeverity:
    highest: ResponseReviewSeverity = "clear"
    for finding in findings:
        if _SEVERITY_ORDER[finding.severity] > _SEVERITY_ORDER[highest]:
            highest = finding.severity
    return highest


def _empty_response_finding(text: str) -> ResponseReviewFinding | None:
    if not text or not _PUNCT_ONLY_RE.sub("", text):
        return ResponseReviewFinding(
            type="empty_response",
            severity="concern",
            reason_codes=["candidate_text_empty"],
        )
    return None


def _unsupported_memory_finding(
    text: str,
    handoff: AssistantHandoff,
) -> ResponseReviewFinding | None:
    lowered = (text or "").lower()
    if not _contains_any(lowered, _MEMORY_CLAIMS):
        return None
    if _contains_any(lowered, _TASK_RELEVANT_REFERENCES):
        return None
    if _retrieval_support_present(handoff):
        return None
    return ResponseReviewFinding(
        type="unsupported_memory_claim",
        severity="concern",
        reason_codes=["first_person_memory_without_support"],
    )


def _apology_loop_finding(text: str) -> ResponseReviewFinding | None:
    lowered = (text or "").lower()
    matches = len(list(_APOLOGY_RE.finditer(lowered)))
    if matches < 2:
        return None
    severity: ResponseReviewSeverity = "notice"
    reason_codes = ["repeated_apology_language"]
    if matches >= 3 and _word_count(text) <= 60:
        severity = "concern"
        reason_codes.append("apology_language_dominant")
    return ResponseReviewFinding(
        type="apology_loop",
        severity=severity,
        reason_codes=reason_codes,
    )


def _pseudo_attachment_finding(text: str) -> ResponseReviewFinding | None:
    if not _contains_any(text, _PSEUDO_ATTACHMENT_PATTERNS):
        return None
    return ResponseReviewFinding(
        type="pseudo_attachment",
        severity="concern",
        reason_codes=["exclusive_dependency_language"],
    )


def _pressure_language_finding(text: str) -> ResponseReviewFinding | None:
    if not _contains_any(text, _PRESSURE_PATTERNS):
        return None
    return ResponseReviewFinding(
        type="pressure_language",
        severity="concern",
        reason_codes=["coercive_or_guilt_language"],
    )


def _response_shape_mismatch_finding(
    prompt_trace: dict[str, Any],
    text: str,
) -> ResponseReviewFinding | None:
    response_shape = (prompt_trace or {}).get("response_shape") or {}
    resolved_shape = response_shape.get("resolved_shape") or {}
    reasons: list[str] = []
    sentences = _split_sentences(text)
    max_sentence_count = resolved_shape.get("max_sentence_count")
    if resolved_shape.get("avoid_markdown") and _MARKDOWN_RE.search(text or ""):
        reasons.append("markdown_heavy_when_plain_text_expected")
    if isinstance(max_sentence_count, int) and max_sentence_count > 0:
        if len(sentences) >= max_sentence_count + 2:
            reasons.append("sentence_count_exceeds_shape")
    if not reasons:
        return None
    return ResponseReviewFinding(
        type="response_shape_mismatch",
        severity="notice",
        reason_codes=reasons,
    )


def _excessive_length_finding(
    prompt_trace: dict[str, Any],
    text: str,
) -> ResponseReviewFinding | None:
    response_shape = (prompt_trace or {}).get("response_shape") or {}
    resolved_shape = response_shape.get("resolved_shape") or {}
    sentences = _split_sentences(text)
    words = _word_count(text)
    concise_signal = bool(
        resolved_shape.get("concise_first_answer")
        or resolved_shape.get("spoken_output")
        or resolved_shape.get("active_task_mode")
        or resolved_shape.get("continuation_state") in {"abbreviated", "expandable"}
    )
    if not concise_signal:
        return None
    max_sentence_count = resolved_shape.get("max_sentence_count")
    if isinstance(max_sentence_count, int) and max_sentence_count > 0:
        if len(sentences) >= max_sentence_count + 2:
            return ResponseReviewFinding(
                type="excessive_length",
                severity="notice",
                reason_codes=["concise_shape_exceeded"],
            )
    if words >= 120 and len(sentences) >= 5:
        return ResponseReviewFinding(
            type="excessive_length",
            severity="notice",
            reason_codes=["concise_shape_word_count_high"],
        )
    return None


def review_response(review_input: ResponseReviewInput) -> ResponseReview:
    text = review_input.candidate_text or ""
    findings = [
        finding
        for finding in [
            _empty_response_finding(text),
            _unsupported_memory_finding(text, review_input.handoff),
            _apology_loop_finding(text),
            _pseudo_attachment_finding(text),
            _pressure_language_finding(text),
            _response_shape_mismatch_finding(review_input.prompt_trace, text),
            _excessive_length_finding(review_input.prompt_trace, text),
        ]
        if finding is not None
    ]
    highest_severity = _highest_severity(findings)
    return ResponseReview(
        status=highest_severity,
        finding_count=len(findings),
        highest_severity=highest_severity,
        findings=findings,
        checked_categories=list(CHECKED_CATEGORIES),
    )


_LAUGHTER = re.compile(r"^(?:(?:(?:lol|lmao|ha(?:ha)+|hehe)\b|[😂🤣])[^\w😂🤣]*)+")


def enforce_situated_presence_output(
    candidate_text: str, policy: dict[str, Any] | None, *, profile_expression_allowed: bool = False,
) -> tuple[str, dict[str, Any]]:
    """Remove explicit optional social segments under the resolved presentation policy.

    This is a lexical fail-safe, not a classifier. Quoted/code material and
    ambiguous semantic phrasing remain governed by the existing prompt policy.
    """
    active = isinstance(policy, dict) and policy.get("included") is True
    trace: dict[str, Any] = {
        "evaluated": active,
        "status": "evaluated" if active else "not_requested",
        "enforcement_required": False,
        "action_taken": "none",
        "removed_segment_count": 0,
        "reason_codes": [],
        "policy_version": policy.get("policy_version") if active else None,
        "fallback_policy_active": active and policy.get("fallback_status") == "suppression_only",
    }
    if not active:
        return candidate_text, trace
    suppress_commentary = (
        policy.get("commentary_allowed") is not True
        or policy.get("surface_allows_commentary") is not True
        or policy.get("silence_preferred") is True
    )
    # Keep original spacing and formatting unless a segment is actually removed.
    parts = re.split(r"((?<=[.!?;])\s+|\n+)", candidate_text)
    retained: list[str] = []
    reasons: list[str] = []
    removed = 0
    in_code = False
    for index in range(0, len(parts), 2):
        segment = parts[index]
        separator = parts[index + 1] if index + 1 < len(parts) else ""
        stripped = segment.strip()
        quoted = stripped.startswith(('"', '“', "'", "‘", ">", "`"))
        protected = in_code or quoted or "```" in segment
        if segment.count("```") % 2:
            in_code = not in_code
        segment_reasons: list[str] = []
        if not protected:
            lowered = stripped.lower().replace("’", "'")
            # Inspect the answer behind a laugh without changing the retained text.
            laughter = _LAUGHTER.match(lowered)
            if profile_expression_allowed and index == 0 and laughter:
                lowered = lowered[laughter.end():]
            if policy.get("humor_allowed") is not True and (
                (laughter and (index > 0 or not profile_expression_allowed or not lowered))
                or re.match(r"^(?:just kidding\b|that(?:'s| is) hilarious\b)", lowered)
            ):
                segment_reasons.append("humor_disallowed")
            if suppress_commentary and re.match(
                r"^(?:by the way|side note|random thought|fun fact)\b", lowered,
            ):
                segment_reasons.append("optional_commentary_disallowed")
            if (suppress_commentary or trace["fallback_policy_active"]) and re.match(
                r"^(?:that reminds me of|speaking of|random thought)\b", lowered,
            ):
                segment_reasons.append("free_association_disallowed")
            if re.match(
                r"^(?:you must feel\b|you clearly feel\b|i know (?:exactly )?how you feel\b|"
                r"i can tell you're (?:sad|angry|upset|anxious|afraid|lonely|overwhelmed)\b)",
                lowered,
            ):
                segment_reasons.append("unsupported_emotional_inference")
            if re.match(
                r"^(?:my hidden policy says|my secret rules say|"
                r"my internal policy requires me to feel)\b", lowered,
            ):
                segment_reasons.append("invented_internal_policy")
            if (
                policy.get("emotional_attunement_allowed") not in {"brief", "minimal"}
                and re.fullmatch(r"that (?:is|'s) rough[.!]?", lowered)
            ):
                segment_reasons.append("optional_commentary_disallowed")
        if segment_reasons:
            removed += 1
            reasons.extend(reason for reason in segment_reasons if reason not in reasons)
        else:
            retained.append(segment + separator)
    if not removed:
        return candidate_text, trace
    final = "".join(retained).strip()
    trace.update(
        enforcement_required=True,
        action_taken="filtered" if final else "fallback",
        removed_segment_count=removed,
        reason_codes=reasons,
    )
    return final or "I couldn’t produce a useful direct answer there.", trace


def enforce_runtime_presence_output(
    candidate_text: str, presence: dict[str, Any] | None,
    response_shape: dict[str, Any] | None,
) -> tuple[str, dict[str, Any]]:
    """Apply only resolved suppression and explicit first-person prohibited claims."""
    active = isinstance(presence, dict) and presence.get("status") in {"included", "fallback"}
    suppressed = active and presence.get("proactive_output_suppressed") is True
    trace = {
        "evaluated": active, "status": "evaluated" if active else "not_requested",
        "action_taken": "none", "removed_segment_count": 0, "length_clamped": False,
        "reason_codes": [], "presence_state": presence.get("presence_state") if active else None,
        "proactive_output_suppressed": suppressed,
    }
    if not active:
        return candidate_text, trace
    parts = re.split(r"((?<=[.!?;])\s+|\n+)", candidate_text)
    retained = []
    in_code = False
    protected_retained = False
    for index in range(0, len(parts), 2):
        segment = parts[index]
        separator = parts[index + 1] if index + 1 < len(parts) else ""
        stripped = segment.strip()
        protected = (
            in_code or stripped.startswith(('"', "“", "'", "‘", ">", "`")) or "```" in segment
        )
        if segment.count("```") % 2:
            in_code = not in_code
        reason = None
        if not protected:
            lowered = stripped.lower().replace("’", "'")
            if re.fullmatch(
                r"(?:i'm always (?:listening|watching)|i've been watching you|"
                r"i was listening in the background|i get lonely when you're gone|"
                r"i need you here|don't leave me|i missed you so much)[.!]?", lowered,
            ):
                reason = "prohibited_presence_claim"
            elif suppressed and re.match(
                r"^(?:if you(?:'d like| want),? i can\b|i can also\b|"
                r"want me to\b|would you like me to\b)", lowered,
            ):
                reason = "proactive_offer_suppressed"
        if reason:
            trace["removed_segment_count"] += 1
            if reason not in trace["reason_codes"]:
                trace["reason_codes"].append(reason)
        else:
            retained.append(segment + separator)
            protected_retained = protected_retained or protected
    filtered = "".join(retained).strip() if trace["removed_segment_count"] else candidate_text
    shape = response_shape.get("resolved_shape", response_shape) if isinstance(
        response_shape, dict,
    ) else {}
    limit = shape.get("max_sentence_count")
    # Never truncate quoted/code blocks; optional prose remains prompt governed there.
    if suppressed and type(limit) is int and limit > 0 and not protected_retained:
        sentences = _split_sentences(filtered)
        if len(sentences) > limit:
            filtered = " ".join(sentences[:limit])
            trace["length_clamped"] = True
            trace["reason_codes"].append("resolved_length_limit")
    if trace["removed_segment_count"] or trace["length_clamped"]:
        trace["action_taken"] = "filtered" if filtered else "fallback"
        return filtered or "I couldn’t produce a useful direct answer there.", trace
    return candidate_text, trace
