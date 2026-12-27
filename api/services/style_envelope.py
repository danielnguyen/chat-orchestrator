from __future__ import annotations

from typing import Any

from models import StyleEnvelope, StyleEnvelopeOverride

VOICE_SURFACES = {"voice", "car", "alexa"}
TEXT_COMPACT_SURFACES = {"telegram"}


def _normalize_surface_type(value: str | None) -> str | None:
    if not value:
        return None
    normalized = value.strip().lower().replace("-", "_").replace(" ", "_")
    if normalized in {"", "unknown"}:
        return None
    return normalized


def _override_from_mapping(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict):
        return {}
    override = StyleEnvelopeOverride.model_validate(value)
    return override.model_dump(exclude_none=True)


def style_trace_metadata(
    *,
    resolved_envelope: StyleEnvelope,
    source_fields: list[str],
    guidance_flags: dict[str, Any],
    recognized_profile_fields: list[str],
    recognized_request_fields: list[str],
    included: bool,
) -> dict[str, Any]:
    return {
        "attempted": True,
        "status": "included" if included else "not_requested",
        "included": included,
        "source_fields": source_fields,
        "recognized_profile_fields": recognized_profile_fields,
        "recognized_request_fields": recognized_request_fields,
        "guidance_flags": guidance_flags,
        "resolved_envelope": resolved_envelope.model_dump(),
        "omission_reason": None if included else "no_style_signal",
    }


def resolve_style_envelope(
    payload: dict[str, Any], profile: dict[str, Any], *, profile_expression_allowed: bool = False,
) -> tuple[StyleEnvelope, dict[str, Any]]:
    surface_context = payload.get("surface_context") or {}
    if not isinstance(surface_context, dict):
        surface_context = {}
    requested_style = _override_from_mapping(surface_context.get("style_envelope"))
    profile_style = _override_from_mapping(profile.get("response_style"))

    resolved = StyleEnvelope()
    source_fields: list[str] = []

    if profile_style:
        resolved = resolved.model_copy(update=profile_style)
        source_fields.append("profile.response_style")

    surface_type = _normalize_surface_type(surface_context.get("surface_type"))
    if surface_type is None:
        surface_type = _normalize_surface_type(payload.get("surface"))
    interaction_mode = surface_context.get("interaction_mode")
    spoken_output = surface_context.get("spoken_output")
    active_task_mode = bool(surface_context.get("active_task_mode"))
    saved_playfulness = profile_style.get("playfulness_budget")
    profile_expression_allowed = (
        profile_expression_allowed is True and saved_playfulness in {"low", "medium"}
        and requested_style.get("playfulness_budget") != "none" and not active_task_mode
    )

    if interaction_mode is None and surface_type in VOICE_SURFACES:
        interaction_mode = "voice_mediated"
    if spoken_output is None and (
        interaction_mode == "voice_mediated" or surface_type in VOICE_SURFACES
    ):
        spoken_output = True
    spoken_output = bool(spoken_output) if spoken_output is not None else False

    heuristic_updates: dict[str, Any] = {}
    guidance_flags = {
        "text_compact": surface_type in TEXT_COMPACT_SURFACES and not spoken_output,
        "spoken_output": spoken_output,
        "active_task_mode": active_task_mode,
        "profile_expression_allowed": profile_expression_allowed,
    }

    if guidance_flags["text_compact"]:
        heuristic_updates.update({"sentence_length": "medium", "formality_range": "neutral"})
        source_fields.append("surface_context.surface_type")

    if spoken_output:
        heuristic_updates.update(
            {
                "sentence_length": "short",
                "playfulness_budget": saved_playfulness if profile_expression_allowed else "none",
                "analogy_density": "none",
                "technical_density": "low",
            }
        )
        source_fields.append("surface_context.spoken_output")

    if active_task_mode:
        heuristic_updates.update(
            {
                "directness": "high",
                "sentence_length": "short",
                "playfulness_budget": "none",
                "analogy_density": "none",
                "technical_density": "low",
            }
        )
        source_fields.append("surface_context.active_task_mode")

    if heuristic_updates:
        resolved = resolved.model_copy(update=heuristic_updates)

    if requested_style:
        resolved = resolved.model_copy(update=requested_style)
        source_fields.append("surface_context.style_envelope")

    if saved_playfulness == "none":
        resolved = resolved.model_copy(update={"playfulness_budget": "none"})
    elif profile_expression_allowed:
        resolved = resolved.model_copy(update={
            "playfulness_budget": ("low" if requested_style.get("playfulness_budget") == "low"
                                   else saved_playfulness),
        })

    included = bool(profile_style or heuristic_updates or requested_style)
    trace = style_trace_metadata(
        resolved_envelope=resolved,
        source_fields=source_fields,
        guidance_flags=guidance_flags,
        recognized_profile_fields=sorted(profile_style.keys()),
        recognized_request_fields=sorted(requested_style.keys()),
        included=included,
    )
    return resolved, trace


def clamp_style_envelope(
    envelope: StyleEnvelope,
    trace: dict[str, Any],
    situated_presence: dict[str, Any] | None,
    situated_trace: dict[str, Any] | None,
) -> tuple[StyleEnvelope, dict[str, Any]]:
    if not isinstance(situated_presence, dict):
        return envelope, trace

    before = envelope.model_dump()
    updates: dict[str, Any] = {}
    humor_allowed = situated_presence.get("humor_allowed") is True
    playfulness = envelope.playfulness_budget
    expression_allowed = trace.get("guidance_flags", {}).get("profile_expression_allowed") is True
    if not humor_allowed and not expression_allowed:
        updates["playfulness_budget"] = "none"
    elif playfulness == "medium" and not expression_allowed:
        updates["playfulness_budget"] = "low"

    challenge = situated_presence.get("challenge_allowed")
    if challenge == "none":
        updates["challenge_sharpness"] = "soft"
    elif challenge == "low" and envelope.challenge_sharpness == "direct":
        updates["challenge_sharpness"] = "balanced"

    posture = situated_presence.get("response_posture")
    if posture == "tactical":
        updates.update(
            {
                "sentence_length": "short",
                "analogy_density": "none",
                "playfulness_budget": "none",
            }
        )
    elif posture in {"brief", "silent_or_minimal"}:
        updates.update({"sentence_length": "short", "analogy_density": "none"})

    resolved = envelope.model_copy(update=updates)
    after = resolved.model_dump()
    trace_out = dict(trace)
    trace_out["resolved_envelope"] = after
    trace_out["included"] = True
    trace_out["status"] = "included"
    trace_out["omission_reason"] = None
    trace_out["situated_presence_clamp"] = {
        "applied": True,
        "policy_status": (situated_trace or {}).get("status"),
        "fallback_status": (situated_trace or {}).get("fallback_status"),
        "before": before,
        "after": after,
        "changed_fields": sorted(
            field for field, value in after.items() if before.get(field) != value
        ),
    }
    return resolved, trace_out


def build_style_guidance_block(envelope: StyleEnvelope, trace: dict[str, Any]) -> str:
    if not trace.get("included"):
        return ""

    flags = trace.get("guidance_flags", {}) if isinstance(trace, dict) else {}
    lines: list[str] = []

    if flags.get("text_compact"):
        lines.append(
            "- Keep the response compact and easy to scan in text without using "
            "speech-style phrasing."
        )
    if flags.get("spoken_output"):
        lines.append(
            "- Write for spoken delivery with short, speakable sentences and minimal formatting."
        )
    if flags.get("active_task_mode"):
        lines.append("- Lead with the answer, keep cognitive load low, and avoid optional detours.")

    if envelope.directness == "high":
        lines.append("- Be direct and decisive.")
    elif envelope.directness == "low":
        lines.append("- Use a gentler, less forceful tone.")

    if envelope.sentence_length == "short" and not flags.get("spoken_output"):
        lines.append("- Prefer short sentences.")
    elif envelope.sentence_length == "medium" and not flags.get("text_compact"):
        lines.append("- Keep sentences moderately concise.")

    if envelope.analogy_density == "none":
        lines.append("- Avoid analogies unless they are necessary.")
    elif envelope.analogy_density == "low":
        lines.append("- Use analogies sparingly.")

    if envelope.technical_density == "low":
        lines.append("- Keep technical detail light unless it is necessary for the answer.")
    elif envelope.technical_density == "high":
        lines.append("- Include technical detail when it materially helps.")

    if flags.get("profile_expression_allowed"):
        frequency = "Occasional" if envelope.playfulness_budget == "low" else "More frequent"
        lines.append(
            f"- {frequency} in-character wit within the requested answer is permitted; "
            "do not force jokes or add asides."
        )
    elif envelope.playfulness_budget == "none":
        lines.append("- Skip playful flourishes.")
    elif envelope.playfulness_budget == "medium":
        lines.append("- Light playfulness is acceptable when it fits the user request.")

    if envelope.repetition_sensitivity == "high":
        lines.append("- Avoid repeated framing and repeated conclusions.")

    if not lines:
        return ""
    return "Style guidance:\n" + "\n".join(dict.fromkeys(lines))
