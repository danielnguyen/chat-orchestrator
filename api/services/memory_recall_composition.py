from __future__ import annotations

import math
import re
from copy import deepcopy
from typing import Any
from uuid import UUID

SUPPRESSED_STATES = {"suppressed", "demoted", "forgotten_or_demoted", "retracted"}


def _clean_text(value: Any, *, limit: int = 500) -> str | None:
    if not isinstance(value, str):
        return None
    cleaned = " ".join(value.strip().split())
    return cleaned[:limit] if cleaned else None



def _source_ref(value: Any) -> dict[str, str] | None:
    if not isinstance(value, dict):
        return None
    ref_type = _clean_text(value.get("ref_type"), limit=64)
    ref_id = _clean_text(value.get("ref_id"), limit=160)
    if not ref_type or not ref_id:
        return None
    return {"ref_type": ref_type, "ref_id": ref_id}



def _source_refs(value: Any, *, limit: int = 6) -> list[dict[str, str]]:
    if not isinstance(value, list):
        return []
    refs: list[dict[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for item in value:
        ref = _source_ref(item)
        if ref is None:
            continue
        key = (ref["ref_type"], ref["ref_id"])
        if key not in seen:
            seen.add(key)
            refs.append(ref)
        if len(refs) >= limit:
            break
    return refs


def admit_verified_saves(
    retrieval_bundle: dict[str, Any], *, request_id: str, conversation_id: str,
    owner_id: str, permitted: bool,
) -> dict[str, Any]:
    """Consume only the typed v2 shortlist under the effective request's restrictions."""
    working = deepcopy(retrieval_bundle)
    bundle = working.get("bundle")
    if not isinstance(bundle, dict):
        return working
    raw = bundle.pop("verified_saves", None)
    if not (permitted and working.get("request_id") == request_id
            and working.get("conversation_id") == conversation_id and isinstance(raw, list)):
        return working
    saves = []
    seen = set()
    for item in raw[:3]:
        if not isinstance(item, dict) or item.get("owner_id") != owner_id:
            continue
        mid = item.get("memory_id")
        try:
            if not isinstance(mid, str) or str(UUID(mid)) != mid:
                continue
        except ValueError:
            continue
        summary = item.get("summary")
        digest = item.get("version_digest")
        paths = item.get("matched_by")
        score = item.get("semantic_score")
        refs = item.get("source_refs")
        if (mid in seen or not isinstance(summary, str) or not summary.strip()
                or len(summary) > 4000 or not isinstance(digest, str)
                or re.fullmatch(r"[0-9a-f]{64}", digest) is None
                or not isinstance(item.get("memory_type"), str) or not item["memory_type"].strip()
                or not isinstance(paths, list) or not 1 <= len(paths) <= 2
                or any(path not in ("keyword", "semantic") for path in paths)
                or len(paths) != len(set(paths))
                or not isinstance(refs, list) or not 1 <= len(refs) <= 50
                or any(not isinstance(ref, dict) or _source_ref(ref) is None for ref in refs)):
            continue
        if "semantic" in paths:
            if not isinstance(score, (int, float)) or isinstance(score, bool):
                continue
            # BMS scores are ranking metadata, not a second admission threshold.
            try:
                finite_score = math.isfinite(score)
            except OverflowError:
                finite_score = False
            if not finite_score:
                continue
        elif score is not None:
            continue
        saves.append({key: deepcopy(item[key]) for key in (
            "memory_id", "owner_id", "memory_type", "summary", "version_digest",
            "matched_by", "source_refs",
        )} | {"semantic_score": score})
        seen.add(mid)
    bundle["verified_saves"] = saves
    return working


def project_memory_search(
    response: dict[str, Any], *, request_id: str, owner_id: str,
    conversation_id: str, retrieval: dict[str, Any] | None,
) -> dict[str, Any]:
    """Project the policy-filtered BMS search without a second selection or profile decision."""
    if (response.get("request_id") != request_id
            or response.get("conversation_id") != conversation_id
            or not isinstance(response.get("bundle"), dict)):
        raise ValueError("memory_search_response_invalid")
    bundle = response["bundle"]
    items = []
    for collection in ("semantic", "artifact_refs", "verified_saves"):
        values = bundle.get(collection, [])
        if not isinstance(values, list):
            raise ValueError("memory_search_response_invalid")
        for item in values[:8]:
            if not isinstance(item, dict):
                raise ValueError("memory_search_response_invalid")
            saved = collection == "verified_saves"
            if item.get("owner_id", owner_id) != owner_id:
                continue
            if collection == "semantic":
                if (item.get("owner_id") != owner_id
                        or item.get("evidence_role") != "canonical"
                        or ((retrieval or {}).get("scope", "conversation") == "conversation"
                            and item.get("conversation_id") != conversation_id)):
                    continue
            if item.get("durable_status") in SUPPRESSED_STATES:
                continue
            if not saved and item.get("source_availability") not in {"available", "not_applicable"}:
                continue
            text = item.get("summary") if saved else item.get("content") or item.get("snippet")
            refs = _source_refs(item.get("source_refs")) if saved else _source_refs([
                item.get("source_ref") or {
                    "ref_type": "artifact", "ref_id": item.get("artifact_id")}
            ])
            if not isinstance(text, str) or not text.strip() or not refs:
                continue
            items.append({
                "text": text[:1000], "source_refs": refs,
                "kind": "verified_save" if saved else collection,
                "id": item.get("memory_id") if saved else item.get("message_id")
                or item.get("artifact_id"),
                **{key: item[key] for key in (
                    "role", "freshness_state", "durable_status", "speaker_profile_ref",
                    "version_digest",
                ) if key in item},
            })
    return {"status": "ok", "items": items}
