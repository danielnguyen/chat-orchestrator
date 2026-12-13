from __future__ import annotations

import asyncio
import json
import logging
import re
from typing import Any

import httpx


def _log_completion(result, *, request_id, model):
    # Diagnostics must never change the provider response or expose response text.
    try:
        choices = result.get("choices") or []
        choice = choices[0] if choices else {}
        message = choice.get("message") or {}
        content = message.get("content")
        reasoning = message.get("reasoning_content")
        usage = result.get("usage") or {}
        tool_calls = message.get("tool_calls") or []
        metadata = {
            "request_id": request_id[:128], "model": model[:128],
            "choice_count": len(choices),
            "finish_reason": choice.get("finish_reason") if choice.get("finish_reason") in
                {"stop", "length", "tool_calls", "function_call", "content_filter", None}
                else "unknown",
            "content_type": type(content).__name__,
            "content_characters": len(content) if isinstance(content, str) else None,
            "extracted_characters": len(content) if isinstance(content, str) else 0,
            "reasoning_characters": len(reasoning) if isinstance(reasoning, str) else None,
            "tool_call_count": len(tool_calls),
            "tool_call_names": [
                name if isinstance(name := call.get("function", {}).get("name"), str)
                and re.fullmatch(r"[A-Za-z0-9_-]{1,64}", name) else "unknown"
                for call in tool_calls[:32]
            ],
            "usage": {key: usage.get(key) if type(usage.get(key)) is int else None
                      for key in ("prompt_tokens", "completion_tokens", "total_tokens")},
        }
        logging.getLogger("uvicorn.error.litellm").info(
            "provider_completion %s", json.dumps(metadata, ensure_ascii=True),
        )
    except Exception:
        pass  # Malformed metadata or a logging failure must not break a completion.


class LiteLLMClient:
    def __init__(self, base_url: str, api_key: str | None = None, timeout_ms: int = 30000,
                 search_tool_name: str = "") -> None:
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.timeout = timeout_ms / 1000
        self.search_tool_name = search_tool_name if re.fullmatch(
            r"[A-Za-z0-9_-]{1,120}", search_tool_name,
        ) else ""

    async def chat(
        self,
        *,
        request_id: str,
        model: str,
        messages: list[dict[str, str]],
        tools: list[dict[str, Any]] | None = None,
        response_format: dict[str, Any] | None = None,
        max_completion_tokens: int | None = None,
        reasoning_effort: str | None = None,
        timeout_ms: int | None = None,
    ) -> dict[str, Any]:
        headers = {"Content-Type": "application/json"}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        if request_id:
            headers["X-Request-ID"] = request_id

        payload: dict[str, Any] = {"model": model, "messages": messages}
        if tools:
            payload["tools"] = tools
            payload["tool_choice"] = "auto"
        if response_format is not None:
            payload["response_format"] = response_format
        if max_completion_tokens is not None:
            payload["max_completion_tokens"] = max_completion_tokens
        if reasoning_effort is not None:
            payload["reasoning_effort"] = reasoning_effort
        timeout = self.timeout if timeout_ms is None else timeout_ms / 1000
        async with httpx.AsyncClient(timeout=timeout) as client:
            resp = await client.post(
                f"{self.base_url}/v1/chat/completions",
                headers=headers,
                json=payload,
            )
            resp.raise_for_status()
            result = resp.json()
            _log_completion(result, request_id=request_id, model=model)
            return result

    async def search_public_web(self, *, request_id: str, query: str) -> dict[str, Any]:
        """One bounded named-tool request; no redirects, fallback or automatic retry."""
        if not self.search_tool_name:
            raise ValueError("search_unconfigured")
        headers = {"Content-Type": "application/json", "X-Request-ID": request_id}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        async with asyncio.timeout(5):
            async with httpx.AsyncClient(timeout=5, follow_redirects=False) as client:
                async with client.stream(
                    "POST", f"{self.base_url}/v1/search/{self.search_tool_name}",
                    headers=headers, json={"query": query, "max_results": 5},
                ) as response:
                    response.raise_for_status()
                    content = bytearray()
                    async for chunk in response.aiter_bytes():
                        content.extend(chunk)
                        if len(content) > 65536:
                            raise ValueError("search_result_too_large")
        return json.loads(content)
