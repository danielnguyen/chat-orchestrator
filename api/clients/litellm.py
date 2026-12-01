from __future__ import annotations

import asyncio
import json
import re
from typing import Any

import httpx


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
            return resp.json()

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
