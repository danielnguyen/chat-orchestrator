from __future__ import annotations

import httpx
import pytest
from clients.litellm import LiteLLMClient


@pytest.mark.asyncio
async def test_litellm_chat_includes_capability_descriptors_as_tools(monkeypatch):
    client = LiteLLMClient("http://provider.local", "secret")
    captured: dict[str, object] = {}
    tools = [
        {
            "type": "function",
            "function": {"name": "draft_local_message", "parameters": {"type": "object"}},
        }
    ]

    async def fake_post(self, url, *, json=None, headers=None, **kwargs):
        captured["url"] = url
        captured["json"] = json
        captured["headers"] = headers
        return httpx.Response(
            200,
            json={"choices": [{"message": {"content": "ok"}}]},
            request=httpx.Request("POST", url),
        )

    monkeypatch.setattr(httpx.AsyncClient, "post", fake_post)

    response = await client.chat(
        request_id="rid",
        model="gpt-test",
        messages=[{"role": "user", "content": "hello"}],
        tools=tools,
    )

    assert response["choices"][0]["message"]["content"] == "ok"
    assert captured["url"] == "http://provider.local/v1/chat/completions"
    assert captured["headers"]["Authorization"] == "Bearer secret"
    assert captured["headers"]["X-Request-ID"] == "rid"
    assert captured["json"] == {
        "model": "gpt-test",
        "messages": [{"role": "user", "content": "hello"}],
        "tools": tools,
        "tool_choice": "auto",
    }


@pytest.mark.asyncio
async def test_litellm_chat_ordinary_payload_is_unchanged_without_optional_fields(
    monkeypatch,
):
    client = LiteLLMClient("http://provider.local")
    captured = {}

    async def fake_post(self, url, *, json=None, headers=None, **kwargs):
        captured.update(url=url, json=json, headers=headers)
        return httpx.Response(
            200,
            json={"choices": [{"message": {"content": "ok"}}]},
            request=httpx.Request("POST", url),
        )

    monkeypatch.setattr(httpx.AsyncClient, "post", fake_post)
    await client.chat(
        request_id="ordinary-request",
        model="ordinary-model",
        messages=[{"role": "user", "content": "ordinary turn"}],
    )

    assert captured["json"] == {
        "model": "ordinary-model",
        "messages": [{"role": "user", "content": "ordinary turn"}],
    }


@pytest.mark.asyncio
async def test_litellm_chat_supports_strict_bounded_classifier_request(monkeypatch):
    client = LiteLLMClient("http://provider.local", timeout_ms=30000)
    captured = {}
    response_format = {
        "type": "json_schema",
        "json_schema": {
            "name": "intent",
            "strict": True,
            "schema": {"type": "object", "additionalProperties": False},
        },
    }

    async def fake_post(self, url, *, json=None, headers=None, **kwargs):
        captured.update(json=json, headers=headers, timeout=self.timeout.read)
        return httpx.Response(
            200,
            json={"choices": [{"message": {"content": "{}"}}]},
            request=httpx.Request("POST", url),
        )

    monkeypatch.setattr(httpx.AsyncClient, "post", fake_post)
    await client.chat(
        request_id="classifier-request",
        model="gpt-5-mini",
        messages=[{"role": "user", "content": "Where did that come from?"}],
        response_format=response_format,
        max_completion_tokens=512,
        reasoning_effort="minimal",
        timeout_ms=3000,
    )

    assert captured == {
        "json": {
            "model": "gpt-5-mini",
            "messages": [
                {"role": "user", "content": "Where did that come from?"}
            ],
            "response_format": response_format,
            "max_completion_tokens": 512,
            "reasoning_effort": "minimal",
        },
        "headers": {
            "Content-Type": "application/json",
            "X-Request-ID": "classifier-request",
        },
        "timeout": 3.0,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["ok", "redirect", "oversized", "invalid_json", "timeout"])
async def test_named_public_search_wire_bounds(monkeypatch, mode):
    import json

    requests = []

    def handle(request):
        requests.append(request)
        assert str(request.url) == "https://proxy.example/v1/search/named-tool"
        assert request.headers["Authorization"] == "Bearer secret"
        assert request.headers["X-Request-ID"] == "rid"
        assert json.loads(request.content) == {"query": "Artemis news", "max_results": 5}
        if mode == "timeout":
            raise httpx.ReadTimeout("private error")
        if mode == "redirect":
            return httpx.Response(307, headers={"location": "https://other.example"})
        if mode == "oversized":
            return httpx.Response(200, content=b"x" * 65537)
        if mode == "invalid_json":
            return httpx.Response(200, content=b"not json")
        return httpx.Response(200, json={"results": []})

    client_type = httpx.AsyncClient

    def client_factory(**kwargs):
        assert kwargs["timeout"] == 5 and kwargs["follow_redirects"] is False
        return client_type(**kwargs, transport=httpx.MockTransport(handle))

    monkeypatch.setattr(httpx, "AsyncClient", client_factory)
    client = LiteLLMClient("https://proxy.example/", "secret", search_tool_name="named-tool")
    if mode == "ok":
        assert await client.search_public_web(request_id="rid", query="Artemis news") == {
            "results": [],
        }
    else:
        with pytest.raises((httpx.HTTPError, ValueError)):
            await client.search_public_web(request_id="rid", query="Artemis news")
    assert len(requests) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["", "../other", "name?key=secret", "https://other.example"])
async def test_invalid_search_configuration_never_sends(monkeypatch, name):
    def forbidden(**kwargs):
        pytest.fail("unconfigured search created an HTTP client")

    monkeypatch.setattr(httpx, "AsyncClient", forbidden)
    client = LiteLLMClient("https://proxy.example", search_tool_name=name)
    assert client.search_tool_name == ""
    with pytest.raises(ValueError, match="search_unconfigured"):
        await client.search_public_web(request_id="rid", query="Artemis news")
