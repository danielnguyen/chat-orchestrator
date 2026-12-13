from __future__ import annotations

import json
import logging

import httpx
import pytest
from clients.litellm import LiteLLMClient
from services.capabilities import provider_text


@pytest.mark.asyncio
@pytest.mark.parametrize("model", ["chat_local_best", "chat_voice_openai"])
@pytest.mark.parametrize("content,finish,tool_calls", [
    ("private-answer", "stop", []),
    ("", "length", []),
    (None, "stop", []),
    ([{"type": "text", "text": "private-answer"}], "stop", []),
    ("", "tool_calls", [{"function": {"name": "lookup", "arguments": "private-args"}}]),
    ("", "private-finish", [{"function": {"name": {"secret": "private-name"}}}]),
])
async def test_completion_metadata_preserves_response_and_omits_text(
    monkeypatch, caplog, model, content, finish, tool_calls,
):
    response = {
        "choices": [{"finish_reason": finish, "message": {
            "content": content, "reasoning_content": "private-reasoning",
            "tool_calls": tool_calls,
        }}],
        "usage": {"prompt_tokens": 100, "completion_tokens": 20, "total_tokens": 120,
                  "extra": "private-usage"},
    }

    async def fake_post(self, url, *, json=None, **kwargs):
        assert json == {"model": model, "messages": [{"role": "user", "content": "private"}]}
        return httpx.Response(200, json=response, request=httpx.Request("POST", url))

    monkeypatch.setattr(httpx.AsyncClient, "post", fake_post)
    caplog.set_level(logging.INFO, logger="uvicorn.error.litellm")
    result = await LiteLLMClient("http://provider.local", "private-key").chat(
        request_id="rid", model=model, messages=[{"role": "user", "content": "private"}],
    )
    assert result == response
    records = [r for r in caplog.records if r.name == "uvicorn.error.litellm"]
    assert len(records) == 1
    line = records[0].getMessage()
    assert "private" not in line
    metadata = json.loads(line.removeprefix("provider_completion "))
    assert metadata == {
        "request_id": "rid", "model": model, "choice_count": 1,
        "finish_reason": "unknown" if finish == "private-finish" else finish,
        "content_type": type(content).__name__,
        "content_characters": len(content) if isinstance(content, str) else None,
        "extracted_characters": len(provider_text(response)),
        "reasoning_characters": 17,
        "tool_call_count": len(tool_calls),
        "tool_call_names": (["unknown" if finish == "private-finish" else "lookup"]
                            if tool_calls else []),
        "usage": {"prompt_tokens": 100, "completion_tokens": 20, "total_tokens": 120},
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("response", [None, {}, {"choices": [None]},
                                         {"choices": [{"message": {"content": "ok"}}]}])
async def test_completion_diagnostics_cannot_break_response(monkeypatch, response):
    async def fake_post(self, url, **kwargs):
        return httpx.Response(200, content=json.dumps(response), request=httpx.Request("POST", url))

    def broken_log(*args, **kwargs):
        raise RuntimeError("logging unavailable")

    monkeypatch.setattr(httpx.AsyncClient, "post", fake_post)
    monkeypatch.setattr(logging.getLogger("uvicorn.error.litellm"), "info", broken_log)
    assert await LiteLLMClient("http://provider.local").chat(
        request_id="rid", model="chat_local_best", messages=[],
    ) == response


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
