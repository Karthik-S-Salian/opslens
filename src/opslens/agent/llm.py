"""LLM clients: Ollama, OpenAI-compatible providers and a scripted fake."""

from __future__ import annotations

import re
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol

import httpx
import orjson

from opslens.config import Settings


@dataclass(slots=True)
class ToolCall:
    name: str
    arguments: dict[str, Any]
    id: str | None = None


@dataclass(slots=True)
class Delta:
    content: str = ""
    tool_calls: list[ToolCall] = field(default_factory=list)
    tokens_in: int = 0
    tokens_out: int = 0
    done: bool = False


class LLM(Protocol):
    async def chat(
        self, messages: Sequence[dict[str, Any]], tools: Sequence[dict[str, Any]]
    ) -> AsyncIterator[Delta]: ...

    async def embed(self, texts: Sequence[str]) -> list[list[float]]: ...

    async def aclose(self) -> None: ...


def _timeout(seconds: float) -> httpx.Timeout:
    return httpx.Timeout(connect=5.0, read=seconds, write=30.0, pool=5.0)


class OllamaLLM:
    def __init__(self, http: httpx.AsyncClient, chat_model: str, embed_model: str) -> None:
        self.http = http
        self.chat_model = chat_model
        self.embed_model = embed_model

    async def chat(
        self, messages: Sequence[dict[str, Any]], tools: Sequence[dict[str, Any]]
    ) -> AsyncIterator[Delta]:
        payload: dict[str, Any] = {
            "model": self.chat_model,
            "messages": list(messages),
            "stream": True,
            "options": {"temperature": 0.1, "num_ctx": 16384},
        }
        if tools:
            payload["tools"] = list(tools)

        async with self.http.stream("POST", "/api/chat", json=payload) as resp:
            resp.raise_for_status()
            async for line in resp.aiter_lines():
                if not line.strip():
                    continue
                chunk = orjson.loads(line)
                message = chunk.get("message") or {}
                calls = []
                for raw in message.get("tool_calls") or []:
                    function = raw.get("function") or {}
                    arguments = function.get("arguments") or {}
                    if isinstance(arguments, str):
                        try:
                            arguments = orjson.loads(arguments)
                        except orjson.JSONDecodeError:
                            arguments = {}
                    if function.get("name"):
                        calls.append(ToolCall(name=function["name"], arguments=arguments))
                content = message.get("content") or ""
                if content or calls or chunk.get("done"):
                    yield Delta(
                        content=content,
                        tool_calls=calls,
                        tokens_in=int(chunk.get("prompt_eval_count") or 0),
                        tokens_out=int(chunk.get("eval_count") or 0),
                        done=bool(chunk.get("done")),
                    )
                if chunk.get("done"):
                    break

    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        if not texts:
            return []
        resp = await self.http.post(
            "/api/embed", json={"model": self.embed_model, "input": list(texts)}
        )
        resp.raise_for_status()
        return resp.json()["embeddings"]

    async def aclose(self) -> None:
        await self.http.aclose()


def openai_messages(messages: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for item in messages:
        role = item.get("role")
        if role == "assistant" and item.get("tool_calls"):
            calls = []
            for index, call in enumerate(item["tool_calls"]):
                function = call.get("function") or {}
                arguments = function.get("arguments")
                if not isinstance(arguments, str):
                    arguments = orjson.dumps(arguments if arguments is not None else {}).decode()
                calls.append(
                    {
                        "id": call.get("id") or f"call_{index}",
                        "type": "function",
                        "function": {
                            "name": function.get("name") or call.get("name") or "",
                            "arguments": arguments,
                        },
                    }
                )
            out.append(
                {
                    "role": "assistant",
                    "content": item.get("content") or "",
                    "tool_calls": calls,
                }
            )
        elif role == "tool":
            out.append(
                {
                    "role": "tool",
                    "tool_call_id": item.get("tool_call_id") or item.get("tool_name") or "call_0",
                    "content": item.get("content") or "",
                }
            )
        else:
            out.append({"role": role, "content": item.get("content") or ""})
    return out


def _parse_call(slot: dict[str, str]) -> ToolCall:
    arguments: Any = {}
    if slot.get("arguments"):
        try:
            arguments = orjson.loads(slot["arguments"])
        except orjson.JSONDecodeError:
            arguments = {}
    if not isinstance(arguments, dict):
        arguments = {}
    return ToolCall(
        name=slot.get("name") or "",
        arguments=arguments,
        id=slot.get("id") or None,
    )


class OpenAICompatLLM:
    def __init__(
        self,
        http: httpx.AsyncClient,
        embed_http: httpx.AsyncClient,
        chat_model: str,
        embed_model: str,
        embed_dim: int | None = None,
    ) -> None:
        self.http = http
        self.embed_http = embed_http
        self.chat_model = chat_model
        self.embed_model = embed_model
        self.embed_dim = embed_dim

    async def chat(
        self, messages: Sequence[dict[str, Any]], tools: Sequence[dict[str, Any]]
    ) -> AsyncIterator[Delta]:
        payload: dict[str, Any] = {
            "model": self.chat_model,
            "messages": openai_messages(messages),
            "stream": True,
            "stream_options": {"include_usage": True},
            "temperature": 0.1,
        }
        if tools:
            payload["tools"] = list(tools)

        calls: dict[int, dict[str, str]] = {}
        emitted = False
        async with self.http.stream("POST", "/chat/completions", json=payload) as resp:
            resp.raise_for_status()
            async for raw_line in resp.aiter_lines():
                line = raw_line.strip()
                if not line or not line.startswith("data:"):
                    continue
                data = line[5:].strip()
                if data == "[DONE]":
                    break
                try:
                    chunk = orjson.loads(data)
                except orjson.JSONDecodeError:
                    continue
                usage = chunk.get("usage") or {}
                tokens_in = int(usage.get("prompt_tokens") or 0)
                tokens_out = int(usage.get("completion_tokens") or 0)
                choices = chunk.get("choices") or []
                if not choices:
                    if tokens_in or tokens_out:
                        yield Delta(tokens_in=tokens_in, tokens_out=tokens_out)
                    continue
                choice = choices[0]
                delta = choice.get("delta") or {}
                content = delta.get("content") or ""
                for raw in delta.get("tool_calls") or []:
                    index = int(raw.get("index", 0))
                    slot = calls.setdefault(index, {"id": "", "name": "", "arguments": ""})
                    if raw.get("id"):
                        slot["id"] = str(raw["id"])
                    function = raw.get("function") or {}
                    if function.get("name"):
                        slot["name"] += str(function["name"])
                    if function.get("arguments"):
                        slot["arguments"] += str(function["arguments"])
                finish = choice.get("finish_reason")
                parsed_calls: list[ToolCall] = []
                if finish:
                    parsed_calls = [_parse_call(slot) for _, slot in sorted(calls.items())]
                    emitted = True
                if content or parsed_calls or finish or tokens_in or tokens_out:
                    yield Delta(
                        content=content,
                        tool_calls=parsed_calls,
                        tokens_in=tokens_in,
                        tokens_out=tokens_out,
                        done=finish is not None,
                    )
        if calls and not emitted:
            yield Delta(
                tool_calls=[_parse_call(slot) for _, slot in sorted(calls.items())], done=True
            )

    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        if not texts:
            return []
        payload: dict[str, Any] = {"model": self.embed_model, "input": list(texts)}
        if self.embed_dim:
            payload["dimensions"] = self.embed_dim
        resp = await self.embed_http.post("/embeddings", json=payload)
        resp.raise_for_status()
        data = resp.json().get("data") or []
        data.sort(key=lambda item: item.get("index", 0))
        return [item["embedding"] for item in data]

    async def aclose(self) -> None:
        if self.embed_http is not self.http:
            await self.embed_http.aclose()
        await self.http.aclose()


def build_llm(settings: Settings) -> LLM:
    if not settings.chat_model or not settings.embed_model:
        raise ValueError("CHAT_MODEL and EMBED_MODEL must be set")
    if settings.llm_provider.lower() in {"openai", "openai-compatible", "compat"}:
        base = settings.llm_base_url.rstrip("/")
        if not base:
            raise ValueError("LLM_BASE_URL is required when LLM_PROVIDER=openai")
        headers = (
            {"Authorization": f"Bearer {settings.llm_api_key}"} if settings.llm_api_key else {}
        )
        http = httpx.AsyncClient(
            base_url=base, headers=headers, timeout=_timeout(settings.llm_timeout_seconds)
        )
        embed_base = (settings.embed_base_url or settings.llm_base_url).rstrip("/")
        embed_key = settings.embed_api_key or settings.llm_api_key
        if embed_base == base and embed_key == settings.llm_api_key:
            embed_http = http
        else:
            embed_headers = {"Authorization": f"Bearer {embed_key}"} if embed_key else {}
            embed_http = httpx.AsyncClient(
                base_url=embed_base,
                headers=embed_headers,
                timeout=_timeout(settings.llm_timeout_seconds),
            )
        return OpenAICompatLLM(
            http,
            embed_http,
            settings.chat_model,
            settings.embed_model,
            embed_dim=settings.embed_dim if settings.embed_dimensions else None,
        )
    return OllamaLLM(
        httpx.AsyncClient(
            base_url=settings.ollama_url, timeout=_timeout(settings.llm_timeout_seconds)
        ),
        settings.chat_model,
        settings.embed_model,
    )


class FakeLLM:
    """Scripted turns; once exhausted, cites whatever tool evidence is in context."""

    def __init__(self, turns: Sequence[Sequence[Delta]], dim: int = 1024) -> None:
        self.turns = list(turns)
        self.calls: list[list[dict[str, Any]]] = []
        self.dim = dim

    async def chat(
        self, messages: Sequence[dict[str, Any]], tools: Sequence[dict[str, Any]]
    ) -> AsyncIterator[Delta]:
        self.calls.append(list(messages))
        if not self.turns:
            yield Delta(content=self._final_answer(messages), done=True)
            return
        for delta in self.turns.pop(0):
            yield delta

    @staticmethod
    def _final_answer(messages: Sequence[dict[str, Any]]) -> str:
        for message in reversed(messages):
            if message.get("role") != "tool":
                continue
            match = re.search(r"evidence_id: ([0-9a-f-]{36})", str(message.get("content", "")))
            if match:
                return (
                    "Observed:\n"
                    "- errors correlate with the failing service and window "
                    f"[ev:{match.group(1)}]\n"
                    "Hypothesis:\n- upstream dependency exhaustion\n"
                    "Next actions:\n- roll back the last deploy if onset matches"
                )
        return "Observed:\n- no tool evidence available\nHypothesis:\n- insufficient data"

    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        # Deterministic bag-of-chars vector: close enough to test plumbing, never used for ranking.
        out = []
        for text in texts:
            vector = [0.0] * self.dim
            for index, char in enumerate(text.encode()[: self.dim]):
                vector[index % self.dim] += (char % 17) / 17
            out.append(vector)
        return out

    async def aclose(self) -> None:
        return None
