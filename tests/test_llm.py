import json

import httpx

from opslens.agent.graph import _after_agent, psycopg_dsn
from opslens.agent.llm import OpenAICompatLLM, openai_messages
from opslens.agent.retriever import HYBRID_SQL, HybridChunkRetriever
from opslens.agent.tools import ToolContext, search_runbooks


def _sse(*chunks: dict | str) -> bytes:
    lines = []
    for chunk in chunks:
        data = chunk if isinstance(chunk, str) else json.dumps(chunk)
        lines.append(f"data: {data}\n\n")
    return "".join(lines).encode()


async def test_openai_messages_translates_tool_round_trip():
    messages = [
        {"role": "system", "content": "sys"},
        {"role": "user", "content": "why?"},
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call_abc",
                    "type": "function",
                    "function": {"name": "search_logs", "arguments": {"service": "payment"}},
                }
            ],
        },
        {
            "role": "tool",
            "tool_name": "search_logs",
            "tool_call_id": "call_abc",
            "content": "evidence_id: 123",
        },
    ]

    out = openai_messages(messages)

    assert out[0] == {"role": "system", "content": "sys"}
    call = out[2]["tool_calls"][0]
    assert call["id"] == "call_abc"
    assert call["function"]["name"] == "search_logs"
    assert json.loads(call["function"]["arguments"]) == {"service": "payment"}
    assert out[3] == {
        "role": "tool",
        "tool_call_id": "call_abc",
        "content": "evidence_id: 123",
    }


async def test_openai_stream_accumulates_fragmented_tool_calls_and_usage():
    body = _sse(
        {
            "choices": [
                {
                    "delta": {
                        "tool_calls": [
                            {
                                "index": 0,
                                "id": "call_1",
                                "function": {"name": "search_logs", "arguments": '{"serv'},
                            }
                        ]
                    }
                }
            ]
        },
        {
            "choices": [
                {
                    "delta": {
                        "tool_calls": [{"index": 0, "function": {"arguments": 'ice": "payment"}'}}]
                    }
                }
            ]
        },
        {"choices": [{"delta": {}, "finish_reason": "tool_calls"}]},
        {"choices": [], "usage": {"prompt_tokens": 12, "completion_tokens": 7}},
        "[DONE]",
    )

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=body, headers={"content-type": "text/event-stream"})

    http = httpx.AsyncClient(base_url="https://llm.test/v1", transport=httpx.MockTransport(handler))
    llm = OpenAICompatLLM(http, http, "test-model", "test-embed")

    deltas = [delta async for delta in llm.chat([{"role": "user", "content": "hi"}], [])]
    calls = [call for delta in deltas for call in delta.tool_calls]
    assert len(calls) == 1
    assert calls[0].id == "call_1"
    assert calls[0].name == "search_logs"
    assert calls[0].arguments == {"service": "payment"}
    assert max(delta.tokens_in for delta in deltas) == 12
    assert max(delta.tokens_out for delta in deltas) == 7
    await llm.aclose()


async def test_openai_embed_sorts_by_index():
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path.endswith("/embeddings")
        payload = json.loads(request.content)
        assert payload == {"model": "test-embed", "input": ["a", "b"], "dimensions": 4}
        return httpx.Response(
            200,
            json={
                "data": [
                    {"index": 1, "embedding": [2.0, 2.0]},
                    {"index": 0, "embedding": [1.0, 1.0]},
                ]
            },
        )

    http = httpx.AsyncClient(base_url="https://llm.test/v1", transport=httpx.MockTransport(handler))
    llm = OpenAICompatLLM(http, http, "test-model", "test-embed", embed_dim=4)

    assert await llm.embed(["a", "b"]) == [[1.0, 1.0], [2.0, 2.0]]
    await llm.aclose()


def test_build_llm_requires_models_and_base_url():
    from opslens.agent.llm import build_llm
    from opslens.config import Settings

    try:
        build_llm(Settings(chat_model="m", embed_model="e", llm_base_url=""))
    except ValueError as exc:
        assert "LLM_BASE_URL" in str(exc)
    else:
        raise AssertionError("expected missing LLM_BASE_URL to fail")

    try:
        build_llm(Settings(chat_model="", embed_model="", llm_base_url="https://x"))
    except ValueError as exc:
        assert "CHAT_MODEL" in str(exc)
    else:
        raise AssertionError("expected missing models to fail")


def test_psycopg_dsn_strips_asyncpg_driver():
    assert psycopg_dsn("postgresql+asyncpg://u:p@h:5432/db") == "postgresql://u:p@h:5432/db"
    assert psycopg_dsn("postgresql://u:p@h:5432/db") == "postgresql://u:p@h:5432/db"


def test_after_agent_routing():
    assert _after_agent({"pending_calls": [{"name": "search_logs"}]}) == "tools"
    assert _after_agent({"pending_calls": []}) == "__end__"
    assert _after_agent({"outcome": "answered", "pending_calls": [{}]}) == "__end__"


class _Result:
    def __init__(self, rows):
        self.rows = rows

    def mappings(self):
        return self

    def all(self):
        return self.rows


class _Conn:
    def __init__(self, rows, captured):
        self.rows = rows
        self.captured = captured

    async def execute(self, statement, params):
        self.captured.append((str(statement), params))
        return _Result(self.rows)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False


class _DB:
    def __init__(self, rows, captured):
        self.rows = rows
        self.captured = captured

    def connect(self):
        return _Conn(self.rows, self.captured)


class _LLM:
    async def embed(self, texts):
        return [[0.5] * 4 for _ in texts]


async def test_hybrid_retriever_returns_documents_and_passes_params():
    captured: list[tuple[str, dict]] = []
    rows = [
        {
            "id": "11111111-1111-1111-1111-111111111111",
            "content": "restart the pool",
            "title": "Payment Runbook",
            "kind": "runbook",
            "score": 0.03,
        }
    ]

    class _Resources:
        db = _DB(rows, captured)

    retriever = HybridChunkRetriever(
        resources=_Resources(),
        llm=_LLM(),
        org_id="default",
        kinds=("runbook",),
        k=3,
    )
    docs = await retriever.ainvoke("pool timeout")

    assert len(docs) == 1
    assert docs[0].page_content == "restart the pool"
    assert docs[0].metadata["id"] == rows[0]["id"]
    assert docs[0].metadata["title"] == "Payment Runbook"
    assert docs[0].metadata["kind"] == "runbook"
    sql, params = captured[0]
    assert "embedding <=> CAST(:vec AS halfvec)" in sql
    assert "websearch_to_tsquery" in sql
    assert params["org"] == "default"
    assert params["kinds"] == ["runbook"]
    assert params["k"] == 3
    assert params["candidates"] == 50
    assert params["rrf"] == 60


def test_hybrid_sql_fuses_semantic_and_lexical_branches():
    assert "UNION ALL" in HYBRID_SQL
    assert "sum(1.0 / (:rrf + f.rn))" in HYBRID_SQL
    assert "embedding <=> CAST(:vec AS halfvec)" in HYBRID_SQL
    assert "tsv @@ websearch_to_tsquery" in HYBRID_SQL


async def test_search_runbooks_uses_hybrid_retriever(monkeypatch):
    captured: list[tuple[str, dict]] = []
    rows = [
        {
            "id": "11111111-1111-1111-1111-111111111111",
            "content": "remediate",
            "title": "Runbook",
            "kind": "runbook",
            "score": 0.02,
        }
    ]

    class _Resources:
        db = _DB(rows, captured)

    class _VL:
        async def query(self, *_args, **_kwargs):
            return []

    ctx = ToolContext(
        resources=_Resources(),
        llm=_LLM(),
        vl=_VL(),
        run_id="run-1",
        org_id="default",
    )
    result = await search_runbooks(ctx, "pool timeout", k=2)

    assert result.kind == "doc"
    assert "[runbook] Runbook" in result.text
    assert result.ref["documents"] == ["Runbook"]
    assert captured[0][1]["k"] == 2
