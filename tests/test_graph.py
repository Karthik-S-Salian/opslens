from types import SimpleNamespace

from langgraph.checkpoint.memory import InMemorySaver

from opslens.agent import graph as graph_module
from opslens.agent.graph import RunDeps, execute_graph
from opslens.agent.llm import Delta, FakeLLM, ToolCall
from opslens.agent.tools import TOOL_FUNCTIONS, ToolResult


class _Result:
    def __init__(self, rows):
        self.rows = rows

    def all(self):
        return self.rows

    def first(self):
        return self.rows[0] if self.rows else None


class _Conn:
    async def execute(self, statement, params):
        sql = str(statement)
        if "SELECT question FROM runs" in sql:
            return _Result([("why is payment failing?",)])
        if "SELECT id FROM evidence" in sql:
            return _Result([])
        return _Result([])

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False


class _DB:
    def connect(self):
        return _Conn()


class _Emitter:
    def __init__(self, fail_on: str | None = None):
        self.events: list[tuple[str, dict]] = []
        self.tokens = ""
        self.fail_on = fail_on

    async def token(self, text):
        self.tokens += text

    async def flush(self):
        return None

    async def event(self, type_, payload):
        if self.fail_on and type_ == self.fail_on:
            raise RuntimeError("process died mid-step")
        self.events.append((type_, payload))


async def _fake_tool(_ctx, **_kwargs):
    return ToolResult(kind="log", text="payment timeout", ref={}, excerpt="payment timeout")


async def _noop_message(*_args, **_kwargs):
    return None


async def _no_steer(*_args, **_kwargs):
    return []


async def _never(*_args, **_kwargs):
    return False


def _deps(emitter: _Emitter, llm: FakeLLM) -> RunDeps:
    resources = SimpleNamespace(
        settings=SimpleNamespace(org_id="default"),
        db=_DB(),
        redis=SimpleNamespace(),
    )
    return RunDeps(
        resources=resources,
        llm=llm,
        vl=None,
        run_id="run-1",
        org_id="default",
        emitter=emitter,
        max_steps=4,
        max_tools=4,
        max_seconds=60,
    )


async def _setup(monkeypatch):
    async def fake_spikes(*_args, **_kwargs):
        return ToolResult(kind="spike", text="errors up", ref={}, excerpt="errors up")

    async def fake_deploys(*_args, **_kwargs):
        return ToolResult(kind="deploy", text="no deploys", ref={}, excerpt="no deploys")

    async def fake_register(*_args, **kwargs):
        return SimpleNamespace(id="11111111-1111-1111-1111-111111111111", **kwargs)

    monkeypatch.setattr(graph_module, "message", _noop_message)
    monkeypatch.setattr(graph_module, "drain_steer", _no_steer)
    monkeypatch.setattr(graph_module, "cancelled", _never)
    monkeypatch.setattr(graph_module, "interrupted", _never)
    monkeypatch.setattr(graph_module, "register_evidence", fake_register)
    monkeypatch.setattr(graph_module, "get_error_spikes", fake_spikes)
    monkeypatch.setattr(graph_module, "list_deployments", fake_deploys)
    monkeypatch.setitem(TOOL_FUNCTIONS, "search_logs", _fake_tool)


async def test_graph_runs_tool_then_answer(monkeypatch):
    await _setup(monkeypatch)
    llm = FakeLLM(
        [
            [Delta(tool_calls=[ToolCall(name="search_logs", arguments={"service": "payment"})])],
            [Delta(content="Observed: fixed")],
        ]
    )
    emitter = _Emitter()
    run = {"id": "run-1", "parent_run_id": None, "title": "t", "severity": "sev2"}

    state = await execute_graph(_deps(emitter, llm), run, InMemorySaver())

    assert state["outcome"] == "answered"
    assert state["step"] == 2
    assert state["tool_calls_used"] == 1
    assert [type_ for type_, _ in emitter.events] == ["tool_start", "tool_end", "message"]
    tool_message = next(m for m in state["messages"] if m["role"] == "tool")
    assert tool_message["tool_call_id"]


async def test_graph_resumes_from_last_checkpoint_after_failure(monkeypatch):
    await _setup(monkeypatch)
    llm = FakeLLM(
        [
            [Delta(tool_calls=[ToolCall(name="search_logs", arguments={"service": "payment"})])],
            [Delta(content="Observed: fixed")],
        ]
    )
    saver = InMemorySaver()
    run = {"id": "run-1", "parent_run_id": None, "title": "t", "severity": "sev2"}

    failing = _Emitter(fail_on="tool_start")
    try:
        await execute_graph(_deps(failing, llm), run, saver)
    except RuntimeError as exc:
        assert "process died" in str(exc)
    else:  # pragma: no cover - the fake emitter must fail the first attempt
        raise AssertionError("expected first attempt to fail in the tools node")

    recovered = _Emitter()
    state = await execute_graph(_deps(recovered, llm), run, saver)

    assert state["outcome"] == "answered"
    assert state["step"] == 2
    assert state["tool_calls_used"] == 1
    assert [type_ for type_, _ in recovered.events] == ["tool_start", "tool_end", "message"]
    # The agent node before the failure was checkpointed, so it ran only once before resume.
    assert len(llm.turns) == 0
