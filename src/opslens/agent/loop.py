"""Run lifecycle: task status transitions around the LangGraph workflow."""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from langgraph.checkpoint.memory import InMemorySaver
from sqlalchemy import text

from opslens.agent.graph import RunDeps, execute_graph
from opslens.agent.llm import LLM
from opslens.agent.runtime import (
    Emitter,
    cancelled,
    coerce_arguments,
    event,
    record_usage,
    seed_question,
)
from opslens.ingest.vl import VictoriaLogs
from opslens.store.resources import Resources

log = logging.getLogger("opslens.agent")

_coerce_arguments = coerce_arguments

__all__ = [
    "_coerce_arguments",
    "cancelled",
    "execute_run",
    "run_task",
    "seed_question",
]


async def run_task(run_id: str, resources: Resources, llm: LLM, checkpointer: Any = None) -> None:
    checkpointer = checkpointer or InMemorySaver()
    try:
        state = await execute_run(run_id, resources, llm, checkpointer)
    except asyncio.CancelledError:
        await asyncio.shield(_finalize(resources, run_id, "cancelled", "cancelled by user"))
        raise
    except Exception as exc:  # noqa: BLE001 - a run must never leave status=running
        log.exception("run %s failed", run_id)
        await asyncio.shield(
            _finalize(resources, run_id, "failed", f"{type(exc).__name__}: {exc}"[:500])
        )
    else:
        await record_usage(
            resources,
            run_id,
            int(state.get("tool_calls_used") or 0),
            int(state.get("tokens_in") or 0),
            int(state.get("tokens_out") or 0),
        )
        outcome = state.get("outcome") or "answered"
        if outcome == "cancelled":
            await _finalize(resources, run_id, "cancelled", "cancelled by user")
        elif outcome == "budget_exceeded":
            await _finalize(resources, run_id, "budget_exceeded")
        else:
            await _finalize(resources, run_id, "answered")


async def _finalize(
    resources: Resources, run_id: str, status: str, error: str | None = None
) -> None:
    async with resources.db.begin() as conn:
        updated = (
            await conn.execute(
                text(
                    """
                    UPDATE runs SET status = :status, stop_reason = :status,
                        ended_at = now(), error = :error
                    WHERE id = :run AND status IN ('queued', 'running')
                    RETURNING id
                    """
                ),
                {"status": status, "error": error, "run": run_id},
            )
        ).first()
    if updated is None:
        return
    await event(resources, run_id, "done", {"status": status, "error": error})
    await resources.redis.delete(f"cancel:{run_id}", f"interrupt:{run_id}")


async def _set_status(resources: Resources, run_id: str, status: str) -> None:
    async with resources.db.begin() as conn:
        await conn.execute(
            text(
                "UPDATE runs SET status = :status,"
                " started_at = COALESCE(started_at, now()) WHERE id = :run"
            ),
            {"status": status, "run": run_id},
        )


async def _load_run(resources: Resources, run_id: str) -> dict[str, Any] | None:
    async with resources.db.connect() as conn:
        row = (
            (
                await conn.execute(
                    text(
                        """
                    SELECT r.id, r.incident_id, r.parent_run_id, r.budget,
                           i.title, i.severity, i.services, i.started_at, i.detected_at
                    FROM runs r JOIN incidents i ON i.id = r.incident_id
                    WHERE r.id = :run
                    """
                    ),
                    {"run": run_id},
                )
            )
            .mappings()
            .first()
        )
    return dict(row) if row else None


async def execute_run(
    run_id: str, resources: Resources, llm: LLM, checkpointer: Any
) -> dict[str, Any]:
    settings = resources.settings
    run = await _load_run(resources, run_id)
    if run is None:
        raise RuntimeError(f"run {run_id} not found")

    await _set_status(resources, run_id, "running")
    emitter = Emitter(resources, run_id)
    await emitter.event("status", {"status": "running"})

    budget = run.get("budget") or {}
    deps = RunDeps(
        resources=resources,
        llm=llm,
        vl=VictoriaLogs(resources.http),
        run_id=run_id,
        org_id=settings.org_id,
        emitter=emitter,
        max_steps=int(budget.get("max_steps") or settings.max_steps),
        max_tools=int(budget.get("max_tool_calls") or settings.max_tool_calls),
        max_seconds=int(budget.get("max_seconds") or settings.max_run_seconds),
    )
    return await execute_graph(deps, run, checkpointer)
