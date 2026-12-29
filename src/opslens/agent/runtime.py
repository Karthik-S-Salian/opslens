"""Shared event, message, control and emitter helpers for agent runs."""

from __future__ import annotations

import time
from typing import Any

import orjson
from sqlalchemy import text

from opslens.store.resources import Resources


class Emitter:
    """Coalesces token deltas so run_events stays small."""

    def __init__(self, resources: Resources, run_id: str) -> None:
        self.resources = resources
        self.run_id = run_id
        self.buffer = ""
        self.last_flush = time.monotonic()

    async def flush(self) -> None:
        if not self.buffer:
            return
        chunk, self.buffer = self.buffer, ""
        self.last_flush = time.monotonic()
        await event(self.resources, self.run_id, "token", {"text": chunk})

    async def token(self, text_value: str) -> None:
        self.buffer += text_value
        if len(self.buffer) >= 80 or time.monotonic() - self.last_flush > 0.2:
            await self.flush()

    async def event(self, type_: str, payload: dict[str, Any]) -> None:
        await self.flush()
        await event(self.resources, self.run_id, type_, payload)


async def event(resources: Resources, run_id: str, type_: str, payload: dict[str, Any]) -> None:
    async with resources.db.begin() as conn:
        await conn.execute(
            text(
                "INSERT INTO run_events (run_id, type, payload)"
                " VALUES (:run, :type, CAST(:payload AS jsonb))"
            ),
            {"run": run_id, "type": type_, "payload": orjson.dumps(payload).decode()},
        )


async def message(
    resources: Resources,
    run_id: str,
    role: str,
    content: str,
    tool_calls: list[dict[str, Any]] | None = None,
    tokens_in: int = 0,
    tokens_out: int = 0,
) -> None:
    async with resources.db.begin() as conn:
        await conn.execute(
            text(
                """
                INSERT INTO run_messages (run_id, role, content, tool_calls, tokens_in, tokens_out)
                VALUES (:run, :role, :content, CAST(:calls AS jsonb), :tokens_in, :tokens_out)
                """
            ),
            {
                "run": run_id,
                "role": role,
                "content": content,
                "calls": orjson.dumps(tool_calls).decode() if tool_calls else None,
                "tokens_in": tokens_in,
                "tokens_out": tokens_out,
            },
        )


async def cancelled(resources: Resources, run_id: str) -> bool:
    return bool(await resources.redis.get(f"cancel:{run_id}"))


async def interrupted(resources: Resources, run_id: str) -> bool:
    return bool(await resources.redis.get(f"interrupt:{run_id}"))


async def drain_steer(resources: Resources, run_id: str) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    while raw := await resources.redis.lpop(f"steer:{run_id}"):
        try:
            items.append(orjson.loads(raw))
        except orjson.JSONDecodeError:
            items.append({"text": raw, "interrupt": False})
    return items


async def record_usage(
    resources: Resources, run_id: str, tool_calls: int, tokens_in: int, tokens_out: int
) -> None:
    async with resources.db.begin() as conn:
        await conn.execute(
            text("UPDATE runs SET usage = CAST(:usage AS jsonb) WHERE id = :run"),
            {
                "usage": orjson.dumps(
                    {"tool_calls": tool_calls, "tokens_in": tokens_in, "tokens_out": tokens_out}
                ).decode(),
                "run": run_id,
            },
        )


def coerce_arguments(arguments: dict[str, Any]) -> dict[str, Any]:
    coerced: dict[str, Any] = {}
    for key, value in arguments.items():
        if key in {"minutes_ago", "limit", "k"}:
            try:
                coerced[key] = int(str(value))
            except (TypeError, ValueError):
                continue
        elif isinstance(value, str):
            coerced[key] = value[:500]
        else:
            coerced[key] = value
    return coerced


async def seed_question(resources: Resources, run_id: str, question: str) -> None:
    async with resources.db.begin() as conn:
        await conn.execute(
            text("UPDATE runs SET question = :q WHERE id = :run"), {"q": question, "run": run_id}
        )
