from __future__ import annotations

import asyncio
import os
import time
import uuid
from contextlib import suppress
from dataclasses import dataclass, field
from typing import Any

import aio_pika
from aio_pika import Message
from aio_pika.abc import AbstractIncomingMessage
from fastapi import WebSocket, WebSocketDisconnect

from board import Board
from protocol import (
    AGENT_REGISTERED,
    EVENT_QUEUE,
    REGISTRATION_QUEUE,
    SESSION_ASSIGN,
    SESSION_CANCEL,
    SESSION_DONE,
    SESSION_ERROR,
    SESSION_SOLVE,
    SESSION_SOLUTION,
    SESSION_STEP,
    decode_message,
    encode_message,
)
from rpc import RpcClient
from solver_core import build_agents_info, normalize_placement, placement_rows, serialize_placement

LOCAL_CANCELLED = "__session.cancelled__"
LOCAL_FLUSH = "__session.flush__"
COLOR_FILTER = "color_filter"
BATCH_SIZE = 5000


@dataclass
class AgentRecord:
    agent_id: str
    queue_name: str
    busy: bool = False
    session_id: str | None = None
    last_seen: float = field(default_factory=time.monotonic)


@dataclass
class SessionState:
    session_id: str
    websocket: WebSocket
    board: Board
    task: int
    assigned_agents: list[str]
    raw_params: dict[str, Any]
    events: asyncio.Queue[dict[str, Any]] = field(default_factory=asyncio.Queue)
    pending_solutions: list[dict[str, Any]] = field(default_factory=list)
    all_solutions: list[dict[str, Any]] = field(default_factory=list)
    tried_counts: dict[int, int] = field(default_factory=dict)
    cancelled: asyncio.Event = field(default_factory=asyncio.Event)
    execute_task: asyncio.Task[Any] | None = None
    released: bool = False
    total_steps: int = 0
    broker_msg_count: int = 0
    active_col: int = -1
    last_placement: dict[str, int] = field(default_factory=dict)
    started_at: float = field(default_factory=time.monotonic)
    stop_reason: str | None = None


class SessionOrchestrator:
    def __init__(self) -> None:
        self.rabbitmq_url = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/")
        self.agent_registration_timeout = float(os.getenv("AGENT_REGISTRATION_TIMEOUT", "10"))
        self.cancel_grace_seconds = float(os.getenv("SESSION_CANCEL_TIMEOUT", "2"))
        self.agent_stale_seconds = float(os.getenv("AGENT_STALE_SECONDS", "15"))

        self.connection = None
        self.channel = None
        self.registration_queue = None
        self.event_queue = None
        self.rpc_client: RpcClient | None = None

        self.registered_agents: dict[str, AgentRecord] = {}
        self.active_session: SessionState | None = None
        self.session_lock = asyncio.Lock()
        self.registry_condition = asyncio.Condition()
        self.rabbitmq_connected = False

    async def _connect_with_retry(self):
        last_error: Exception | None = None
        for _ in range(30):
            try:
                return await aio_pika.connect_robust(self.rabbitmq_url)
            except Exception as exc:  # pragma: no cover - exercised in container startup
                last_error = exc
                await asyncio.sleep(1)

        if last_error is None:
            raise RuntimeError("Failed to connect to RabbitMQ")
        raise last_error

    async def connect(self) -> None:
        self.connection = await self._connect_with_retry()
        self.channel = await self.connection.channel()
        await self.channel.set_qos(prefetch_count=128)

        self.registration_queue = await self.channel.declare_queue(REGISTRATION_QUEUE, durable=False)
        self.event_queue = await self.channel.declare_queue(EVENT_QUEUE, durable=False)

        self.rpc_client = RpcClient(self.channel)
        await self.rpc_client.start()

        await self.registration_queue.consume(self._on_registration)
        await self.event_queue.consume(self._on_event)
        self.rabbitmq_connected = True

    async def close(self) -> None:
        if self.rpc_client is not None:
            await self.rpc_client.close()
        if self.connection is not None:
            await self.connection.close()
        self.rabbitmq_connected = False

    async def _publish_to_queue(self, queue_name: str, payload: dict[str, Any]) -> None:
        await self.channel.default_exchange.publish(
            Message(body=encode_message(payload)),
            routing_key=queue_name,
        )

    async def _on_registration(self, message: AbstractIncomingMessage) -> None:
        async with message.process(requeue=False):
            payload = decode_message(message.body)
            if payload.get("type") != AGENT_REGISTERED:
                return

            agent_id = payload["agent_id"]
            queue_name = payload["queue_name"]

            async with self.registry_condition:
                existing = self.registered_agents.get(agent_id)
                busy = existing.busy if existing is not None else False
                session_id = existing.session_id if existing is not None else None
                self.registered_agents[agent_id] = AgentRecord(
                    agent_id=agent_id,
                    queue_name=queue_name,
                    busy=busy,
                    session_id=session_id,
                    last_seen=time.monotonic(),
                )
                self.registry_condition.notify_all()

    def _prune_stale_agents(self) -> None:
        now = time.monotonic()
        stale_agent_ids = [
            agent_id
            for agent_id, record in self.registered_agents.items()
            if not record.busy and now - record.last_seen > self.agent_stale_seconds
        ]
        for agent_id in stale_agent_ids:
            self.registered_agents.pop(agent_id, None)

    async def _on_event(self, message: AbstractIncomingMessage) -> None:
        async with message.process(requeue=False):
            payload = decode_message(message.body)
            session = self.active_session
            if session is None:
                return

            if payload.get("session_id") != session.session_id:
                return

            await session.events.put(payload)

    def _sorted_idle_agents(self) -> list[str]:
        self._prune_stale_agents()
        return sorted(
            agent_id
            for agent_id, record in self.registered_agents.items()
            if not record.busy
        )

    async def _reserve_agents(self, count: int, session_id: str) -> list[str]:
        deadline = time.monotonic() + self.agent_registration_timeout

        async with self.registry_condition:
            while True:
                idle_agents = self._sorted_idle_agents()
                if len(idle_agents) >= count:
                    selected = idle_agents[:count]
                    for agent_id in selected:
                        record = self.registered_agents[agent_id]
                        record.busy = True
                        record.session_id = session_id
                    return selected

                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise RuntimeError(
                        f"Requested N={count}, but only {len(idle_agents)} agents are registered and idle."
                    )

                await asyncio.wait_for(self.registry_condition.wait(), timeout=remaining)

    async def _release_agents(self, session: SessionState) -> None:
        if session.released:
            return

        async with self.registry_condition:
            for agent_id in session.assigned_agents:
                record = self.registered_agents.get(agent_id)
                if record is None:
                    continue
                record.busy = False
                record.session_id = None
            self.registry_condition.notify_all()

        session.released = True

    async def start_session(self, websocket: WebSocket, params: dict[str, Any]) -> SessionState:
        async with self.session_lock:
            if self.active_session is not None:
                raise RuntimeError("Another solve session is already running.")

            board, task = self._build_board(params)
            if board.fixed_queens and not board.validate_fixed_queens():
                raise RuntimeError("Fixed queens attack each other.")

            session_id = uuid.uuid4().hex
            assigned_agents = await self._reserve_agents(board.size, session_id)

            session = SessionState(
                session_id=session_id,
                websocket=websocket,
                board=board,
                task=task,
                assigned_agents=assigned_agents,
                raw_params=params,
            )
            self.active_session = session

        try:
            await self._assign_agents(session)
        except Exception:
            await self._release_agents(session)
            async with self.session_lock:
                if self.active_session is session:
                    self.active_session = None
            raise

        return session

    def _build_board(self, params: dict[str, Any]) -> tuple[Board, int]:
        n = int(params.get("n", 8))
        task = int(params.get("task", 1))
        fixed_queens = normalize_placement(params.get("fixed_queens"))

        board = Board(
            size=n,
            fixed_queens=fixed_queens,
            piece_type=params.get("piece_type", "king"),
        )

        costs = params.get("costs")
        if costs:
            board.costs = costs
        elif params.get("generate_costs"):
            board.generate_costs(seed=params.get("cost_seed"))

        colors = params.get("colors")
        if colors:
            board.colors = colors
        elif params.get("generate_colors"):
            board.generate_colors(
                n_colors=int(params.get("n_colors", 3)),
                seed=params.get("color_seed"),
            )

        return board, task

    async def _assign_agents(self, session: SessionState) -> None:
        for index, agent_id in enumerate(session.assigned_agents):
            next_agent_queue = None
            if index + 1 < len(session.assigned_agents):
                next_agent_id = session.assigned_agents[index + 1]
                next_agent_queue = self.registered_agents[next_agent_id].queue_name

            payload = {
                "type": SESSION_ASSIGN,
                "session_id": session.session_id,
                "col": index,
                "n": session.board.size,
                "piece_type": session.board.piece_type,
                "fixed_queens": serialize_placement(session.board.fixed_queens),
                "colors": session.board.colors,
                "next_agent_queue": next_agent_queue,
            }
            queue_name = self.registered_agents[agent_id].queue_name
            await self._publish_to_queue(queue_name, payload)

    async def stream_session(self, session: SessionState) -> None:
        await session.websocket.send_json(
            {
                "type": "board_info",
                "board": session.board.to_dict(),
                "agents_info": build_agents_info(
                    session.board.size,
                    session.board.fixed_queens,
                    placement=None,
                    tried_counts=session.tried_counts,
                ),
                "broker_msg_count": session.broker_msg_count,
            }
        )

        session.execute_task = asyncio.create_task(self._execute_session(session))
        send_task = asyncio.create_task(self._forward_events(session))
        stop_task = asyncio.create_task(self._listen_for_stop(session))

        try:
            done, pending = await asyncio.wait(
                [send_task, stop_task],
                return_when=asyncio.FIRST_COMPLETED,
            )

            if stop_task in done:
                await self.cancel_session(session)
                await send_task
            elif send_task in done:
                send_task.result()

            for task in pending:
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task
        finally:
            await self.finish_session(session)

    async def _listen_for_stop(self, session: SessionState) -> None:
        while True:
            incoming = await session.websocket.receive_text()
            payload = decode_message(incoming.encode("utf-8"))
            if payload.get("action") == "stop":
                return

    async def _forward_events(self, session: SessionState) -> None:
        try:
            while True:
                event = await session.events.get()
                event_type = event["type"]

                if event_type == COLOR_FILTER:
                    await session.websocket.send_json(event)
                    continue

                if event_type == LOCAL_FLUSH:
                    await self._flush_solution_batch(session)
                    continue

                if event_type == SESSION_STEP:
                    session.total_steps += 1
                    session.broker_msg_count += 1
                    col = int(event["col"])
                    session.active_col = col
                    session.tried_counts[col] = int(event.get("tried_count", 0))
                    session.last_placement = event["placement"]

                    await session.websocket.send_json(
                        {
                            "type": "step",
                            "placement": event["placement"],
                            "active_col": col,
                            "message": event.get("message", f"Agent {col} placed"),
                            "agents_info": build_agents_info(
                                session.board.size,
                                session.board.fixed_queens,
                                placement=event["placement"],
                                tried_counts=session.tried_counts,
                            ),
                            "broker_msg_count": session.broker_msg_count,
                        }
                    )
                    continue

                if event_type == SESSION_SOLUTION:
                    session.broker_msg_count += 1
                    placement = event["placement"]
                    session.last_placement = placement
                    solution = {
                        "index": len(session.all_solutions) + len(session.pending_solutions) + 1,
                        "placement": placement,
                        "cost": session.board.solution_cost(placement),
                    }
                    session.pending_solutions.append(solution)
                    max_solutions = int(session.raw_params.get("max_solutions", 0) or 0)
                    current_total = len(session.all_solutions) + len(session.pending_solutions)
                    if max_solutions > 0 and current_total >= max_solutions:
                        session.stop_reason = "limit"
                        await self.cancel_session(session)
                        await self._flush_solution_batch(session)
                        await session.websocket.send_json(
                            {
                                "type": "done",
                                "placement": session.last_placement,
                                "active_col": -1,
                                "message": self._done_message(session),
                                "total_solutions": len(session.all_solutions),
                                "total_steps": session.total_steps,
                                "agents_info": build_agents_info(
                                    session.board.size,
                                    session.board.fixed_queens,
                                    placement=session.last_placement,
                                    tried_counts=session.tried_counts,
                                ),
                                "broker_msg_count": session.broker_msg_count,
                            }
                        )
                        await session.websocket.send_json(
                            {
                                "type": "report",
                                "text": self._build_report(session),
                                "total_solutions": len(session.all_solutions),
                            }
                        )
                        return
                    if len(session.pending_solutions) >= BATCH_SIZE:
                        await self._flush_solution_batch(session)
                    continue

                if event_type == SESSION_DONE:
                    await self._flush_solution_batch(session)
                    await session.websocket.send_json(
                        {
                            "type": "done",
                            "placement": session.last_placement,
                            "active_col": -1,
                            "message": self._done_message(session),
                            "total_solutions": len(session.all_solutions),
                            "total_steps": session.total_steps,
                            "agents_info": build_agents_info(
                                session.board.size,
                                session.board.fixed_queens,
                                placement=session.last_placement,
                                tried_counts=session.tried_counts,
                            ),
                            "broker_msg_count": session.broker_msg_count,
                        }
                    )
                    await session.websocket.send_json(
                        {
                            "type": "report",
                            "text": self._build_report(session),
                            "total_solutions": len(session.all_solutions),
                        }
                    )
                    return

                if event_type == SESSION_ERROR:
                    await session.websocket.send_json(
                        {
                            "type": "error",
                            "message": event.get("message", "Session failed"),
                        }
                    )
                    return

                if event_type == LOCAL_CANCELLED:
                    return
        except (WebSocketDisconnect, RuntimeError):
            await self.cancel_session(session)
            return

    async def _flush_solution_batch(self, session: SessionState) -> None:
        if not session.pending_solutions:
            return

        batch = session.pending_solutions
        session.pending_solutions = []
        session.all_solutions.extend(batch)

        await session.websocket.send_json(
            {
                "type": "solutions_batch",
                "solutions": batch,
                "message": f"Found {len(session.all_solutions)} solutions...",
                "agents_info": build_agents_info(
                    session.board.size,
                    session.board.fixed_queens,
                    placement=session.last_placement,
                    tried_counts=session.tried_counts,
                ),
                "broker_msg_count": session.broker_msg_count,
            }
        )

    async def _execute_session(self, session: SessionState) -> None:
        try:
            root_agent_id = session.assigned_agents[0]
            root_queue = self.registered_agents[root_agent_id].queue_name

            for color in self._colors_to_try(session.board, session.raw_params.get("target_color")):
                if session.cancelled.is_set():
                    break

                if color is not None:
                    await session.events.put(
                        {
                            "type": COLOR_FILTER,
                            "color": color,
                            "message": f"Searching solutions for color {color}",
                        }
                    )

                response = await self.rpc_client.call(
                    root_queue,
                    {
                        "type": SESSION_SOLVE,
                        "session_id": session.session_id,
                        "placement": {},
                        "target_color": color,
                    },
                    timeout=None,
                )

                if response.get("status") == "error":
                    raise RuntimeError(response.get("message", "Solve failed"))
                if response.get("status") == "cancelled":
                    break

                await session.events.put({"type": LOCAL_FLUSH})

            if session.cancelled.is_set():
                await session.events.put({"type": LOCAL_CANCELLED})
                return

            await session.events.put({"type": SESSION_DONE})
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            await session.events.put(
                {
                    "type": SESSION_ERROR,
                    "message": str(exc),
                }
            )

    def _colors_to_try(self, board: Board, target_color: str | None) -> list[str | None]:
        if board.colors is None:
            return [None]
        if target_color:
            return [target_color]

        seen: list[str] = []
        for column_colors in board.colors:
            for color in column_colors:
                if color not in seen:
                    seen.append(color)
        return seen or [None]

    async def cancel_session(self, session: SessionState) -> None:
        if session.cancelled.is_set():
            return

        session.cancelled.set()
        for agent_id in session.assigned_agents:
            record = self.registered_agents.get(agent_id)
            if record is None:
                continue
            await self._publish_to_queue(
                record.queue_name,
                {
                    "type": SESSION_CANCEL,
                    "session_id": session.session_id,
                },
            )

        if session.execute_task is not None:
            try:
                await asyncio.wait_for(asyncio.shield(session.execute_task), timeout=self.cancel_grace_seconds)
            except asyncio.TimeoutError:
                session.execute_task.cancel()
                with suppress(asyncio.CancelledError):
                    await session.execute_task

        await session.events.put({"type": LOCAL_CANCELLED})

    async def finish_session(self, session: SessionState) -> None:
        if session.execute_task is not None and not session.execute_task.done():
            session.execute_task.cancel()
            with suppress(asyncio.CancelledError):
                await session.execute_task

        await self._release_agents(session)

        async with self.session_lock:
            if self.active_session is session:
                self.active_session = None

    def health_payload(self) -> dict[str, Any]:
        self._prune_stale_agents()
        return {
            "status": "ok" if self.rabbitmq_connected else "degraded",
            "rabbitmq": self.rabbitmq_connected,
            "registered_agents": len(self.registered_agents),
            "active_session": self.active_session.session_id if self.active_session else None,
        }

    def _done_message(self, session: SessionState) -> str:
        elapsed = time.monotonic() - session.started_at
        if session.stop_reason == "limit":
            return f"Done! Reached limit of {len(session.all_solutions)} solutions in {elapsed:.2f}s"
        return f"Done! {len(session.all_solutions)} solutions in {elapsed:.2f}s"

    def _build_report(self, session: SessionState) -> str:
        elapsed = time.monotonic() - session.started_at
        lines = [
            "=" * 60,
            f"REPORT - Task {session.task}",
            "=" * 60,
            f"Board size: {session.board.size}x{session.board.size}",
            f"Total solutions: {len(session.all_solutions)}",
            f"Elapsed: {elapsed:.3f}s",
            f"Messages through broker: {session.broker_msg_count}",
            "",
        ]

        if session.task >= 2 and session.all_solutions:
            sorted_asc = sorted(session.all_solutions, key=lambda item: item["cost"])
            sorted_desc = sorted(session.all_solutions, key=lambda item: item["cost"], reverse=True)

            lines.append("--- Cost ascending ---")
            for index, solution in enumerate(sorted_asc[:10], start=1):
                lines.append(
                    f"  #{index} (cost {solution['cost']}): {placement_rows(solution['placement'], session.board.size)}"
                )
            if len(sorted_asc) > 10:
                lines.append(f"  ... and {len(sorted_asc) - 10} more")

            lines.append("")
            lines.append("--- Cost descending ---")
            for index, solution in enumerate(sorted_desc[:10], start=1):
                lines.append(
                    f"  #{index} (cost {solution['cost']}): {placement_rows(solution['placement'], session.board.size)}"
                )
            if len(sorted_desc) > 10:
                lines.append(f"  ... and {len(sorted_desc) - 10} more")
        else:
            for index, solution in enumerate(session.all_solutions[:10], start=1):
                lines.append(
                    f"  Solution #{index}: {placement_rows(solution['placement'], session.board.size)}"
                )
            if len(session.all_solutions) > 10:
                lines.append(f"  ... and {len(session.all_solutions) - 10} more")

        lines.append("=" * 60)
        return "\n".join(lines)
