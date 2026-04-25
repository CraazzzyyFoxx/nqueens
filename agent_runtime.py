from __future__ import annotations

import asyncio
import os
import socket
from dataclasses import dataclass
from typing import Any

import aio_pika
from aio_pika import Message
from aio_pika.abc import AbstractIncomingMessage

from protocol import (
    AGENT_REGISTERED,
    EVENT_QUEUE,
    REGISTRATION_QUEUE,
    SESSION_ASSIGN,
    SESSION_CANCEL,
    SESSION_ERROR,
    SESSION_SOLVE,
    SESSION_SOLUTION,
    SESSION_STEP,
    decode_message,
    encode_message,
)
from rpc import RpcClient
from solver_core import is_position_safe, matches_target_color, normalize_placement, serialize_placement


@dataclass
class SessionAssignment:
    session_id: str
    col: int
    size: int
    piece_type: str
    fixed_queens: dict[int, int]
    colors: list[list[str]] | None
    next_agent_queue: str | None


class AgentRuntime:
    def __init__(self) -> None:
        self.rabbitmq_url = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/")
        self.agent_id = os.getenv("AGENT_ID", socket.gethostname())
        self.queue_name = f"nqueens.agent.{self.agent_id}"

        self.connection = None
        self.channel = None
        self.command_queue = None
        self.rpc_client: RpcClient | None = None
        self.registration_task: asyncio.Task[Any] | None = None

        self.assignments: dict[str, SessionAssignment] = {}
        self.cancel_events: dict[str, asyncio.Event] = {}

    async def _connect_with_retry(self):
        last_error: Exception | None = None
        for _ in range(30):
            try:
                return await aio_pika.connect_robust(self.rabbitmq_url)
            except Exception as exc:
                last_error = exc
                await asyncio.sleep(1)

        if last_error is None:
            raise RuntimeError("Failed to connect to RabbitMQ")
        raise last_error

    async def run(self) -> None:
        self.connection = await self._connect_with_retry()
        self.channel = await self.connection.channel()
        await self.channel.set_qos(prefetch_count=32)
        await self.channel.declare_queue(REGISTRATION_QUEUE, durable=False)
        await self.channel.declare_queue(EVENT_QUEUE, durable=False)

        self.command_queue = await self.channel.declare_queue(
            self.queue_name,
            durable=False,
            auto_delete=True,
        )

        self.rpc_client = RpcClient(self.channel)
        await self.rpc_client.start()
        await self.command_queue.consume(self._on_command)

        self.registration_task = asyncio.create_task(self._registration_loop())
        await asyncio.Future()

    async def _registration_loop(self) -> None:
        while True:
            await self._publish_registration()
            await asyncio.sleep(5)

    async def _publish_registration(self) -> None:
        await self.channel.default_exchange.publish(
            Message(
                body=encode_message(
                    {
                        "type": AGENT_REGISTERED,
                        "agent_id": self.agent_id,
                        "queue_name": self.queue_name,
                    }
                )
            ),
            routing_key=REGISTRATION_QUEUE,
        )

    async def _publish_event(self, payload: dict[str, Any]) -> None:
        await self.channel.default_exchange.publish(
            Message(body=encode_message(payload)),
            routing_key=EVENT_QUEUE,
        )

    async def _on_command(self, message: AbstractIncomingMessage) -> None:
        async with message.process(requeue=False):
            payload = decode_message(message.body)
            message_type = payload.get("type")

            if message_type == SESSION_ASSIGN:
                self._handle_assign(payload)
                return

            if message_type == SESSION_CANCEL:
                self._handle_cancel(payload)
                return

            if message_type == SESSION_SOLVE:
                response = await self._handle_solve(payload)
                if message.reply_to and message.correlation_id:
                    await self.channel.default_exchange.publish(
                        Message(
                            body=encode_message(response),
                            correlation_id=message.correlation_id,
                        ),
                        routing_key=message.reply_to,
                    )

    def _handle_assign(self, payload: dict[str, Any]) -> None:
        session_id = payload["session_id"]
        self.assignments[session_id] = SessionAssignment(
            session_id=session_id,
            col=int(payload["col"]),
            size=int(payload["n"]),
            piece_type=payload["piece_type"],
            fixed_queens=normalize_placement(payload.get("fixed_queens")),
            colors=payload.get("colors"),
            next_agent_queue=payload.get("next_agent_queue"),
        )
        self.cancel_events[session_id] = asyncio.Event()

    def _handle_cancel(self, payload: dict[str, Any]) -> None:
        session_id = payload["session_id"]
        cancel_event = self.cancel_events.get(session_id)
        if cancel_event is not None:
            cancel_event.set()

    async def _handle_solve(self, payload: dict[str, Any]) -> dict[str, Any]:
        session_id = payload["session_id"]
        assignment = self.assignments.get(session_id)
        if assignment is None:
            message = f"Agent {self.agent_id} is not assigned to session {session_id}"
            await self._publish_event(
                {
                    "type": SESSION_ERROR,
                    "session_id": session_id,
                    "message": message,
                }
            )
            return {"status": "error", "message": message}

        cancel_event = self.cancel_events.setdefault(session_id, asyncio.Event())

        try:
            await self._solve_assignment(
                assignment=assignment,
                placement=normalize_placement(payload.get("placement")),
                target_color=payload.get("target_color"),
                cancel_event=cancel_event,
            )
        except Exception as exc:
            await self._publish_event(
                {
                    "type": SESSION_ERROR,
                    "session_id": session_id,
                    "message": str(exc),
                }
            )
            return {"status": "error", "message": str(exc)}

        if cancel_event.is_set():
            return {"status": "cancelled"}
        return {"status": "ok"}

    async def _solve_assignment(
        self,
        assignment: SessionAssignment,
        placement: dict[int, int],
        target_color: str | None,
        cancel_event: asyncio.Event,
    ) -> None:
        if cancel_event.is_set():
            return

        fixed_row = assignment.fixed_queens.get(assignment.col)
        if fixed_row is not None:
            if not matches_target_color(assignment.colors, assignment.col, fixed_row, target_color):
                return
            if not is_position_safe(assignment.piece_type, placement, assignment.col, fixed_row):
                return

            next_placement = dict(placement)
            next_placement[assignment.col] = fixed_row
            await self._publish_step(
                assignment=assignment,
                placement=next_placement,
                row=fixed_row,
                tried_count=1,
                is_fixed=True,
            )
            await self._advance(assignment, next_placement, target_color, cancel_event)
            return

        tried_count = 0
        for row in range(assignment.size):
            if cancel_event.is_set():
                return

            tried_count += 1
            if not matches_target_color(assignment.colors, assignment.col, row, target_color):
                continue
            if not is_position_safe(assignment.piece_type, placement, assignment.col, row):
                continue

            next_placement = dict(placement)
            next_placement[assignment.col] = row
            await self._publish_step(
                assignment=assignment,
                placement=next_placement,
                row=row,
                tried_count=tried_count,
                is_fixed=False,
            )
            await self._advance(assignment, next_placement, target_color, cancel_event)

    async def _advance(
        self,
        assignment: SessionAssignment,
        placement: dict[int, int],
        target_color: str | None,
        cancel_event: asyncio.Event,
    ) -> None:
        if cancel_event.is_set():
            return

        if assignment.next_agent_queue is None:
            await self._publish_event(
                {
                    "type": SESSION_SOLUTION,
                    "session_id": assignment.session_id,
                    "col": assignment.col,
                    "placement": serialize_placement(placement),
                }
            )
            return

        response = await self.rpc_client.call(
            assignment.next_agent_queue,
            {
                "type": SESSION_SOLVE,
                "session_id": assignment.session_id,
                "placement": serialize_placement(placement),
                "target_color": target_color,
            },
            timeout=None,
        )

        if response.get("status") == "error":
            raise RuntimeError(response.get("message", "Agent chain failed"))

    async def _publish_step(
        self,
        assignment: SessionAssignment,
        placement: dict[int, int],
        row: int,
        tried_count: int,
        is_fixed: bool,
    ) -> None:
        message = (
            f"Agent {assignment.col} fixed at row {row}"
            if is_fixed
            else f"Agent {assignment.col} placed at row {row}"
        )
        await self._publish_event(
            {
                "type": SESSION_STEP,
                "session_id": assignment.session_id,
                "col": assignment.col,
                "current_row": row,
                "tried_count": tried_count,
                "placement": serialize_placement(placement),
                "message": message,
            }
        )


async def main() -> None:
    agent = AgentRuntime()
    await agent.run()


if __name__ == "__main__":
    asyncio.run(main())
