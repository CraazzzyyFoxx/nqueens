from __future__ import annotations

import asyncio
import uuid
from typing import Any

from aio_pika import Message
from aio_pika.abc import AbstractChannel, AbstractIncomingMessage

from protocol import decode_message, encode_message


class RpcClient:
    def __init__(self, channel: AbstractChannel):
        self.channel = channel
        self.callback_queue = None
        self._futures: dict[str, asyncio.Future[dict[str, Any]]] = {}

    async def start(self) -> None:
        if self.callback_queue is not None:
            return

        self.callback_queue = await self.channel.declare_queue(
            exclusive=True,
            auto_delete=True,
        )
        await self.callback_queue.consume(self._on_response, no_ack=True)

    async def close(self) -> None:
        for future in self._futures.values():
            if not future.done():
                future.cancel()
        self._futures.clear()

    async def _on_response(self, message: AbstractIncomingMessage) -> None:
        correlation_id = message.correlation_id
        if correlation_id is None:
            return

        future = self._futures.pop(correlation_id, None)
        if future is None or future.done():
            return

        future.set_result(decode_message(message.body))

    async def call(
        self,
        queue_name: str,
        payload: dict[str, Any],
        timeout: float | None = None,
    ) -> dict[str, Any]:
        if self.callback_queue is None:
            raise RuntimeError("RPC client is not started")

        correlation_id = uuid.uuid4().hex
        loop = asyncio.get_running_loop()
        future: asyncio.Future[dict[str, Any]] = loop.create_future()
        self._futures[correlation_id] = future

        await self.channel.default_exchange.publish(
            Message(
                body=encode_message(payload),
                reply_to=self.callback_queue.name,
                correlation_id=correlation_id,
            ),
            routing_key=queue_name,
        )

        try:
            if timeout is None:
                return await future
            return await asyncio.wait_for(future, timeout=timeout)
        finally:
            self._futures.pop(correlation_id, None)
