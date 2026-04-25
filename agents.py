"""
Модуль agents.py — Автономные агенты, брокер сообщений, шина логов.

Архитектура:
- Каждая фигура = один агент (QueenAgent), привязанный к колонке
- Агенты НЕ знают друг друга — у них нет ссылок на соседей
- Вся коммуникация идёт через MessageBroker:
    агент говорит брокеру «отправь правому соседу»,
    брокер знает топологию и доставляет сообщение
- Board (среда) — агент спрашивает «безопасна ли клетка?»
- MessageLog — лог всех сообщений для визуализации
"""

from __future__ import annotations
from dataclasses import dataclass, field
from typing import Optional, Generator
from board import Board


@dataclass
class Message:
    """
    Сообщение между агентами.

    Атрибуты:
        sender: колонка отправителя
        recipient: колонка получателя (-1 = broadcast)
        msg_type: тип сообщения
        data: дополнительные данные
    """
    sender: int
    recipient: int
    msg_type: str
    data: dict = field(default_factory=dict)


class MessageLog:
    """Лог всех сообщений — для отчёта и визуализации."""

    def __init__(self):
        self._messages: list[Message] = []

    def append(self, message: Message) -> None:
        self._messages.append(message)

    def get_log(self) -> list[Message]:
        return list(self._messages)

    def clear(self) -> None:
        self._messages.clear()

    @property
    def count(self) -> int:
        return len(self._messages)


class MessageBroker:
    """
    Брокер сообщений — маршрутизатор между агентами.

    Знает топологию (кто чей сосед), но НЕ управляет агентами.
    Агенты отправляют сообщения через брокер:
        broker.send(self.col, "right", "activate", data)
    Брокер находит получателя и вызывает его handle_message().

    Агент не знает:
    - Кто его соседи (только «left» / «right» как направление)
    - Сколько агентов в системе
    - ID соседей
    """

    def __init__(self, log: MessageLog):
        self._agents: dict[int, QueenAgent] = {}
        self._topology: dict[int, dict[str, Optional[int]]] = {}
        self.log = log

    def register(self, agent: QueenAgent, left: Optional[int] = None, right: Optional[int] = None) -> None:
        """Регистрирует агента и его связи с соседями."""
        self._agents[agent.col] = agent
        self._topology[agent.col] = {"left": left, "right": right}

    def has_neighbor(self, col: int, direction: str) -> bool:
        """Есть ли сосед в указанном направлении?"""
        return self._topology.get(col, {}).get(direction) is not None

    def send(
        self,
        sender_col: int,
        direction: str,
        msg_type: str,
        data: Optional[dict] = None,
    ) -> Generator[dict, None, None]:
        """
        Отправляет сообщение соседу через брокер.

        Args:
            sender_col: колонка отправителя
            direction: "left" или "right"
            msg_type: тип сообщения
            data: данные сообщения

        Yields:
            События от получателя (шаги, решения)
        """
        neighbor_col = self._topology.get(sender_col, {}).get(direction)
        if neighbor_col is None:
            return

        msg = Message(
            sender=sender_col,
            recipient=neighbor_col,
            msg_type=msg_type,
            data=data or {},
        )
        self.log.append(msg)

        neighbor = self._agents[neighbor_col]
        yield from neighbor.handle_message(msg)


class QueenAgent:
    """
    Автономный агент-фигура.

    Агент знает только:
    - self.col — свою колонку
    - self.board — среду (доску), чтобы спросить «безопасна ли клетка?»
    - self.broker — брокер, чтобы отправить сообщение соседу

    Агент НЕ знает:
    - Кто его соседи (ID, количество)
    - Где стоят другие фигуры
    - Архитектуру системы

    Протокол сообщений:
    - "activate": сосед просит начать/продолжить поиск
    - "placed": агент разместился (лог)
    - "backtrack": агент откатился (лог)
    - "solution": найдено решение (последний агент)
    """

    def __init__(self, col: int, board: Board, broker: MessageBroker):
        self.col = col
        self.board = board
        self.broker = broker
        self.current_row: Optional[int] = None
        self.is_fixed: bool = False
        self.tried_rows: set = set()

    def get_info(self) -> dict:
        """Состояние агента для визуализации."""
        if self.is_fixed:
            status = "fixed"
        elif self.current_row is not None:
            status = "placed"
        else:
            status = "idle"
        return {
            "col": self.col,
            "status": status,
            "current_row": self.current_row,
            "tried_count": len(self.tried_rows),
        }

    def handle_message(self, msg: Message) -> Generator[dict, None, None]:
        """
        Обработка входящего сообщения от соседа (через брокер).
        Единственная точка входа — агент реагирует на сообщения.
        """
        if msg.msg_type == "activate":
            yield from self._solve(msg.data.get("target_color"))

    def start(self, target_color: Optional[str] = None) -> Generator[dict, None, None]:
        """Запуск первого агента (без входящего сообщения)."""
        yield from self._solve(target_color)

    def _solve(self, target_color: Optional[str] = None) -> Generator[dict, None, None]:
        """
        Основная логика агента:
        1. Перебирает строки
        2. Спрашивает среду «безопасно?»
        3. При успехе — отправляет «activate» правому соседу через брокер
        4. Когда правый исчерпался — пробует следующую строку
        5. Когда сам исчерпался — возвращает управление (левый получит ответ)
        """
        if self.is_fixed:
            yield from self._notify_right(target_color)
            return

        for row in range(self.board.size):
            # Спрашиваем среду
            if not self.board.is_safe(self.col, row):
                continue

            # Задача 3: цвет
            if target_color is not None:
                if self.board.get_color(self.col, row) != target_color:
                    continue

            # Размещаемся
            self.current_row = row
            self.board.place_piece(self.col, row)

            # Логируем через брокер
            self.broker.log.append(Message(
                sender=self.col,
                recipient=-1,
                msg_type="placed",
                data={"row": row},
            ))

            yield {
                "type": "step",
                "placement": self.board.get_placement(),
                "active_col": self.col,
                "message": f"Агент {self.col} размещён в строке {row}",
            }

            # Просим правого соседа через брокер
            yield from self._notify_right(target_color)

            # Правый сосед вернул управление — откатываемся
            self.board.remove_piece(self.col)
            self.broker.log.append(Message(
                sender=self.col,
                recipient=-1,
                msg_type="backtrack",
                data={"was_row": row},
            ))
            self.current_row = None

        # Исчерпали все строки
        self.broker.log.append(Message(
            sender=self.col,
            recipient=-1,
            msg_type="reset",
            data={},
        ))

        yield {
            "type": "step",
            "placement": self.board.get_placement(),
            "active_col": self.col,
            "message": f"Агент {self.col}: откат (нет безопасных строк)",
        }

    def _notify_right(self, target_color: Optional[str] = None) -> Generator[dict, None, None]:
        """Отправляет 'activate' правому соседу через брокер, или фиксирует решение."""
        if self.broker.has_neighbor(self.col, "right"):
            # Отправляем сообщение правому через брокер
            yield from self.broker.send(
                self.col,
                "right",
                "activate",
                {"target_color": target_color},
            )
        else:
            # Правого нет — мы последний, решение найдено
            placement = self.board.get_placement()
            self.broker.log.append(Message(
                sender=self.col,
                recipient=-1,
                msg_type="solution",
                data={},
            ))
            yield {
                "type": "solution",
                "placement": placement,
                "active_col": self.col,
            }
