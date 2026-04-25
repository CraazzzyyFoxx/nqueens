"""
Модуль solver.py — Настройка и запуск многоагентной системы.

НЕ является оркестратором. Только:
1. Создаёт агентов и регистрирует их в брокере с топологией
2. Запускает первого агента — дальше агенты общаются через брокер
3. Наблюдает за результатами (считает решения, стоимости)

Агенты не знают друг друга. Вся коммуникация — через MessageBroker.
"""

from typing import Generator, Optional
from board import Board
from agents import QueenAgent, MessageBroker, MessageLog


class NQueensSolver:
    """
    Настройщик многоагентной системы.

    Создаёт агентов, регистрирует их в брокере с топологией
    соседства, запускает первого. Дальше агенты общаются
    через брокер автономно.
    """

    def __init__(self, board: Board):
        self.board = board
        self.message_log = MessageLog()
        self.broker = MessageBroker(self.message_log)

        # Создаём агентов — каждый знает только board и broker
        self.agents = [
            QueenAgent(col, board, self.broker)
            for col in range(board.size)
        ]

        # Регистрируем в брокере с топологией соседства
        for i, agent in enumerate(self.agents):
            left = self.agents[i - 1].col if i > 0 else None
            right = self.agents[i + 1].col if i < board.size - 1 else None
            self.broker.register(agent, left=left, right=right)

        # Задача 4: фиксированные фигуры
        for col, row in board.fixed_queens.items():
            col_int = int(col)
            self.agents[col_int].is_fixed = True
            self.agents[col_int].current_row = row
            board.place_piece(col_int, row)

        self.solutions: list[dict] = []
        self.step_count: int = 0

    def solve_all_generator(
        self,
        target_color: Optional[str] = None,
    ) -> Generator[dict, None, None]:
        """
        Запускает первого агента. Дальше агенты общаются
        через брокер — этот метод только наблюдает.
        """
        self.solutions.clear()
        self.step_count = 0
        self.message_log.clear()

        first = self.agents[0]

        def enrich(event: dict) -> dict:
            """Добавляет состояние всех агентов и счётчик сообщений."""
            event["agents_info"] = [a.get_info() for a in self.agents]
            event["broker_msg_count"] = self.message_log.count
            return event

        # Запускаем первого агента — он сам отправит сообщения через брокер
        for event in first.start(target_color):
            self.step_count += 1

            if event["type"] == "solution":
                self.solutions.append(dict(event["placement"]))
                cost = self.board.solution_cost(event["placement"])
                event["message"] = f"Решение #{len(self.solutions)} найдено! Стоимость: {cost}"
                event["solution_index"] = len(self.solutions)
                event["cost"] = cost

            yield enrich(event)

        yield enrich({
            "type": "done",
            "placement": self.board.get_placement(),
            "active_col": -1,
            "message": f"Поиск завершён. Найдено решений: {len(self.solutions)}",
            "total_solutions": len(self.solutions),
            "total_steps": self.step_count,
        })

    def get_solutions_sorted(self, ascending: bool = True) -> list:
        rated = [
            (sol, self.board.solution_cost(sol))
            for sol in self.solutions
        ]
        rated.sort(key=lambda x: x[1], reverse=not ascending)
        return rated

    def generate_report(self, task: int) -> str:
        lines = [
            f"{'='*60}",
            f"ОТЧЁТ — Задача {task}",
            f"{'='*60}",
            f"Размер доски: {self.board.size}x{self.board.size}",
            f"Всего решений: {len(self.solutions)}",
            f"Шагов поиска: {self.step_count}",
            f"Сообщений через брокер: {self.message_log.count}",
            "",
            "Архитектура: автономные агенты + брокер сообщений.",
            "Агенты не знают друг друга — общаются через брокер.",
            "Брокер знает топологию и маршрутизирует сообщения.",
            "",
        ]

        for i, sol in enumerate(self.solutions[:10]):
            rows = [sol[c] for c in range(self.board.size)]
            lines.append(f"  Решение #{i+1}: {rows}")
        if len(self.solutions) > 10:
            lines.append(f"  ... и ещё {len(self.solutions) - 10} решений")

        lines.append(f"\n{'='*60}")
        return "\n".join(lines)
