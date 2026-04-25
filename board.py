"""
Модуль board.py — Модель шахматной доски для задачи N ферзей.

Содержит класс Board, который хранит параметры доски:
размер, стоимости позиций, цвета клеток и фиксированные ферзи.
"""

import random
from typing import Optional

from solver_core import normalize_placement, validate_fixed_queens


# Список доступных цветов для раскраски клеток (Задача 3)
AVAILABLE_COLORS = ["#e74c3c", "#3498db", "#2ecc71", "#f39c12", "#9b59b6"]


class Board:
    """
    Модель шахматной доски NxN.

    Атрибуты:
        size: размер доски (N)
        piece_type: тип фигуры ("queen" или "king")
        costs: матрица стоимостей costs[col][row] (Задача 2)
        colors: матрица цветов colors[col][row] (Задача 3)
        fixed_queens: словарь {col: row} фиксированных фигур (Задача 4)
    """

    def __init__(
        self,
        size: int = 8,
        costs: Optional[list] = None,
        colors: Optional[list] = None,
        fixed_queens: Optional[dict] = None,
        piece_type: str = "king",
    ):
        self.size = size
        self.piece_type = piece_type  # "queen" или "king"
        self.costs = costs  # costs[col][row] -> int
        self.colors = colors  # colors[col][row] -> str (hex цвет)
        self.fixed_queens = fixed_queens or {}  # {col: row}
        self._placement: dict[int, int] = {}  # внутреннее состояние доски

    # ── Управление фигурами на доске ──

    def place_piece(self, col: int, row: int) -> None:
        """Ставит фигуру на доску. Агент не знает, кто ещё стоит."""
        self._placement[col] = row

    def remove_piece(self, col: int) -> None:
        """Убирает фигуру с колонки."""
        self._placement.pop(col, None)

    def get_placement(self) -> dict[int, int]:
        """Возвращает копию текущей расстановки (для визуализации)."""
        return dict(self._placement)

    # ── Проверка безопасности ──

    def is_safe(self, col: int, row: int) -> bool:
        """
        Проверяет, безопасна ли позиция (col, row) относительно
        текущего состояния доски. Агент вызывает этот метод,
        не зная о других агентах — он видит только среду (доску).

        Режим "king": бьёт только соседние клетки (8 вокруг).
        Режим "queen": бьёт по строке и диагоналям.

        Returns:
            True если позиция безопасна
        """
        if self.piece_type == "queen":
            for other_col, other_row in self._placement.items():
                if other_col == col:
                    continue
                if other_row == row:
                    return False
                if abs(other_col - col) == abs(other_row - row):
                    return False
            return True
        else:
            for other_col, other_row in self._placement.items():
                if other_col == col:
                    continue
                if abs(other_col - col) <= 1 and abs(other_row - row) <= 1:
                    return False
            return True

    def generate_costs(self, seed: Optional[int] = None) -> list:
        """
        Генерирует случайные стоимости для каждой клетки доски (Задача 2).
        Стоимость — целое число от 1 до 9.

        Returns:
            Матрица costs[col][row] размером NxN
        """
        if seed is not None:
            random.seed(seed)
        self.costs = [
            [random.randint(1, 9) for _ in range(self.size)]
            for _ in range(self.size)
        ]
        return self.costs

    def generate_colors(self, n_colors: int = 3, seed: Optional[int] = None) -> list:
        """
        Генерирует случайные цвета для каждой клетки доски (Задача 3).
        Используются n_colors различных цветов из AVAILABLE_COLORS.

        Args:
            n_colors: количество различных цветов (2-5)

        Returns:
            Матрица colors[col][row] размером NxN
        """
        if seed is not None:
            random.seed(seed)
        palette = AVAILABLE_COLORS[:n_colors]
        self.colors = [
            [random.choice(palette) for _ in range(self.size)]
            for _ in range(self.size)
        ]
        return self.colors

    def get_cost(self, col: int, row: int) -> int:
        """Возвращает стоимость клетки (col, row). Если стоимости не заданы — 0."""
        if self.costs is None:
            return 0
        return self.costs[col][row]

    def get_color(self, col: int, row: int) -> Optional[str]:
        """Возвращает цвет клетки (col, row). Если цвета не заданы — None."""
        if self.colors is None:
            return None
        return self.colors[col][row]

    def solution_cost(self, placement: dict) -> int:
        """
        Вычисляет суммарную стоимость расстановки ферзей (Задача 2).

        Args:
            placement: расстановка {col: row}

        Returns:
            Сумма стоимостей всех позиций ферзей
        """
        return sum(self.get_cost(int(col), row) for col, row in placement.items())

    def validate_fixed_queens(self) -> bool:
        """
        Проверяет, что фиксированные ферзи не бьют друг друга (Задача 4).
        Временно размещает их на доске для проверки.

        Returns:
            True если фиксированные ферзи совместимы
        """
        return validate_fixed_queens(self.size, self.fixed_queens, self.piece_type)

    def to_dict(self) -> dict:
        """Сериализация доски в словарь для отправки на фронтенд."""
        return {
            "size": self.size,
            "piece_type": self.piece_type,
            "costs": self.costs,
            "colors": self.colors,
            "fixed_queens": {str(k): v for k, v in normalize_placement(self.fixed_queens).items()},
        }
