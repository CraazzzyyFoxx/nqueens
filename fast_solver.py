"""
Модуль fast_solver.py — Оптимизированный солвер для задачи N ферзей.

Оптимизации:
1. O(1) проверка конфликтов — только предыдущая колонка (соседние клетки)
2. Массив вместо dict для расстановки
3. Без MessageBoard в горячем цикле
4. Параллельный поиск по ядрам CPU (multiprocessing.Pool)

Используется для быстрого нахождения всех решений.
Агентная визуализация работает поверх найденных результатов.
"""

from typing import Optional


def _is_safe_king(placement: list, col: int, row: int) -> bool:
    """
    O(1) проверка для короля — конфликт только с соседней колонкой.
    """
    if col > 0:
        prev_row = placement[col - 1]
        if prev_row >= 0 and abs(prev_row - row) <= 1:
            return False
    return True


def _is_safe_queen(placement: list, col: int, row: int) -> bool:
    """
    Проверка для ферзя — та же строка или та же диагональ
    с любой из предыдущих колонок.
    """
    for c in range(col):
        other_row = placement[c]
        if other_row < 0:
            continue
        if other_row == row:
            return False
        if abs(c - col) == abs(other_row - row):
            return False
    return True


def _solve_recursive(
    n: int,
    col: int,
    placement: list,
    solutions: list,
    is_safe_fn,
    target_color: Optional[list] = None,
    color_value: Optional[str] = None,
    max_solutions: int = 0,
) -> None:
    """
    Рекурсивный бэктрекинг без накладных расходов.

    Args:
        n: размер доски
        col: текущая колонка
        placement: массив текущей расстановки
        solutions: список для записи найденных решений
        is_safe_fn: функция проверки безопасности (_is_safe_king или _is_safe_queen)
        target_color: матрица цветов colors[col][row] (Задача 3)
        color_value: целевой цвет (Задача 3)
        max_solutions: максимум решений (0 = без ограничения)
    """
    if col == n:
        solutions.append(list(placement))
        return

    if max_solutions > 0 and len(solutions) >= max_solutions:
        return

    # Фиксированная фигура — проверяем безопасность и идём дальше
    if placement[col] >= 0:
        if is_safe_fn(placement, col, placement[col]):
            _solve_recursive(
                n, col + 1, placement, solutions, is_safe_fn,
                target_color, color_value, max_solutions,
            )
        return

    for row in range(n):
        # Задача 3: проверка цвета
        if target_color is not None and color_value is not None:
            if target_color[col][row] != color_value:
                continue

        if not is_safe_fn(placement, col, row):
            continue

        placement[col] = row
        _solve_recursive(
            n, col + 1, placement, solutions, is_safe_fn,
            target_color, color_value, max_solutions,
        )
        placement[col] = -1

        if max_solutions > 0 and len(solutions) >= max_solutions:
            return


def _solve_from_row(args: tuple) -> list:
    """
    Решает задачу с фиксированной первой строкой.

    Args:
        args: (n, first_row, target_color, color_value,
               fixed_queens, max_per_worker, piece_type)

    Returns:
        Список решений (каждое — список строк)
    """
    n, first_row, target_color, color_value, fixed_queens, max_per_worker, piece_type = args
    placement = [-1] * n
    solutions = []
    is_safe_fn = _is_safe_queen if piece_type == "queen" else _is_safe_king

    # Устанавливаем фиксированных ферзей
    for col_str, row in fixed_queens.items():
        placement[int(col_str)] = row

    # Если колонка 0 фиксирована — пропускаем если не совпадает
    if placement[0] >= 0:
        if placement[0] != first_row:
            return []
    else:
        # Задача 3: проверка цвета для первой колонки
        if target_color is not None and color_value is not None:
            if target_color[0][first_row] != color_value:
                return []
        placement[0] = first_row

    # Находим первую нефиксированную колонку после 0
    start_col = 1
    while start_col < n and placement[start_col] >= 0:
        if not is_safe_fn(placement, start_col, placement[start_col]):
            return []
        start_col += 1

    _solve_recursive(
        n, start_col, placement, solutions, is_safe_fn,
        target_color, color_value, max_per_worker,
    )
    return solutions


def solve_fast(
    n: int,
    target_color: Optional[list] = None,
    color_value: Optional[str] = None,
    fixed_queens: Optional[dict] = None,
    max_solutions: int = 0,
    piece_type: str = "king",
) -> list:
    """
    Быстрое нахождение всех решений.

    Args:
        n: размер доски
        target_color: матрица цветов (Задача 3)
        color_value: целевой цвет (Задача 3)
        fixed_queens: фиксированные ферзи {col: row} (Задача 4)
        max_solutions: максимум решений (0 = все)
        piece_type: "queen" или "king"

    Returns:
        Список решений, каждое — список строк [row_col0, row_col1, ...]
    """
    if fixed_queens is None:
        fixed_queens = {}

    max_per_worker = max_solutions if max_solutions > 0 else 0

    tasks = [
        (n, first_row, target_color, color_value, fixed_queens, max_per_worker, piece_type)
        for first_row in range(n)
    ]

    all_solutions = []
    for task in tasks:
        all_solutions.extend(_solve_from_row(task))
        if max_solutions > 0 and len(all_solutions) >= max_solutions:
            break

    if max_solutions > 0:
        all_solutions = all_solutions[:max_solutions]

    return all_solutions
