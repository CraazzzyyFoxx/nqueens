"""
Модуль worker.py — Воркер-процесс для решения задачи N ферзей.

Использует fast_solver для быстрого поиска (параллельный, O(1) проверки),
затем форматирует результаты и стримит через очередь.
"""

import multiprocessing as mp
import time
from typing import Optional

from board import Board
from fast_solver import solve_fast
from solver import NQueensSolver


def solve_worker(
    queue: mp.Queue,
    n: int,
    task: int,
    fixed_queens: dict,
    target_color: Optional[str],
    costs: Optional[list],
    colors: Optional[list],
    generate_costs: bool,
    generate_colors: bool,
    n_colors: int,
    cost_seed: Optional[int],
    color_seed: Optional[int],
    max_solutions: int = 100_000,
    piece_type: str = "king",
) -> None:
    """
    Функция воркера — запускается в отдельном процессе.

    Использует fast_solver для вычислений, затем отправляет
    результаты через очередь.
    """
    try:
        # Создаём доску
        board = Board(size=n, fixed_queens=fixed_queens, piece_type=piece_type)

        # Стоимости
        if costs:
            board.costs = costs
        elif generate_costs:
            board.generate_costs(seed=cost_seed)

        # Цвета
        if colors:
            board.colors = colors
        elif generate_colors:
            board.generate_colors(n_colors=n_colors, seed=color_seed)

        # Задача 4: валидация
        if fixed_queens and not board.validate_fixed_queens():
            queue.put({"type": "error", "message": "Фиксированные ферзи бьют друг друга!"})
            queue.put(None)
            return

        # Строим agents_info для фронтенда
        def make_agents_info(placement_dict: dict = None) -> list:
            info = []
            for col in range(n):
                is_fix = col in fixed_queens or str(col) in fixed_queens
                row = None
                if placement_dict:
                    row = placement_dict.get(str(col), placement_dict.get(col))
                if is_fix:
                    frow = fixed_queens.get(col, fixed_queens.get(str(col)))
                    info.append({"col": col, "status": "fixed", "current_row": frow, "tried_count": 0})
                elif row is not None:
                    info.append({"col": col, "status": "placed", "current_row": row, "tried_count": 0})
                else:
                    info.append({"col": col, "status": "idle", "current_row": None, "tried_count": 0})
            return info

        # Информация о доске
        queue.put({"type": "board_info", "board": board.to_dict(), "agents_info": make_agents_info(), "broker_msg_count": 0})

        # Определяем цвета для перебора
        colors_to_try: list = [None]
        if board.colors:
            if target_color:
                colors_to_try = [target_color]
            else:
                colors_to_try = list(set(
                    c for col_colors in board.colors for c in col_colors
                ))

        all_solutions = []
        t_start = time.time()

        for color in colors_to_try:
            if color is not None:
                queue.put({
                    "type": "color_filter",
                    "color": color,
                    "message": f"Поиск решений для цвета {color}",
                })

            # Быстрый поиск с лимитом
            remaining = max_solutions - len(all_solutions) if max_solutions > 0 else 0
            raw_solutions = solve_fast(
                n=n,
                target_color=board.colors if color else None,
                color_value=color,
                fixed_queens={str(k): v for k, v in fixed_queens.items()},
                max_solutions=remaining,
                piece_type=piece_type,
            )

            # Конвертируем в dict-формат и отправляем батчами
            BATCH_SIZE = 5000
            batch = []
            for i, sol_list in enumerate(raw_solutions):
                placement = {str(col): row for col, row in enumerate(sol_list)}
                cost = sum(
                    board.get_cost(col, row)
                    for col, row in enumerate(sol_list)
                )
                base_idx = len(all_solutions) + len(batch) + 1
                batch.append({
                    "index": base_idx,
                    "placement": placement,
                    "cost": cost,
                })

                if len(batch) >= BATCH_SIZE:
                    all_solutions.extend(batch)
                    queue.put({
                        "type": "solutions_batch",
                        "solutions": batch,
                        "message": f"Найдено {len(all_solutions)} решений...",
                    })
                    batch = []

            # Дослать остаток
            if batch:
                all_solutions.extend(batch)
                queue.put({
                    "type": "solutions_batch",
                    "solutions": batch,
                    "message": f"Найдено {len(all_solutions)} решений...",
                })

        elapsed = time.time() - t_start

        # Итоговое сообщение
        last_placement = all_solutions[-1]["placement"] if all_solutions else {}
        queue.put({
            "type": "done",
            "placement": last_placement,
            "active_col": -1,
            "message": f"Готово! {len(all_solutions)} решений за {elapsed:.2f}с",
            "total_solutions": len(all_solutions),
            "total_steps": len(all_solutions),
            "agents_info": make_agents_info(last_placement),
            "broker_msg_count": 0,
        })

        # Генерируем отчёт через стандартный солвер (только для формата)
        solver = NQueensSolver(board)
        solver.solutions = [
            {col: row for col, row in enumerate(sol_list)}
            for sol_list in raw_solutions
        ]
        solver.step_count = len(all_solutions)

        report_lines = [
            f"{'='*60}",
            f"ОТЧЁТ — Задача {task}",
            f"{'='*60}",
            f"Размер доски: {n}x{n}",
            f"Всего решений: {len(all_solutions)}",
            f"Время вычисления: {elapsed:.3f}с",
            f"Оптимизация: O(1) проверка конфликтов (соседние клетки)",
            "",
        ]

        if task >= 2 and all_solutions:
            sorted_asc = sorted(all_solutions, key=lambda x: x["cost"])
            sorted_desc = sorted(all_solutions, key=lambda x: x["cost"], reverse=True)

            report_lines.append("--- Сортировка по возрастанию стоимости ---")
            for i, s in enumerate(sorted_asc[:10]):
                rows = [s["placement"][str(c)] for c in range(n)]
                report_lines.append(f"  #{i+1} (стоимость {s['cost']}): {rows}")
            if len(sorted_asc) > 10:
                report_lines.append(f"  ... и ещё {len(sorted_asc) - 10}")

            report_lines.append("")
            report_lines.append("--- Сортировка по убыванию стоимости ---")
            for i, s in enumerate(sorted_desc[:10]):
                rows = [s["placement"][str(c)] for c in range(n)]
                report_lines.append(f"  #{i+1} (стоимость {s['cost']}): {rows}")
            if len(sorted_desc) > 10:
                report_lines.append(f"  ... и ещё {len(sorted_desc) - 10}")

        elif all_solutions:
            for i, s in enumerate(all_solutions[:10]):
                rows = [s["placement"][str(c)] for c in range(n)]
                report_lines.append(f"  Решение #{i+1}: {rows}")
            if len(all_solutions) > 10:
                report_lines.append(f"  ... и ещё {len(all_solutions) - 10}")

        report_lines.append(f"\n{'='*60}")
        report = "\n".join(report_lines)

        queue.put({
            "type": "report",
            "text": report,
            "total_solutions": len(all_solutions),
        })

    except Exception as e:
        try:
            queue.put({"type": "error", "message": str(e)})
        except Exception:
            pass

    try:
        queue.put(None)
    except Exception:
        pass
