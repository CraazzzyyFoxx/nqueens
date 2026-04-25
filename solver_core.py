from __future__ import annotations

from collections.abc import Mapping
from typing import Any


def normalize_placement(placement: Mapping[Any, int] | None) -> dict[int, int]:
    normalized: dict[int, int] = {}
    if not placement:
        return normalized

    for raw_col, raw_row in placement.items():
        normalized[int(raw_col)] = int(raw_row)
    return dict(sorted(normalized.items()))


def serialize_placement(placement: Mapping[Any, int] | None) -> dict[str, int]:
    return {str(col): row for col, row in normalize_placement(placement).items()}


def is_position_safe(
    piece_type: str,
    placement: Mapping[Any, int] | None,
    col: int,
    row: int,
) -> bool:
    for other_col, other_row in normalize_placement(placement).items():
        if other_col == col:
            continue

        if piece_type == "queen":
            if other_row == row:
                return False
            if abs(other_col - col) == abs(other_row - row):
                return False
            continue

        if abs(other_col - col) <= 1 and abs(other_row - row) <= 1:
            return False

    return True


def validate_fixed_queens(
    size: int,
    fixed_queens: Mapping[Any, int] | None,
    piece_type: str,
) -> bool:
    normalized = normalize_placement(fixed_queens)
    placement: dict[int, int] = {}

    for col, row in normalized.items():
        if col < 0 or col >= size or row < 0 or row >= size:
            return False
        if not is_position_safe(piece_type, placement, col, row):
            return False
        placement[col] = row

    return True


def matches_target_color(
    colors: list[list[str]] | None,
    col: int,
    row: int,
    target_color: str | None,
) -> bool:
    if target_color is None:
        return True
    if colors is None:
        return False
    return colors[col][row] == target_color


def build_agents_info(
    size: int,
    fixed_queens: Mapping[Any, int] | None,
    placement: Mapping[Any, int] | None = None,
    tried_counts: Mapping[int, int] | None = None,
) -> list[dict[str, Any]]:
    normalized_fixed = normalize_placement(fixed_queens)
    normalized_placement = normalize_placement(placement)
    tried_counts = tried_counts or {}

    agents_info: list[dict[str, Any]] = []
    for col in range(size):
        fixed_row = normalized_fixed.get(col)
        placed_row = normalized_placement.get(col)

        if fixed_row is not None:
            status = "fixed"
            current_row = fixed_row
        elif placed_row is not None:
            status = "placed"
            current_row = placed_row
        else:
            status = "idle"
            current_row = None

        agents_info.append(
            {
                "col": col,
                "status": status,
                "current_row": current_row,
                "tried_count": int(tried_counts.get(col, 0)),
            }
        )

    return agents_info


def placement_rows(placement: Mapping[Any, int], size: int) -> list[int]:
    normalized = normalize_placement(placement)
    return [normalized.get(col, -1) for col in range(size)]
