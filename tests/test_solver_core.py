from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from solver_core import is_position_safe, matches_target_color, validate_fixed_queens


class SolverCoreTests(unittest.TestCase):
    def test_queen_safety_rejects_diagonal_conflict(self) -> None:
        self.assertFalse(is_position_safe("queen", {0: 0}, 1, 1))
        self.assertTrue(is_position_safe("queen", {0: 0}, 1, 2))

    def test_king_safety_only_checks_adjacent_columns(self) -> None:
        self.assertFalse(is_position_safe("king", {0: 2}, 1, 1))
        self.assertTrue(is_position_safe("king", {0: 2}, 2, 1))

    def test_fixed_queens_validation_uses_payload_only_logic(self) -> None:
        self.assertTrue(validate_fixed_queens(8, {"0": 0, "2": 4}, "queen"))
        self.assertFalse(validate_fixed_queens(8, {"0": 0, "2": 2}, "queen"))

    def test_target_color_matching(self) -> None:
        colors = [["#111111", "#222222"], ["#222222", "#111111"]]
        self.assertTrue(matches_target_color(colors, 0, 0, "#111111"))
        self.assertFalse(matches_target_color(colors, 0, 1, "#111111"))
        self.assertTrue(matches_target_color(colors, 1, 1, None))


if __name__ == "__main__":
    unittest.main()
