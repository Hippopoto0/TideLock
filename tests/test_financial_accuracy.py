"""Tests for the financial-statement accuracy demo pipeline."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent / "examples"))

import financial_accuracy as fa  # noqa: E402


class TestFinancialAccuracy(unittest.TestCase):
    def test_breaks_are_exactly_the_planted_ones(self) -> None:
        result = fa.flow.run(raw=fa.RAW_CSV)
        self.assertEqual(result.status, "completed")
        breaks = {r["name"] for r in result.state.results if not r["ok"]}
        self.assertEqual(breaks, {"net_income", "total_assets", "cash_tie_out"})
        by_name = {r["name"]: r for r in result.state.results}
        self.assertEqual(by_name["net_income"]["diff"], -750)
        self.assertEqual(by_name["total_assets"]["diff"], -12000)
        self.assertEqual(by_name["cash_tie_out"]["diff"], -15000)

    def test_report_chevrons(self) -> None:
        result = fa.flow.run(raw=fa.RAW_CSV)
        report = "\n".join(result.state.report)
        self.assertEqual(report.count("» BREAK"), 3)
        self.assertIn("› verified", report)
        net_income_line = next(
            line for line in result.state.report if line.strip().startswith("Net income")
        )
        self.assertIn("» BREAK (net_income)", net_income_line)
        self.assertNotIn("verified", net_income_line)
        gross_line = next(
            line for line in result.state.report if line.strip().startswith("Gross profit")
        )
        self.assertIn("› verified", gross_line)


if __name__ == "__main__":
    unittest.main()
