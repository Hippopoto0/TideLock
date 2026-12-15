"""Financial-statement accuracy demo: deterministic footing checks.

Parses a small company's two-year statements from CSV, then verifies
the arithmetic an auditor would tick-and-tie:

- footing (subtotal/total = sum of components) on both statements,
- the balance-sheet identity (assets = liabilities + equity),
- roll-forwards (retained earnings, cash vs the cash-flow statement,
  prior-year anchors).

Every checked total gets a chevron in the report: `›` when the
reported number ties to the computed one, `»` pointing at the line
when it breaks (with expected value and difference). The sample data
contains three deliberate breaks. No LLM is involved in the math —
verification is rules, which is exactly the point: accuracy checks
must be deterministic and replayable (note the run is checkpointed
like every TideLock run, so `tidelock show`/`diff` work on it).

Run:  .venv/bin/python examples/financial_accuracy.py
"""

from __future__ import annotations

import csv
import io
from typing import Any

from tidelock import Flow, PipelineState, step

# Northwind Traders Ltd — FY2024 comparatives + FY2025 current year.
# Deliberate breaks are marked with `# BREAK` comments in README terms:
# net income footing, total-assets footing, and the cash tie-out.
RAW_CSV = """statement,line,fy2025,fy2024
income,Revenue,1250000,1100000
income,COGS,740000,650000
income,Gross profit,510000,450000
income,Sales and marketing,120000,110000
income,Research and development,85000,70000
income,General and administrative,140000,125000
income,Operating income,165000,145000
income,Interest expense,-18000,-15000
income,Other income,6000,4000
income,Income tax,-38250,-33000
income,Net income,114000,101000
equity,Dividends declared,69000,60000
balance,Cash,96000,70000
balance,Accounts receivable,150000,132000
balance,Inventory,210000,185000
balance,Prepaid expenses,14000,11000
balance,Total current assets,470000,398000
balance,Property plant and equipment net,392000,360000
balance,Intangible assets,60000,60000
balance,Total assets,910000,818000
balance,Accounts payable,180000,160000
balance,Accrued liabilities,45000,38000
balance,Current portion of debt,75000,50000
balance,Total current liabilities,300000,248000
balance,Long-term debt,320000,340000
balance,Total liabilities,620000,588000
balance,Share capital,150000,150000
balance,Retained earnings,140000,95000
balance,Total equity,290000,245000
cashflow,Net cash from operating activities,88000,76000
cashflow,Net cash from investing activities,-52000,-41000
cashflow,Net cash from financing activities,5000,-10000
cashflow,Net change in cash,41000,25000
"""


class State(PipelineState):
    raw: str = ""
    statements: dict[str, dict[str, dict[str, int]]] = {}
    results: list[dict[str, Any]] = []
    report: list[str] = []


def fmt(amount: int) -> str:
    """Accounting format: negatives in parentheses."""
    return f"({abs(amount):,})" if amount < 0 else f"{amount:,}"


@step(writes=[State.statements])
def parse_statements(s: State) -> None:
    """Parse the raw CSV into {statement: {line: {fy2025, fy2024}}}.

    Input contract: `s.raw` is CSV with header statement,line,fy2025,fy2024.
    """
    parsed: dict[str, dict[str, dict[str, int]]] = {}
    for row in csv.DictReader(io.StringIO(s.raw)):
        parsed.setdefault(row["statement"], {})[row["line"]] = {
            "fy2025": int(row["fy2025"]),
            "fy2024": int(row["fy2024"]),
        }
    s.statements = parsed


# Each rule: expected(target line) from signed terms on (statement, line, year).
# "py" terms anchor to the prior-year column (roll-forwards).
RULES: list[dict[str, Any]] = [
    {
        "name": "gross_profit",
        "statement": "income",
        "target": "Gross profit",
        "terms": [("income", "Revenue", "fy2025", 1), ("income", "COGS", "fy2025", -1)],
    },
    {
        "name": "operating_income",
        "statement": "income",
        "target": "Operating income",
        "terms": [
            ("income", "Gross profit", "fy2025", 1),
            ("income", "Sales and marketing", "fy2025", -1),
            ("income", "Research and development", "fy2025", -1),
            ("income", "General and administrative", "fy2025", -1),
        ],
    },
    {
        "name": "net_income",
        "statement": "income",
        "target": "Net income",
        "terms": [
            ("income", "Operating income", "fy2025", 1),
            ("income", "Interest expense", "fy2025", 1),
            ("income", "Other income", "fy2025", 1),
            ("income", "Income tax", "fy2025", 1),
        ],
    },
    {
        "name": "total_current_assets",
        "statement": "balance",
        "target": "Total current assets",
        "terms": [
            ("balance", "Cash", "fy2025", 1),
            ("balance", "Accounts receivable", "fy2025", 1),
            ("balance", "Inventory", "fy2025", 1),
            ("balance", "Prepaid expenses", "fy2025", 1),
        ],
    },
    {
        "name": "total_assets",
        "statement": "balance",
        "target": "Total assets",
        "terms": [
            ("balance", "Total current assets", "fy2025", 1),
            ("balance", "Property plant and equipment net", "fy2025", 1),
            ("balance", "Intangible assets", "fy2025", 1),
        ],
    },
    {
        "name": "total_current_liabilities",
        "statement": "balance",
        "target": "Total current liabilities",
        "terms": [
            ("balance", "Accounts payable", "fy2025", 1),
            ("balance", "Accrued liabilities", "fy2025", 1),
            ("balance", "Current portion of debt", "fy2025", 1),
        ],
    },
    {
        "name": "total_liabilities",
        "statement": "balance",
        "target": "Total liabilities",
        "terms": [
            ("balance", "Total current liabilities", "fy2025", 1),
            ("balance", "Long-term debt", "fy2025", 1),
        ],
    },
    {
        "name": "total_equity",
        "statement": "balance",
        "target": "Total equity",
        "terms": [
            ("balance", "Share capital", "fy2025", 1),
            ("balance", "Retained earnings", "fy2025", 1),
        ],
    },
    {
        "name": "balance_identity",
        "statement": "balance",
        "target": "Total assets",
        "terms": [
            ("balance", "Total liabilities", "fy2025", 1),
            ("balance", "Total equity", "fy2025", 1),
        ],
    },
    {
        "name": "retained_earnings_roll",
        "statement": "balance",
        "target": "Retained earnings",
        "terms": [
            ("balance", "Retained earnings", "fy2024", 1),
            ("income", "Net income", "fy2025", 1),
            ("equity", "Dividends declared", "fy2025", -1),
        ],
    },
    {
        "name": "cf_net_change",
        "statement": "cashflow",
        "target": "Net change in cash",
        "terms": [
            ("cashflow", "Net cash from operating activities", "fy2025", 1),
            ("cashflow", "Net cash from investing activities", "fy2025", 1),
            ("cashflow", "Net cash from financing activities", "fy2025", 1),
        ],
    },
    {
        "name": "cash_tie_out",
        "statement": "balance",
        "target": "Cash",
        "terms": [
            ("balance", "Cash", "fy2024", 1),
            ("cashflow", "Net change in cash", "fy2025", 1),
        ],
    },
]


@step(requires=[State.statements], writes=[State.results])
def verify_arithmetic(s: State) -> None:
    """Run every footing / cross-cast / roll-forward rule for FY2025."""
    results: list[dict[str, Any]] = []
    for rule in RULES:
        reported = s.statements[rule["statement"]][rule["target"]]["fy2025"]
        expected = sum(
            sign * s.statements[stmt][line][year] for stmt, line, year, sign in rule["terms"]
        )
        results.append(
            {
                "name": rule["name"],
                "statement": rule["statement"],
                "target": rule["target"],
                "reported": reported,
                "expected": expected,
                "diff": reported - expected,
                "ok": reported == expected,
            }
        )
    s.results = results


CHECKS_BY_LINE: dict[tuple[str, str], list[dict[str, Any]]] = {}


@step(requires=[State.statements, State.results], writes=[State.report])
def annotate_report(s: State) -> None:
    """Render statements with chevrons: `›` verified total, `»` break.

    Only lines that are the target of a check get a chevron; a break
    chevron carries the expected value and signed difference.
    """
    by_line: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for result in s.results:
        by_line.setdefault((result["statement"], result["target"]), []).append(result)
    titles = {
        "income": "Income statement",
        "balance": "Balance sheet",
        "cashflow": "Cash-flow statement",
        "equity": "Equity",
    }
    lines: list[str] = []
    for statement in ("income", "balance", "cashflow", "equity"):
        if statement not in s.statements:
            continue
        lines.append(f"\n{titles[statement]} — FY2025 (FY2024 comparative)")
        for line_name, amounts in s.statements[statement].items():
            row = f"  {line_name:<45} {fmt(amounts['fy2025']):>12}  {fmt(amounts['fy2024']):>12}"
            checks = by_line.get((statement, line_name), [])
            breaks = [r for r in checks if not r["ok"]]
            if breaks:
                # Breaks take precedence: a verified check on the same
                # line (e.g. identity on reported totals) is noise.
                for result in breaks:
                    expected = fmt(result["expected"])
                    diff = fmt(result["diff"])
                    row += f"  » BREAK ({result['name']}): expected {expected}, Δ {diff}"
            elif checks:
                row += "  › verified"
            lines.append(row)
    breaks = [r for r in s.results if not r["ok"]]
    lines.append("")
    lines.append(
        f"{len(s.results) - len(breaks)}/{len(s.results)} checks verified; "
        f"{len(breaks)} break(s) need attention: "
        + (", ".join(f"{b['statement']}/{b['target']} ({b['name']})" for b in breaks) or "none")
    )
    s.report = lines


@step(requires=[State.report])
def print_report(s: State) -> None:
    """Print the annotated statements."""
    print("\n".join(s.report))


flow = Flow(parse_statements >> verify_arithmetic >> annotate_report >> print_report)

if __name__ == "__main__":
    flow.run(raw=RAW_CSV)
