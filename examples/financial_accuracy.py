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
contains three deliberate breaks.

With FINANCIAL_DEMO_LLM=1, an LLM agent *proposes* the casts (which
lines are totals/identities/roll-forwards, as signed-term structures)
and deterministic arithmetic verifies them — the model never
supplies or computes a number. Without it, built-in rules are used.
Either way verification is rules: deterministic and replayable
(every run is checkpointed, so `tidelock show`/`diff` work on it).

Run:  .venv/bin/python examples/financial_accuracy.py            # built-in CSV demo
      .venv/bin/python examples/financial_accuracy.py filing.pdf  # real filing (text or OCR)

PDF mode: pages with a text layer are extracted directly; scanned
pages go through OCR (tesseract CLI if installed, else RapidOCR —
`pip install pymupdf rapidocr-onnxruntime`). Word/box positions
reconstruct the two amount columns. Rules whose lines a given
filing does not carry are skipped, so the same engine verifies a
Companies House balance sheet (net-assets identity etc.).
"""

from __future__ import annotations

import csv
import io
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel

from tidelock import Flow, PipelineState, agent, step
from tidelock.errors import TideLockError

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
    pdf_path: str = ""
    page_lines: list[Any] = []
    page_count: int = 0
    locations: dict[str, Any] = {}
    statements: dict[str, dict[str, dict[str, int]]] = {}
    statement_lines: str = ""
    cast_plan: Any = None
    results: list[dict[str, Any]] = []
    report: list[str] = []


class CastTerm(BaseModel):
    """One signed term in a proposed cast. No amounts — labels only."""

    statement: str
    label: str
    sign: Literal[1, -1]
    year: Literal["fy2025", "fy2024"] = "fy2025"


class CastCheck(BaseModel):
    """A proposed cast: target total = signed sum of terms (verified later)."""

    name: str
    statement: str
    target: str
    kind: Literal["vertical", "horizontal"]
    terms: list[CastTerm]


class CastPlan(BaseModel):
    checks: list[CastCheck]


def fmt(amount: int) -> str:
    """Accounting format: negatives in parentheses."""
    return f"({abs(amount):,})" if amount < 0 else f"{amount:,}"


def _canon(label: str) -> str:
    return re.sub(r"[^A-Z0-9]", "", label.upper())


_AMOUNT_RE = re.compile(r"\(?-?\d[\d,]*\)?")

_OCR_ENGINE: Any = None


def _amounts_from_text(text: str) -> list[int]:
    out: list[int] = []
    for match in _AMOUNT_RE.finditer(text):
        token = match.group(0)
        digits = token.strip("()").replace(",", "").lstrip("-")
        if not digits.isdigit():
            continue
        value = int(digits)
        out.append(-value if token.startswith("(") or token.startswith("-") else value)
    return out


def _group_boxes(boxes: list[tuple[float, float, str]], tol: float) -> list[list[list[Any]]]:
    """Group (x_fraction, y_fraction, text) boxes into lines by y proximity.

    Output lines are [x_fraction, text, y_fraction] boxes.
    """
    grouped: list[list[Any]] = []
    for xfrac, yfrac, text in sorted(boxes, key=lambda b: b[1]):
        if grouped and abs(yfrac - grouped[-1][0]) < tol:
            grouped[-1][1].append([xfrac, text, yfrac])
        else:
            grouped.append([yfrac, [[xfrac, text, yfrac]]])
    return [sorted(line_boxes, key=lambda b: b[0]) for _yf, line_boxes in grouped]


def _ocr_page_lines(page: Any, dpi: int = 250) -> list[list[list[Any]]]:
    """OCR one rendered page -> lines of [x_fraction, text] boxes.

    Backend: tesseract CLI when installed, else RapidOCR (ONNX).
    """
    pix = page.get_pixmap(dpi=dpi)
    if shutil.which("tesseract"):
        with tempfile.TemporaryDirectory() as tmp:
            img = Path(tmp) / "page.png"
            img.write_bytes(pix.tobytes("png"))
            proc = subprocess.run(
                ["tesseract", str(img), "stdout", "--psm", "6"],
                capture_output=True,
                text=True,
                timeout=300,
            )
        return [[[0.05, line]] for line in proc.stdout.splitlines() if line.strip()]
    global _OCR_ENGINE
    try:
        import numpy as np
        from rapidocr_onnxruntime import RapidOCR
    except ImportError as exc:
        raise TideLockError(
            "PDF page has no text layer and no OCR backend is available: "
            "pip install rapidocr-onnxruntime (or install tesseract)"
        ) from exc
    if _OCR_ENGINE is None:
        _OCR_ENGINE = RapidOCR()
    img = np.frombuffer(pix.samples, dtype=np.uint8).reshape(pix.height, pix.width, pix.n)
    if pix.n == 4:
        img = img[:, :, :3]
    result, _ = _OCR_ENGINE(img)
    boxes: list[tuple[float, float, str]] = []
    for box, text, _prob in result or []:
        xs = [pt[0] for pt in box]
        ys = [pt[1] for pt in box]
        boxes.append(
            ((min(xs) + max(xs)) / 2 / pix.width, (min(ys) + max(ys)) / 2 / pix.height, text)
        )
    return _group_boxes(boxes, tol=0.007)


def pdf_page_lines(path: str) -> list[list[list[list[Any]]]]:
    """PDF -> per-page lines of [x_fraction, text] word boxes.

    Pages with a text layer use it directly; sparse/scanned pages
    fall back to OCR. X positions are normalized to page width so
    amount columns can be told apart from labels downstream.
    """
    try:
        import pymupdf
    except ImportError as exc:
        raise TideLockError("PDF input needs pymupdf: pip install pymupdf") from exc
    doc = pymupdf.open(path)
    pages: list[list[list[list[Any]]]] = []
    for page in doc:
        words = page.get_text("words")
        if sum(len(w[4]) for w in words) >= 40:
            width = page.rect.width or 1.0
            height = page.rect.height or 1.0
            boxes = [
                ((x0 + x1) / 2 / width, (y0 + y1) / 2 / height, word)
                for x0, y0, x1, y1, word, *_rest in words
            ]
            pages.append(_group_boxes(boxes, tol=0.007))
        else:
            pages.append(_ocr_page_lines(page))
    return pages


def _extract_with_locations(
    page_lines: list[Any],
) -> tuple[dict[str, dict[str, dict[str, int]]], dict[str, Any]]:
    """Reconstruct statements from word-box lines (PDF text or OCR).

    Amount boxes (right-hand side of the page) map in order to
    fy2025 then fy2024; everything left of them is the line label.
    """
    headings: dict[str, str | None] = {
        "INCOMESTATEMENT": "income",
        "BALANCESHEET": "balance",
        "CASHFLOWSTATEMENT": "cashflow",
        "STATEMENTOFCASHFLOWS": "cashflow",
        "STATEMENTOFCHANGESINEQUITY": "equity",
        # Stop capturing at the notes: numbered lines there are not
        # statement lines and would pollute the previous section.
        "NOTESTOTHEFINANCIALSTATEMENTS": None,
    }
    statements: dict[str, dict[str, dict[str, int]]] = {}
    locations: dict[str, Any] = {}
    current: str | None = None
    for page_no, page in enumerate(page_lines):
        for line in page:
            joined = " ".join(str(box[1]) for box in line)
            canon = _canon(joined)
            # Headings are short lines; prose mentioning e.g. "balance
            # sheet" must not flip the section.
            hit = (
                next((v for k, v in headings.items() if k in canon), None)
                if len(joined) < 45
                else None
            )
            if hit:
                current = hit
                continue
            if current is None:
                continue
            label_parts: list[str] = []
            amounts: list[int] = []
            amount_centers: list[float] = []
            for box in line:
                xfrac, text = box[0], str(box[1])
                found = _amounts_from_text(text)
                if found and float(xfrac) >= 0.45:
                    amounts.extend(found)
                    amount_centers.extend([float(xfrac)] * len(found))
                elif found and len(line) == 1:
                    match = _AMOUNT_RE.search(text)
                    label_parts.append(text[: match.start()] if match else text)
                    amounts.extend(found)
                    amount_centers.extend([float(xfrac)] * len(found))
                elif text.strip().isdigit() and len(text.strip()) <= 2:
                    continue  # note-column reference, not a label
                else:
                    label_parts.append(text)
            label = re.sub(r"\s+", " ", " ".join(label_parts)).strip(" .:")
            label = re.sub(r"\s*\d{1,2}$", "", label).strip()
            if not label or not amounts:
                continue
            entry: dict[str, int] = {"fy2025": amounts[0]}
            if len(amounts) > 1:
                entry["fy2024"] = amounts[1]
            statements.setdefault(current, {})[label] = entry
            key = f"{current}|{label}"
            if key not in locations:
                locations[key] = {
                    "page": page_no,
                    "y": float(line[0][2]) if len(line[0]) > 2 else 0.0,
                    "x_end": max((float(b[0]) for b in line), default=0.85),
                    "x_fy25": amount_centers[0] if amount_centers else 0.65,
                    "x_fy24": amount_centers[1] if len(amount_centers) > 1 else None,
                }
    return statements, locations


def statements_from_lines(page_lines: list[Any]) -> dict[str, dict[str, dict[str, int]]]:
    """Statements only (see `_extract_with_locations` for positions)."""
    statements, _locations = _extract_with_locations(page_lines)
    return statements


@step(writes=[State.page_lines, State.page_count])
def extract_pdf_lines(s: State) -> None:
    """PDF -> word-box lines per page (text layer; OCR on scanned pages).

    Input contract: `s.pdf_path` is a path to a PDF filing. No-op for CSV runs.
    """
    if not s.pdf_path:
        return
    s.page_lines = pdf_page_lines(s.pdf_path)
    s.page_count = len(s.page_lines)


def _format_statement_lines(statements: dict[str, dict[str, dict[str, int]]]) -> str:
    out: list[str] = []
    for stmt in ("income", "balance", "cashflow", "equity"):
        if stmt not in statements:
            continue
        out.append(f"## {stmt}")
        for label, amounts in statements[stmt].items():
            out.append(f"{label} | fy2025={amounts.get('fy2025')} | fy2024={amounts.get('fy2024')}")
    return "\n".join(out)


@step(writes=[State.statements, State.locations])
def parse_statements(s: State) -> None:
    """Parse the raw CSV into {statement: {line: {fy2025, fy2024}}}.

    Input contract: `s.raw` is CSV with header statement,line,fy2025,fy2024;
    or `s.page_lines` from a PDF (extracted via extract_pdf_lines).
    """
    if s.page_lines:
        s.statements, s.locations = _extract_with_locations(s.page_lines)
        s.statement_lines = _format_statement_lines(s.statements)
        return
    parsed: dict[str, dict[str, dict[str, int]]] = {}
    for row in csv.DictReader(io.StringIO(s.raw)):
        parsed.setdefault(row["statement"], {})[row["line"]] = {
            "fy2025": int(row["fy2025"]),
            "fy2024": int(row["fy2024"]),
        }
    s.statements = parsed
    s.statement_lines = _format_statement_lines(parsed)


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
    # Companies House-style filings: labels vary, so these rules only
    # run when every line they need is present (see verify_arithmetic).
    {
        "name": "ch_gross_profit",
        "statement": "income",
        "target": "Gross profit",
        "terms": [("income", "Turnover", "fy2025", 1), ("income", "Cost of sales", "fy2025", -1)],
    },
    {
        "name": "ch_net_assets_identity",
        "statement": "balance",
        "target": "Net assets",
        "terms": [("balance", "Total shareholders' funds", "fy2025", 1)],
    },
    {
        "name": "ch_tla_identity",
        "statement": "balance",
        "target": "Total assets less current liabilities",
        "terms": [
            ("balance", "Net assets", "fy2025", 1),
            ("balance", "Creditors: amounts falling due after more than one year", "fy2025", 1),
            ("balance", "Provisions for liabilities", "fy2025", 1),
        ],
    },
    {
        "name": "ch_total_assets",
        "statement": "balance",
        "target": "Total assets",
        "terms": [
            ("balance", "Current assets", "fy2025", 1),
            ("balance", "Fixed assets", "fy2025", 1),
        ],
    },
    {
        "name": "ch_fixed_assets",
        "statement": "balance",
        "target": "Fixed assets",
        "terms": [
            ("balance", "Intangible assets", "fy2025", 1),
            ("balance", "Tangible assets", "fy2025", 1),
        ],
    },
    {
        "name": "ch_current_assets",
        "statement": "balance",
        "target": "Current assets",
        "terms": [
            ("balance", "Stocks", "fy2025", 1),
            ("balance", "Debtors", "fy2025", 1),
            ("balance", "Cash at bank and in hand", "fy2025", 1),
        ],
    },
    {
        "name": "ch_shareholders_funds",
        "statement": "balance",
        "target": "Total shareholders' funds",
        "terms": [
            ("balance", "Called up share capital", "fy2025", 1),
            ("balance", "Profit and loss account", "fy2025", 1),
        ],
    },
]


@step(requires=[State.statements], writes=[State.results])
def verify_arithmetic(s: State) -> None:
    """Run every footing / cross-cast / roll-forward rule for FY2025.

    Rules come from the LLM-proposed CastPlan when present, else the
    built-in RULES. Either way expected values are computed here from
    parsed amounts only — proposed terms carry labels/signs, never
    numbers — and unresolvable proposals are skipped, not trusted.
    """
    # Resolve rule labels canonically (OCR/text labels vary in spacing
    # and punctuation) and skip rules whose lines this filing lacks.
    canon_maps = {
        stmt: {_canon(label): label for label in lines} for stmt, lines in s.statements.items()
    }

    def resolve(stmt: str, name: str) -> str | None:
        canon_map = canon_maps.get(stmt, {})
        canon = _canon(name)
        # OCR often drops/splits a leading TOTAL; try both spellings.
        candidates = [canon, canon[5:] if canon.startswith("TOTAL") else "TOTAL" + canon]
        return next((canon_map[c] for c in candidates if c in canon_map), None)

    rules = RULES
    if s.cast_plan is not None:
        plan = (
            s.cast_plan
            if isinstance(s.cast_plan, CastPlan)
            else CastPlan.model_validate(s.cast_plan)
        )
        rules = []
        for chk in plan.checks[:40]:
            terms = [(t.statement, t.label, t.year, t.sign) for t in chk.terms[:12]]
            # Guardrails: no empty checks, no tautologies (target = itself).
            if not terms:
                continue
            if (
                len(terms) == 1
                and terms[0][3] == 1
                and terms[0][2] == "fy2025"
                and _canon(terms[0][1]) == _canon(chk.target)
            ):
                continue
            rules.append(
                {
                    "name": chk.name,
                    "statement": chk.statement,
                    "target": chk.target,
                    "kind": chk.kind,
                    "terms": terms,
                }
            )
    results: list[dict[str, Any]] = []
    for rule in rules:
        target_label = resolve(rule["statement"], rule["target"])
        if target_label is None or "fy2025" not in s.statements[rule["statement"]][target_label]:
            continue
        terms: list[tuple[str, str, str, int]] = []
        missing = False
        for stmt, line, year, sign in rule["terms"]:
            display = resolve(stmt, line)
            if display is None or year not in s.statements[stmt][display]:
                missing = True
                break
            terms.append((stmt, display, year, sign))
        if missing:
            continue
        reported = s.statements[rule["statement"]][target_label]["fy2025"]
        expected = sum(sign * s.statements[stmt][line][year] for stmt, line, year, sign in terms)
        results.append(
            {
                "name": rule["name"],
                "statement": rule["statement"],
                "target": target_label,
                "reported": reported,
                "expected": expected,
                "diff": reported - expected,
                "ok": reported == expected,
                "kind": rule.get("kind")
                or ("horizontal" if rule["name"] in HORIZONTAL_RULES else "vertical"),
            }
        )
    s.results = results


# Horizontal casts agree totals *across* the statement (identities and
# roll-forwards); everything else foots a column (vertical cast).
HORIZONTAL_RULES = {
    "balance_identity",
    "retained_earnings_roll",
    "cash_tie_out",
    "ch_net_assets_identity",
    "ch_tla_identity",
}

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
    if s.page_count:
        lines.append(f"Source: PDF — {s.page_count} pages (text layer / OCR)")
    for statement in ("income", "balance", "cashflow", "equity"):
        if statement not in s.statements:
            continue
        lines.append(f"\n{titles[statement]} — FY2025 (FY2024 comparative)")
        for line_name, amounts in s.statements[statement].items():
            prior = fmt(amounts["fy2024"]).rjust(12) if "fy2024" in amounts else " " * 12
            row = f"  {line_name:<45} {fmt(amounts['fy2025']):>12}  {prior}"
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


BLUE = (0.05, 0.30, 0.95)


@step(requires=[State.results])
def mark_pdf(s: State) -> None:
    """Write `<stem>.annotated.pdf` with blue chevron cast marks.

    Marks sit *next to the figures*: an upward chevron just left of
    the current-year amount marks a vertical cast — the classic
    footing tick, pointing up at the total/subtotal the column was
    cast into; a rightward chevron just after the row's last amount
    marks a horizontal cast / roll-forward. Chevrons are
    drawn vector strokes (blue), not text glyphs; doubling marks a
    break. A line can carry both — e.g. Total assets has a footing
    (vertical, by its amount) and the balance identity (horizontal,
    after its amounts) on the same row. No-op without a PDF.
    """
    if not s.pdf_path:
        return
    try:
        import pymupdf
    except ImportError as exc:
        raise TideLockError("annotating a PDF needs pymupdf: pip install pymupdf") from exc
    src = Path(s.pdf_path)
    out = src.with_name(f"{src.stem}.annotated.pdf")
    doc = pymupdf.open(src)

    def draw_chevron_up(page: Any, x: float, y: float, *, double: bool) -> None:
        # Upward chevron for vertical casts: the footing tick, sitting
        # left of the total/subtotal amount and pointing up at it —
        # the column above was cast into this figure.
        shape = page.new_shape()
        for i in range(2 if double else 1):
            oy = y - i * 11
            shape.draw_polyline([(x, oy + 6), (x + 5, oy - 4), (x + 10, oy + 6)])
            shape.finish(color=BLUE, width=2.4, closePath=False)
        shape.commit()

    def draw_chevron_right(page: Any, x: float, y: float, *, double: bool) -> None:
        # Rightward chevron for horizontal casts / roll-forwards:
        # trails the row's amounts, pointing along the row.
        shape = page.new_shape()
        for i in range(2 if double else 1):
            ox = x + i * 11
            shape.draw_polyline([(ox, y - 6), (ox + 8, y), (ox, y + 6)])
            shape.finish(color=BLUE, width=2.4, closePath=False)
        shape.commit()

    seen: set[tuple[Any, ...]] = set()
    for result in s.results:
        loc = s.locations.get(f"{result['statement']}|{result['target']}")
        if not loc or loc["page"] >= doc.page_count:
            continue
        page = doc[int(loc["page"])]
        y = float(loc["y"]) * page.rect.height
        horizontal = result.get("kind") == "horizontal"
        key = (int(loc["page"]), round(y), horizontal, bool(result["ok"]))
        if key in seen:
            continue
        seen.add(key)
        if horizontal:
            # Just past the last amount's right edge (x_end is a box
            # center, so step past center + half box width + gap).
            x = min((float(loc["x_end"]) + 0.055) * page.rect.width, page.rect.width - 34)
            draw_chevron_right(page, x, y, double=not result["ok"])
        else:
            # Just left of the total's current-year amount (x_fy25 is
            # its box center; amount boxes are ~0.09 of page width).
            x = float(loc.get("x_fy25", loc["x_end"])) * page.rect.width - 52
            draw_chevron_up(page, max(x, 10.0), y, double=not result["ok"])
    first = doc[0]
    draw_chevron_up(first, 36, first.rect.height - 22, double=False)
    draw_chevron_right(first, 170, first.rect.height - 22, double=False)
    first.insert_text(
        (52, first.rect.height - 18),
        "vertical cast (footing tick on the total)",
        fontname="helv",
        fontsize=8,
        color=BLUE,
    )
    first.insert_text(
        (186, first.rect.height - 18),
        "horizontal cast / roll-forward (after the figures)   doubled = break",
        fontname="helv",
        fontsize=8,
        color=BLUE,
    )
    doc.save(out)
    doc.close()
    print(f"Annotated PDF: {out}")


def _cli_model(messages: Any, tool_schemas: Any = (), ctx: Any = None) -> str:
    """OpenCode CLI model (free tier refuses direct API calls; see a2ui demo)."""
    transcript = "\n\n".join(f"[{m.get('role', 'user')}]\n{m.get('content', '')}" for m in messages)
    proc = subprocess.run(
        [
            "opencode",
            "run",
            "--model",
            "opencode-go/muse-ember-1.1-free",
            transcript + "\n\nRespond with ONLY the JSON object described. No prose.",
        ],
        capture_output=True,
        text=True,
        timeout=300,
    )
    if proc.returncode != 0 or not proc.stdout.strip():
        raise TideLockError(f"opencode CLI failed: {(proc.stderr or '')[-300:]}")
    return proc.stdout.strip()


def _make_propose_casts(model: Any) -> Any:
    """LLM step: propose casts as signed-term structures (no amounts)."""

    @agent(model=model, structured=CastPlan, into=State.cast_plan)
    def propose_casts(s: State):
        """You are planning cast checks for financial statements.

        Below are extracted statement lines as "label | fy2025 | fy2024".
        Propose the arithmetic checks a reviewer would perform: every
        subtotal/total that should foot from its components (vertical
        casts), plus identities and roll-forwards across the statement
        (horizontal casts: opening prior-year balance + movements =
        closing balance; totals agreeing across sections).

        Each check: target = a label below; terms = OTHER labels below
        (or the same label with year fy2024 for roll-forwards), sign
        +1 or -1. Never invent labels. Do NOT compute any expected
        totals — arithmetic is verified deterministically downstream.
        Propose at most 20 checks, most important first.

        {s.statement_lines}
        """
        ...

    return propose_casts


_MODEL = _cli_model if os.environ.get("FINANCIAL_DEMO_LLM") else None
_steps: list[Any] = [extract_pdf_lines, parse_statements]
if _MODEL is not None:
    _steps.append(_make_propose_casts(_MODEL))
_steps += [verify_arithmetic, annotate_report, print_report, mark_pdf]
_chain = _steps[0]
for _step_node in _steps[1:]:
    _chain = _chain >> _step_node
flow = Flow(_chain)

if __name__ == "__main__":
    if len(sys.argv) > 1:
        flow.run(pdf_path=sys.argv[1])
    else:
        flow.run(raw=RAW_CSV)
