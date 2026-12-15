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


class TestPdfExtraction(unittest.TestCase):
    def test_statements_from_lines_columns_and_headings(self) -> None:
        page_lines = [
            [
                [[0.05, "INCOME STATEMENT"]],
                [[0.05, "TURNOVER"], [0.6, "38,152,480"], [0.85, "31,603,464"]],
                [[0.05, "Cost of sales"], [0.6, "12,623,884"], [0.85, "9,615,421"]],
                [[0.05, "GROSS PROFIT"], [0.6, "25,528,596"], [0.85, "21,988,043"]],
                [[0.05, "Our robust balance sheet is strong"]],
            ],
            [
                [[0.05, "BALANCE SHEET"]],
                [[0.05, "NET ASSETS"], [0.6, "17,804,008"]],
                [[0.05, "SHAREHOLDERS' FUNDS"], [0.6, "17,804,008"]],
            ],
        ]
        statements = fa.statements_from_lines(page_lines)
        self.assertEqual(statements["income"]["TURNOVER"], {"fy2025": 38152480, "fy2024": 31603464})
        self.assertEqual(statements["income"]["Cost of sales"]["fy2025"], 12623884)
        # Prose mentioning "balance sheet" must not flip the section.
        self.assertEqual(statements["balance"]["NET ASSETS"]["fy2025"], 17804008)
        # Canonical-resolution identity checks run and verify end-to-end.
        result = fa.flow.run(page_lines=page_lines)
        self.assertEqual(result.status, "completed")
        by_name = {r["name"]: r for r in result.state.results}
        self.assertTrue(by_name["ch_gross_profit"]["ok"])
        self.assertTrue(by_name["ch_net_assets_identity"]["ok"])

    def test_pdf_text_layer_and_ocr_paths(self) -> None:
        import importlib.util

        pymupdf = importlib.util.find_spec("pymupdf")
        if pymupdf is None:
            self.skipTest("pymupdf not installed")
        import pymupdf as fitz

        with __import__("tempfile").TemporaryDirectory() as tmp:
            text_pdf = f"{tmp}/text.pdf"
            doc = fitz.open()
            page = doc.new_page()
            page.insert_text((72, 72), "BALANCE SHEET")
            page.insert_text((72, 120), "NET ASSETS")
            page.insert_text((400, 120), "100")
            page.insert_text((72, 150), "TOTAL SHAREHOLDERS FUNDS")
            page.insert_text((400, 150), "100")
            doc.save(text_pdf)
            pages = fa.pdf_page_lines(text_pdf)
            statements = fa.statements_from_lines(pages)
            self.assertEqual(statements["balance"]["NET ASSETS"]["fy2025"], 100)

            rapid = importlib.util.find_spec("rapidocr_onnxruntime")
            if rapid is None:
                self.skipTest("rapidocr not installed (OCR path)")
            # Image-only PDF: render the text page, embed as image, OCR it back.
            pix = page.get_pixmap(dpi=150)
            img_pdf = f"{tmp}/scanned.pdf"
            img_doc = fitz.open()
            img_page = img_doc.new_page(width=pix.width, height=pix.height)
            img_page.insert_image(img_page.rect, pixmap=pix)
            img_doc.save(img_pdf)
            ocr_pages = fa.pdf_page_lines(img_pdf)
            joined = " ".join(str(box[1]) for pg in ocr_pages for line in pg for box in line)
            self.assertIn("NET", joined.upper().replace(" ", ""))

    def test_annotated_pdf_marks_both_casts_on_same_row(self) -> None:
        import importlib.util

        if importlib.util.find_spec("pymupdf") is None:
            self.skipTest("pymupdf not installed")
        import tempfile

        import pymupdf

        with tempfile.TemporaryDirectory() as tmp:
            src = f"{tmp}/balance.pdf"
            doc = pymupdf.open()
            page = doc.new_page()
            page.insert_text((72, 60), "BALANCE SHEET")
            rows = [
                ("Current assets", "900"),
                ("Fixed assets", "100"),
                ("Total assets", "900"),  # footing BREAK (900 != 1000)
                ("Total liabilities", "400"),
                ("Total equity", "500"),  # identity: 400 + 500 == 900 verified
            ]
            for i, (label, amount) in enumerate(rows):
                y = 110 + i * 30
                page.insert_text((72, y), label)
                page.insert_text((400, y), amount)
            doc.save(src)
            doc.close()

            result = fa.flow.run(pdf_path=src)
            self.assertEqual(result.status, "completed")
            out = Path(src).with_name("balance.annotated.pdf")
            self.assertTrue(out.exists())
            annotated = pymupdf.open(out)
            text = "\n".join(pg.get_text() for pg in annotated)
            self.assertIn("vertical cast", text)  # legend on page 1
            drawings = [d for pg in annotated for d in pg.get_drawings()]
            blue = [d for d in drawings if d.get("color") and round(d["color"][2], 2) > 0.9]
            self.assertTrue(blue, "expected blue vector chevrons in annotated PDF")


if __name__ == "__main__":
    unittest.main()
