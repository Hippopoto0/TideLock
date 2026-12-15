"""
examples/sales_pipeline.py — DataFrame pipeline with checkpointing
====================================================================

Generates synthetic sales data (as CSV), loads/cleans it as DataFrames,
computes a summary, and exports results. Between steps, DataFrames are
checkpointed as per-field SQLite files with their dtypes intact, so
resume and the TUI/`show` see exactly what the step produced.

Run:
    uv run python examples/sales_pipeline.py run
    uv run python examples/sales_pipeline.py inspect
    uv run python examples/sales_pipeline.py resume last --from-node clean_data
"""

from __future__ import annotations

import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import typer

from tidelock import Flow, PipelineState, cli, step

_LOGS_DIR = Path(__file__).parent / "logs"
_LOGS_DIR.mkdir(exist_ok=True)

CATEGORIES = ["Electronics", "Clothing", "Home", "Books", "Sports"]
STATUSES = ["shipped", "pending", "cancelled", "returned"]
CURRENCIES = ["USD", "EUR", "GBP", "JPY"]


class State(PipelineState):
    model_config = {"arbitrary_types_allowed": True}

    csv_path: str = ""
    orders: pd.DataFrame = pd.DataFrame()
    cleaned: pd.DataFrame = pd.DataFrame()
    summary: pd.DataFrame = pd.DataFrame()


@step(writes=[State.csv_path])
def generate_data(s: State):
    path = _LOGS_DIR / "sales_orders.csv"
    rows: list[dict] = []
    base = datetime(2025, 1, 1)
    for i in range(200):
        qty = random.randint(1, 20)
        unit_price = round(random.uniform(5.0, 500.0), 2)
        rows.append(
            {
                "order_id": f"ORD-{1000 + i}",
                "date": (base + timedelta(days=random.randint(0, 365))).strftime("%Y-%m-%d"),
                "category": random.choice(CATEGORIES),
                "product": f"Product-{random.randint(1, 50)}",
                "quantity": qty,
                "unit_price": unit_price,
                "total": round(qty * unit_price, 2),
                "currency": random.choice(CURRENCIES),
                "status": random.choice(STATUSES),
                "customer_id": f"CUST-{random.randint(100, 999)}",
            }
        )
    rows[0]["quantity"] = -5
    rows[1]["total"] = None
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    s.csv_path = str(path)
    typer.echo(f"    generated 200 orders → {path}")


@step(requires=[State.csv_path], writes=[State.orders])
def load_data(s: State):
    s.orders = pd.read_csv(s.csv_path)
    typer.echo(f"    loaded {len(s.orders)} orders")


@step(requires=[State.orders], writes=[State.cleaned])
def clean_data(s: State):
    df = s.orders.copy()
    df = df[df["quantity"] > 0]
    df = df.dropna(subset=["total"])
    df = df[df["total"] > 0]
    rates = {"USD": 1.0, "EUR": 1.08, "GBP": 1.26, "JPY": 0.0067}
    df["revenue_usd"] = df.apply(lambda r: r["total"] * rates.get(r["currency"], 1.0), axis=1)
    df["date"] = pd.to_datetime(df["date"])
    df["month"] = df["date"].dt.to_period("M").astype(str)
    s.cleaned = df.reset_index(drop=True)
    typer.echo(f"    cleaned → {len(s.cleaned)} rows")


@step(requires=[State.cleaned], writes=[State.summary])
def compute_summary(s: State):
    s.summary = (
        s.cleaned.groupby(["category", "month"], as_index=False)
        .agg(total_orders=("order_id", "count"), total_revenue=("revenue_usd", "sum"))
        .round(2)
        .sort_values(["category", "month"])
    )
    typer.echo(f"    summary: {len(s.summary)} rows")


@step(requires=[State.cleaned, State.summary])
def export_results(s: State):
    s.cleaned.to_csv(_LOGS_DIR / "cleaned_orders.csv", index=False)
    s.summary.to_csv(_LOGS_DIR / "summary_by_category.csv", index=False)
    typer.echo(f"    cleaned → {_LOGS_DIR / 'cleaned_orders.csv'}")
    typer.echo(f"    summary → {_LOGS_DIR / 'summary_by_category.csv'}")


flow = Flow(generate_data >> load_data >> clean_data >> compute_summary >> export_results)

if __name__ == "__main__":
    cli()
