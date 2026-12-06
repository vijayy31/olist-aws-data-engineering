import json
from decimal import Decimal
from pathlib import Path

import pandas as pd

project = Path(__file__).resolve().parent/"olist_ecommerce_dataset"


def read_source(name):
    return pd.read_csv(project / f"olist_{name}_dataset.csv", dtype=str)


orders = read_source("orders")
items = read_source("order_items")
payments = read_source("order_payments")
customers = read_source("customers")

# Derive the month once from the order purchase date.
purchase_month = pd.to_datetime(
    orders["order_purchase_timestamp"], errors="raise"
).dt.strftime("%Y-%m")

for month in ["2017-01", "2017-02", "2017-03"]:
    batch_id = "batch_" + month.replace("-", "_")
    folder = project / "batches" / batch_id
    folder.mkdir(parents=True, exist_ok=True)

    # First, select this month's orders.
    month_orders = orders.loc[purchase_month == month]
    if month_orders.empty:
        raise ValueError(f"No orders found for {month}")

    # Then, use those orders to find the related rows in the other files.
    order_ids = month_orders["order_id"]
    customer_ids = month_orders["customer_id"]

    month_items = items.loc[items["order_id"].isin(order_ids)]
    month_payments = payments.loc[payments["order_id"].isin(order_ids)]
    month_customers = customers.loc[customers["customer_id"].isin(customer_ids)]

    batch_files = {
        "orders.csv": month_orders,
        "order_items.csv": month_items,
        "order_payments.csv": month_payments,
        "customers.csv": month_customers,
    }

    for filename, data in batch_files.items():
        data.to_csv(folder / filename, index=False)

    # Save source totals so we can check Glue and Redshift later.
    payment_total = sum(month_payments["payment_value"].map(Decimal), Decimal("0"))
    manifest = {
        "batch_id": batch_id,
        "purchase_month": month,
        "row_counts": {name: len(data) for name, data in batch_files.items()},
        "payment_total_brl": f"{payment_total:.2f}",
    }
    (folder / "manifest.json").write_text(
        json.dumps(manifest, indent=2), encoding="utf-8"
    )

    print(f"{batch_id}: {len(month_orders):,} orders, R${payment_total:,.2f}")