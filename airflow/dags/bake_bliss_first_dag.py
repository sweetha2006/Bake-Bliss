"""Scheduled MySQL order analytics for Bake & Bliss (Airflow 3.x)."""

from __future__ import annotations

import csv
import json
import re
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path

from airflow.sdk import dag, get_current_context, task

PROJECT_ROOT = Path(__file__).resolve().parents[2]
REPORTS_DIR = PROJECT_ROOT / "reports"
STAGING_DIR = REPORTS_DIR / ".staging"
REJECTED_DIR = REPORTS_DIR / "rejected"
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


def _db_connection():
    """Use the project's dotenv-aware connection helper; keep credentials out of the DAG."""
    from database.db_connection import get_db_connection
    connection = get_db_connection()
    if connection is None:
        raise RuntimeError("Could not connect to the Bake & Bliss MySQL database")
    return connection


def _run_token(run_id):
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", str(run_id))[:120]


def _json_default(value):
    if isinstance(value, Decimal):
        return str(value)
    if hasattr(value, "isoformat"):
        return value.isoformat()
    raise TypeError(f"Cannot serialize {type(value).__name__}")


def _decimal(value, field):
    try:
        amount = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise ValueError(f"{field} is not a valid amount") from None
    if not amount.is_finite() or amount < 0:
        raise ValueError(f"{field} must be a non-negative finite amount")
    return amount.quantize(Decimal("0.01"))


def _read_json(path):
    with Path(path).open("r", encoding="utf-8") as file:
        return json.load(file)


def _write_json(path, payload):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = path.with_suffix(path.suffix + ".tmp")
    temp_path.write_text(json.dumps(payload, ensure_ascii=False, default=_json_default), encoding="utf-8")
    temp_path.replace(path)
    return str(path)


@dag(
    dag_id="bake_bliss_first_dag",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "bake_bliss", "retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["bake_bliss", "mysql", "sales-analytics"],
    doc_md="Extracts MySQL orders, validates and aggregates sales, writes a CSV report, and refreshes MySQL analytics tables. Kafka consumption remains in order_consumer.py.",
)
def bake_bliss_pipeline():
    @task
    def extract_orders() -> str:
        """Extract actual order headers and lines into run-scoped JSON staging."""
        run_id = get_current_context()["run_id"]
        connection = _db_connection()
        cursor = None
        try:
            cursor = connection.cursor(dictionary=True)
            cursor.execute(
                """
                SELECT order_id, order_ref, order_date, customer_id, customer_name,
                       customer_email, subtotal, delivery_charge, discount, total_amount,
                       payment_method, payment_status, order_status
                FROM orders ORDER BY order_id
                """
            )
            orders = cursor.fetchall()
            cursor.execute(
                """
                SELECT order_id, cake_id, cake_name, unit_price, quantity,
                       item_total, weight, cake_message
                FROM order_items ORDER BY order_id, item_id
                """
            )
            lines = cursor.fetchall()
        finally:
            if cursor:
                cursor.close()
            connection.close()

        orders_by_id = {}
        for order in orders:
            order["items"] = []
            orders_by_id[order["order_id"]] = order
        for line in lines:
            order = orders_by_id.get(line["order_id"])
            if order is not None:
                order["items"].append(line)

        path = STAGING_DIR / f"orders_{_run_token(run_id)}.json"
        return _write_json(path, list(orders_by_id.values()))

    @task
    def validate_orders(extract_path: str) -> str:
        """Keep valid rows; write bad records and validation reasons to quarantine."""
        run_id = get_current_context()["run_id"]
        records = _read_json(extract_path)
        valid, rejected = [], []
        for order in records:
            errors = []
            if not isinstance(order, dict):
                rejected.append({"record": order, "errors": ["order row is not an object"]})
                continue
            for field in ("order_id", "order_ref", "order_date", "subtotal", "delivery_charge", "discount", "total_amount", "payment_status", "order_status"):
                if order.get(field) is None or order.get(field) == "":
                    errors.append(f"missing {field}")
            items = order.get("items")
            if not isinstance(items, list) or not items:
                errors.append("order has no item rows")
                items = []

            item_sum = Decimal("0.00")
            for index, item in enumerate(items):
                try:
                    quantity = item.get("quantity")
                    if isinstance(quantity, bool) or not isinstance(quantity, int) or quantity <= 0:
                        raise ValueError("quantity must be a positive integer")
                    unit_price = _decimal(item.get("unit_price"), "unit_price")
                    item_total = _decimal(item.get("item_total"), "item_total")
                    if unit_price * quantity != item_total:
                        raise ValueError("item_total does not equal unit_price times quantity")
                    item_sum += item_total
                except (ValueError, TypeError, AttributeError) as exc:
                    errors.append(f"item {index + 1}: {exc}")

            try:
                subtotal = _decimal(order.get("subtotal"), "subtotal")
                delivery = _decimal(order.get("delivery_charge"), "delivery_charge")
                discount = _decimal(order.get("discount"), "discount")
                total = _decimal(order.get("total_amount"), "total_amount")
                if item_sum != subtotal:
                    errors.append("subtotal does not match item totals")
                if subtotal + delivery - discount != total:
                    errors.append("total_amount does not match subtotal + delivery_charge - discount")
            except ValueError as exc:
                errors.append(str(exc))

            if errors:
                rejected.append({"record": order, "errors": errors})
            else:
                valid.append(order)

        token = _run_token(run_id)
        REJECTED_DIR.mkdir(parents=True, exist_ok=True)
        reject_path = REJECTED_DIR / f"invalid_orders_{token}.jsonl"
        with reject_path.open("w", encoding="utf-8") as file:
            for record in rejected:
                file.write(json.dumps(record, ensure_ascii=False, default=_json_default) + "\n")
        valid_path = STAGING_DIR / f"validated_orders_{token}.json"
        _write_json(valid_path, valid)
        print(f"Validated {len(valid)} orders; rejected {len(rejected)} invalid records to {reject_path}")
        return str(valid_path)

    @task
    def transform_sales(validated_path: str) -> str:
        """Calculate sales totals, daily revenue, cake sales and status summaries."""
        run_id = get_current_context()["run_id"]
        orders = _read_json(validated_path)
        daily = defaultdict(lambda: {"order_count": 0, "revenue": Decimal("0.00"), "quantity": 0})
        cakes = defaultdict(lambda: {"cake_name": "", "quantity_sold": 0, "revenue": Decimal("0.00")})
        payments = defaultdict(lambda: {"order_count": 0, "revenue": Decimal("0.00")})
        payment_methods = defaultdict(lambda: {"order_count": 0, "revenue": Decimal("0.00")})
        statuses = defaultdict(lambda: {"order_count": 0, "revenue": Decimal("0.00")})
        total_sales, total_quantity = Decimal("0.00"), 0

        for order in orders:
            revenue = _decimal(order["total_amount"], "total_amount")
            order_date = str(order["order_date"])[:10]
            quantity_for_order = sum(int(item["quantity"]) for item in order["items"])
            daily[order_date]["order_count"] += 1
            daily[order_date]["revenue"] += revenue
            daily[order_date]["quantity"] += quantity_for_order
            total_sales += revenue
            total_quantity += quantity_for_order
            payments[str(order["payment_status"])]["order_count"] += 1
            payments[str(order["payment_status"])]["revenue"] += revenue
            payment_method = str(order.get("payment_method") or "Unspecified")
            payment_methods[payment_method]["order_count"] += 1
            payment_methods[payment_method]["revenue"] += revenue
            statuses[str(order["order_status"])]["order_count"] += 1
            statuses[str(order["order_status"])]["revenue"] += revenue
            for item in order["items"]:
                cake_key = (int(item["cake_id"]), str(item["cake_name"]))
                cakes[cake_key]["cake_name"] = cake_key[1]
                cakes[cake_key]["quantity_sold"] += int(item["quantity"])
                cakes[cake_key]["revenue"] += _decimal(item["item_total"], "item_total")

        best_sellers = [
            {"cake_id": cake_id, "cake_name": values["cake_name"], "quantity_sold": values["quantity_sold"], "revenue": values["revenue"]}
            for (cake_id, _), values in sorted(cakes.items(), key=lambda row: (-row[1]["quantity_sold"], row[0][1].lower()))
        ]
        analytics = {
            "total_orders": len(orders),
            # Revenue is the final amount charged, including delivery and less discounts.
            "total_sales": total_sales,
            "total_quantity": total_quantity,
            "daily_sales": [{"sales_date": day, **values} for day, values in sorted(daily.items())],
            "best_selling_cakes": best_sellers,
            "payment_status_summary": [{"status": key, **value} for key, value in sorted(payments.items())],
            "payment_method_summary": [{"method": key, **value} for key, value in sorted(payment_methods.items())],
            "order_status_summary": [{"status": key, **value} for key, value in sorted(statuses.items())],
            "orders": orders,
        }
        path = STAGING_DIR / f"analytics_{_run_token(run_id)}.json"
        return _write_json(path, analytics)

    @task
    def generate_report(analytics_path: str) -> str:
        """Write a categorized CSV with summary, daily, cake, status and item rows."""
        analytics = _read_json(analytics_path)
        REPORTS_DIR.mkdir(parents=True, exist_ok=True)
        report_path = REPORTS_DIR / f"sales_report_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}.csv"
        fields = ["section", "period", "label", "order_count", "revenue", "quantity", "cake_id", "cake_name", "unit_price", "item_total", "order_ref", "payment_status", "order_status", "payment_method", "delivery_charge", "discount"]
        temp_path = report_path.with_suffix(".csv.tmp")
        with temp_path.open("w", newline="", encoding="utf-8-sig") as file:
            writer = csv.DictWriter(file, fieldnames=fields)
            writer.writeheader()
            writer.writerow({"section": "SUMMARY", "label": "Total orders", "order_count": analytics["total_orders"]})
            writer.writerow({"section": "SUMMARY", "label": "Total sales (charged amount)", "revenue": analytics["total_sales"]})
            writer.writerow({"section": "SUMMARY", "label": "Total quantity sold", "quantity": analytics["total_quantity"]})
            for row in analytics["daily_sales"]:
                writer.writerow({"section": "DAILY_REVENUE", "period": row["sales_date"], "order_count": row["order_count"], "revenue": row["revenue"], "quantity": row["quantity"]})
            for rank, row in enumerate(analytics["best_selling_cakes"], start=1):
                writer.writerow({"section": "BEST_SELLING_CAKE", "label": rank, "cake_id": row["cake_id"], "cake_name": row["cake_name"], "quantity": row["quantity_sold"], "revenue": row["revenue"]})
            for row in analytics["payment_status_summary"]:
                writer.writerow({"section": "PAYMENT_STATUS", "label": row["status"], "order_count": row["order_count"], "revenue": row["revenue"]})
            for row in analytics["payment_method_summary"]:
                writer.writerow({"section": "PAYMENT_METHOD", "label": row["method"], "order_count": row["order_count"], "revenue": row["revenue"]})
            for row in analytics["order_status_summary"]:
                writer.writerow({"section": "ORDER_STATUS", "label": row["status"], "order_count": row["order_count"], "revenue": row["revenue"]})
            for order in analytics["orders"]:
                for item in order["items"]:
                    writer.writerow({
                        "section": "ORDER_ITEM", "period": str(order["order_date"])[:10],
                        "cake_id": item["cake_id"], "cake_name": item["cake_name"],
                        "quantity": item["quantity"], "unit_price": item["unit_price"],
                        "item_total": item["item_total"], "order_ref": order["order_ref"],
                        "payment_status": order["payment_status"], "order_status": order["order_status"],
                        "payment_method": order["payment_method"], "delivery_charge": order["delivery_charge"],
                        "discount": order["discount"], "revenue": order["total_amount"],
                    })
        temp_path.replace(report_path)
        print(f"Sales report written to {report_path}")
        return str(report_path)

    @task
    def load_analytics(analytics_path: str) -> None:
        """Refresh analytics reporting tables within one MySQL transaction."""
        analytics = _read_json(analytics_path)
        connection = _db_connection()
        cursor = None
        try:
            cursor = connection.cursor()
            connection.start_transaction()
            cursor.execute(
                """
                INSERT INTO analytics_overview (snapshot_id, total_orders, total_sales, total_quantity)
                VALUES (1, %s, %s, %s)
                ON DUPLICATE KEY UPDATE total_orders = VALUES(total_orders),
                    total_sales = VALUES(total_sales), total_quantity = VALUES(total_quantity),
                    refreshed_at = CURRENT_TIMESTAMP
                """,
                (analytics["total_orders"], analytics["total_sales"], analytics["total_quantity"]),
            )
            for table in ("analytics_daily_sales", "analytics_best_selling_cakes", "analytics_payment_status", "analytics_payment_method", "analytics_order_status"):
                cursor.execute(f"DELETE FROM {table}")
            for row in analytics["daily_sales"]:
                cursor.execute(
                    "INSERT INTO analytics_daily_sales (sales_date, order_count, revenue, total_quantity) VALUES (%s, %s, %s, %s)",
                    (row["sales_date"], row["order_count"], row["revenue"], row["quantity"]),
                )
            for rank, row in enumerate(analytics["best_selling_cakes"], start=1):
                cursor.execute(
                    "INSERT INTO analytics_best_selling_cakes (cake_id, cake_name, quantity_sold, revenue, rank_position) VALUES (%s, %s, %s, %s, %s)",
                    (row["cake_id"], row["cake_name"], row["quantity_sold"], row["revenue"], rank),
                )
            for table, rows in (("analytics_payment_status", analytics["payment_status_summary"]), ("analytics_order_status", analytics["order_status_summary"])):
                for row in rows:
                    cursor.execute(f"INSERT INTO {table} (status, order_count, revenue) VALUES (%s, %s, %s)", (row["status"], row["order_count"], row["revenue"]))
            for row in analytics["payment_method_summary"]:
                cursor.execute(
                    "INSERT INTO analytics_payment_method (method, order_count, revenue) VALUES (%s, %s, %s)",
                    (row["method"], row["order_count"], row["revenue"]),
                )
            connection.commit()
            print("MySQL analytics snapshot loaded successfully")
        except Exception:
            connection.rollback()
            raise
        finally:
            if cursor:
                cursor.close()
            connection.close()

    extracted = extract_orders()
    validated = validate_orders(extracted)
    transformed = transform_sales(validated)
    report = generate_report(transformed)
    analytics_load = load_analytics(transformed)
    report >> analytics_load


bake_bliss_pipeline()
