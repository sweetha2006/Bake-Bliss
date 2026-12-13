"""Consume Bake & Bliss order events and persist them to MySQL and JSONL."""

import json
import logging
import os
import re
import time
import fcntl
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path

import mysql.connector
from kafka import KafkaConsumer
from kafka.errors import KafkaError
from kafka.structs import OffsetAndMetadata, TopicPartition

from database.db_connection import get_db_connection


BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC = "cake_orders"
GROUP_ID = "bake-bliss-mysql-consumer"
ORDERS_FILE = Path(__file__).resolve().with_name("orders.jsonl")
MAX_DB_AMOUNT = Decimal("99999999.99")
CENT = Decimal("0.01")

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger("bake_bliss.order_consumer")
for noisy_logger in ("kafka", "kafka.consumer", "kafka.conn", "kafka.coordinator"):
    logging.getLogger(noisy_logger).setLevel(logging.WARNING)


class InvalidOrder(ValueError):
    """An order event is malformed or violates the consumer's contract."""


class PersistenceError(RuntimeError):
    """A database or JSONL failure should cause Kafka redelivery."""


def _money(value, field):
    if isinstance(value, bool) or value is None:
        raise InvalidOrder(f"{field} must be a valid monetary amount")
    try:
        amount = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        raise InvalidOrder(f"{field} must be a valid monetary amount") from None
    if not amount.is_finite() or amount < 0 or amount > MAX_DB_AMOUNT:
        raise InvalidOrder(f"{field} is outside the supported range")
    rounded = amount.quantize(CENT)
    if amount != rounded:
        raise InvalidOrder(f"{field} cannot have more than two decimal places")
    return rounded


def _required_text(value, field, max_length):
    if not isinstance(value, str):
        raise InvalidOrder(f"{field} must be text")
    value = value.strip()
    if not value or len(value) > max_length:
        raise InvalidOrder(f"{field} is empty or too long")
    return value


def validate_order_event(event):
    """Validate and normalize the producer's order.created event."""
    if not isinstance(event, dict) or event.get("event_type") != "order.created":
        raise InvalidOrder("message is not an order.created event")

    order_ref = _required_text(event.get("order_id"), "order_id", 32)
    if not re.fullmatch(r"[A-Za-z0-9_-]+", order_ref):
        raise InvalidOrder("order_id contains unsupported characters")

    created_at = event.get("created_at")
    if not isinstance(created_at, str):
        raise InvalidOrder("created_at must be an ISO-8601 timestamp")
    try:
        datetime.fromisoformat(created_at.replace("Z", "+00:00"))
    except ValueError:
        raise InvalidOrder("created_at must be an ISO-8601 timestamp") from None

    customer = event.get("customer")
    delivery = event.get("delivery")
    if not isinstance(customer, dict) or not isinstance(delivery, dict):
        raise InvalidOrder("customer and delivery must be objects")
    customer_data = {
        "name": _required_text(customer.get("name"), "customer.name", 120),
        "email": _required_text(customer.get("email"), "customer.email", 254).lower(),
        "phone": customer.get("phone", ""),
        "address": _required_text(customer.get("address"), "customer.address", 1000),
    }
    if not re.fullmatch(r"[^\s@]+@[^\s@]+\.[^\s@]+", customer_data["email"]):
        raise InvalidOrder("customer.email is invalid")
    if not isinstance(customer_data["phone"], str) or len(customer_data["phone"]) > 32:
        raise InvalidOrder("customer.phone must be text no longer than 32 characters")
    customer_data["phone"] = customer_data["phone"].strip()

    customer_id = event.get("customer_id")
    if customer_id is not None and (
        isinstance(customer_id, bool) or not isinstance(customer_id, int) or customer_id <= 0
    ):
        raise InvalidOrder("customer_id must be a positive integer or null")

    delivery_date_text = _required_text(delivery.get("date"), "delivery.date", 10)
    try:
        delivery_date = date.fromisoformat(delivery_date_text)
    except ValueError:
        raise InvalidOrder("delivery.date must use YYYY-MM-DD") from None
    delivery_time = _required_text(delivery.get("time"), "delivery.time", 40)
    instructions = delivery.get("instructions", "")
    if not isinstance(instructions, str) or len(instructions) > 300:
        raise InvalidOrder("delivery.instructions must be text no longer than 300 characters")

    payment_method = event.get("payment_method")
    if not isinstance(payment_method, str) or payment_method not in {"cod", "upi", "card"}:
        raise InvalidOrder("payment_method is unsupported")

    raw_items = event.get("items")
    if not isinstance(raw_items, list) or not 1 <= len(raw_items) <= 50:
        raise InvalidOrder("items must contain between 1 and 50 entries")
    items = []
    for raw_item in raw_items:
        if not isinstance(raw_item, dict):
            raise InvalidOrder("each item must be an object")
        cake_id = raw_item.get("product_id")
        quantity = raw_item.get("quantity")
        if isinstance(cake_id, bool) or not isinstance(cake_id, int) or cake_id <= 0:
            raise InvalidOrder("item product_id must be a positive integer")
        if isinstance(quantity, bool) or not isinstance(quantity, int) or not 1 <= quantity <= 10:
            raise InvalidOrder("item quantity must be a whole number from 1 to 10")
        cake_name = _required_text(raw_item.get("name"), "item.name", 100)
        weight = _required_text(raw_item.get("weight", "500 g"), "item.weight", 20)
        if weight not in {"500 g", "1 kg", "2 kg"}:
            raise InvalidOrder("item.weight is unsupported")
        message = raw_item.get("message", "")
        if not isinstance(message, str) or len(message) > 120:
            raise InvalidOrder("item.message must be text no longer than 120 characters")
        unit_price = _money(raw_item.get("unit_price"), "item.unit_price")
        item_total = _money(raw_item.get("line_total"), "item.line_total")
        if unit_price * quantity != item_total:
            raise InvalidOrder("item.line_total does not match price times quantity")
        items.append({
            "cake_id": cake_id,
            "cake_name": cake_name,
            "weight": weight,
            "message": message.strip(),
            "unit_price": unit_price,
            "quantity": quantity,
            "item_total": item_total,
        })

    amounts = event.get("amounts")
    if not isinstance(amounts, dict):
        raise InvalidOrder("amounts must be an object")
    subtotal = _money(amounts.get("subtotal"), "amounts.subtotal")
    delivery_charge = _money(amounts.get("delivery"), "amounts.delivery")
    discount = _money(amounts.get("discount", "0.00"), "amounts.discount")
    total_amount = _money(amounts.get("total"), "amounts.total")
    if sum((item["item_total"] for item in items), Decimal("0.00")) != subtotal:
        raise InvalidOrder("amounts.subtotal does not match item totals")
    if subtotal + delivery_charge - discount != total_amount:
        raise InvalidOrder("amounts.total does not match subtotal, delivery and discount")

    return {
        "order_ref": order_ref,
        "created_at": created_at,
        "customer_id": customer_id,
        "customer": customer_data,
        "delivery": {
            "date": delivery_date,
            "time": delivery_time,
            "instructions": instructions.strip(),
        },
        "payment_method": payment_method,
        "items": items,
        "subtotal": subtotal,
        "delivery_charge": delivery_charge,
        "discount": discount,
        "total_amount": total_amount,
    }


def persist_order(order):
    """Persist an order and its lines atomically; return False for an existing ref."""
    connection = get_db_connection()
    if connection is None:
        raise PersistenceError("MySQL connection is unavailable")

    cursor = None
    try:
        cursor = connection.cursor(dictionary=True)
        connection.start_transaction()

        cursor.execute("SELECT order_id FROM orders WHERE order_ref = %s FOR UPDATE", (order["order_ref"],))
        existing = cursor.fetchone()
        if existing:
            connection.commit()
            return False

        customer_id = order["customer_id"]
        if customer_id is not None:
            cursor.execute("SELECT customer_id FROM customers WHERE customer_id = %s", (customer_id,))
            if cursor.fetchone() is None:
                raise PersistenceError("order references a customer that does not exist")

        cake_ids = list({item["cake_id"] for item in order["items"]})
        placeholders = ", ".join(["%s"] * len(cake_ids))
        cursor.execute(f"SELECT cake_id FROM cakes WHERE cake_id IN ({placeholders})", tuple(cake_ids))
        found_cakes = {row["cake_id"] for row in cursor.fetchall()}
        if found_cakes != set(cake_ids):
            raise PersistenceError("order references a cake that does not exist")

        cursor.execute(
            """
            INSERT INTO orders (
                order_ref, customer_id, customer_name, customer_email, customer_phone,
                customer_address, delivery_date, delivery_time, delivery_instructions,
                subtotal, delivery_charge, discount, total_amount,
                payment_method, payment_status, order_status
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                order["order_ref"], customer_id, order["customer"]["name"], order["customer"]["email"],
                order["customer"]["phone"], order["customer"]["address"], order["delivery"]["date"],
                order["delivery"]["time"], order["delivery"]["instructions"], order["subtotal"],
                order["delivery_charge"], order["discount"], order["total_amount"],
                order["payment_method"], "Pending", "Received",
            ),
        )
        order_pk = cursor.lastrowid
        for item in order["items"]:
            cursor.execute(
                """
                INSERT INTO order_items (
                    order_id, cake_id, cake_name, unit_price, quantity, item_total, weight, cake_message
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    order_pk, item["cake_id"], item["cake_name"], item["unit_price"],
                    item["quantity"], item["item_total"], item["weight"], item["message"],
                ),
            )
        connection.commit()
        return True
    except mysql.connector.Error as exc:
        connection.rollback()
        # A unique order_ref collision is a safe duplicate delivery.
        if getattr(exc, "errno", None) == 1062:
            return False
        raise PersistenceError("MySQL order transaction failed") from exc
    except Exception:
        connection.rollback()
        raise
    finally:
        if cursor:
            cursor.close()
        connection.close()


def _load_logged_order_refs(path):
    references = set()
    if not path.exists():
        return references
    with path.open("r", encoding="utf-8") as file:
        for line_number, line in enumerate(file, start=1):
            try:
                saved = json.loads(line)
                reference = saved.get("order_id") if isinstance(saved, dict) else None
                if reference:
                    references.add(reference)
            except json.JSONDecodeError:
                logger.warning("Ignoring malformed JSONL line %d in %s", line_number, path.name)
    return references


def append_order_once(event, known_refs):
    """Append one raw event line; avoid duplicate lines when Kafka redelivers."""
    order_ref = event["order_id"]
    ORDERS_FILE.parent.mkdir(parents=True, exist_ok=True)
    with ORDERS_FILE.open("a+", encoding="utf-8", newline="\n") as file:
        fcntl.flock(file.fileno(), fcntl.LOCK_EX)
        try:
            file.seek(0)
            for line in file:
                try:
                    saved = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if isinstance(saved, dict) and saved.get("order_id") == order_ref:
                    known_refs.add(order_ref)
                    return False
            file.seek(0, os.SEEK_END)
            file.write(json.dumps(event, ensure_ascii=False, separators=(",", ":")) + "\n")
            file.flush()
            os.fsync(file.fileno())
            known_refs.add(order_ref)
            return True
        finally:
            fcntl.flock(file.fileno(), fcntl.LOCK_UN)


def _commit_message(consumer, message):
    partition = TopicPartition(message.topic, message.partition)
    consumer.commit({partition: OffsetAndMetadata(message.offset + 1, None)})


def _print_order(event, message, duplicate):
    cake_names = ", ".join(item["name"] for item in event["items"])
    quantities = ", ".join(str(item["quantity"]) for item in event["items"])
    label = "Duplicate already persisted" if duplicate else "Order processed"
    print(
        f"{label}: order_id={event['order_id']} | customer={event['customer']['name']} "
        f"| cake={cake_names} | quantity={quantities} "
        f"| total={event['amounts']['total']} {event['amounts'].get('currency', 'INR')} "
        f"| topic={message.topic} | partition={message.partition} | offset={message.offset}",
        flush=True,
    )


def _consume_forever():
    known_refs = _load_logged_order_refs(ORDERS_FILE)
    logger.info("Starting topic=%s group_id=%s", TOPIC, GROUP_ID)
    while True:
        consumer = None
        try:
            consumer = KafkaConsumer(
                TOPIC,
                bootstrap_servers=BOOTSTRAP_SERVERS,
                group_id=GROUP_ID,
                enable_auto_commit=False,
                auto_offset_reset="earliest",
                consumer_timeout_ms=0,
            )
            while True:
                records = consumer.poll(timeout_ms=1000, max_records=1)
                for messages in records.values():
                    for message in messages:
                        try:
                            if message.value is None:
                                raise InvalidOrder("message value is empty")
                            event = json.loads(message.value.decode("utf-8"))
                            validated = validate_order_event(event)
                        except (UnicodeDecodeError, json.JSONDecodeError, InvalidOrder) as exc:
                            logger.error(
                                "Skipping invalid message topic=%s partition=%d offset=%d: %s",
                                message.topic, message.partition, message.offset, exc,
                            )
                            _commit_message(consumer, message)
                            continue

                        duplicate = not persist_order(validated)
                        append_order_once(event, known_refs)
                        _commit_message(consumer, message)
                        _print_order(event, message, duplicate)
        except KeyboardInterrupt:
            logger.info("Consumer stopped by user")
            return
        except (KafkaError, PersistenceError, OSError, mysql.connector.Error):
            logger.exception("Consumer processing failed; restarting without committing the failed offset")
            time.sleep(3)
        except Exception:
            logger.exception("Unexpected consumer failure; restarting")
            time.sleep(3)
        finally:
            if consumer is not None:
                try:
                    consumer.close(autocommit=False)
                except Exception:
                    logger.exception("Error while closing Kafka consumer")


if __name__ == "__main__":
    _consume_forever()
