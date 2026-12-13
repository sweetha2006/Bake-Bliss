"""
Bake & Bliss - Flask application.

All product data lives in PRODUCTS below. Later, replace it with MySQL queries
(e.g. SELECT * FROM cakes) and keep the same dict shape so templates and JS keep working.

Integrations:
  - MySQL         -> customers and authoritative cake prices/stock
  - Apache Kafka  -> publish acknowledged "order.created" events
  - Google Sheets -> consumer appends each order row
  - Admin panel   -> separate blueprint
"""
import os
import json
import uuid
import re
import hmac
import secrets
from pathlib import Path
from decimal import Decimal, InvalidOperation
from datetime import datetime, timezone

from kafka import KafkaProducer

from flask import Flask, render_template, request, jsonify, abort, session, redirect, url_for
from werkzeug.security import generate_password_hash, check_password_hash
from mysql.connector import IntegrityError
from dotenv import load_dotenv
from database.db_connection import get_db_connection

# Resolve .env relative to this file so Flask works when launched outside the project cwd.
load_dotenv(Path(__file__).resolve().with_name(".env"), override=False)

app = Flask(__name__)
app.config["SECRET_KEY"] = os.environ.get("FLASK_SECRET_KEY")


def _configured_admin_emails():
    return {
        address.strip().casefold()
        for address in os.environ.get("ADMIN_EMAILS", "").split(",")
        if address.strip()
    }

# Kafka Producer configuration
producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    key_serializer=lambda key: key.encode("utf-8"),
    acks="all",
    retries=5,
)

# --------------------------------------------------------------------------
# Sample catalogue (INR). Product photos are stored under static/images/cakes/.
# --------------------------------------------------------------------------
PRODUCTS = [
    {"id": 1, "slug": "chocolate-truffle", "image": "chocolate-truffle.jpg", "gallery": ["chocolate-truffle.jpg", "chocolate-truffle-alt.jpg"], "image": "chocolate-truffle.jpg", "gallery": ["chocolate-truffle.jpg", "chocolate-truffle-alt.jpg"], "name": "Chocolate Truffle", "price": 650, "rating": 4.9, "reviews": 214,
     "category": "chocolate birthday", "tag": "Best Seller",
     "short": "Rich dark chocolate layers with silky truffle ganache.",
     "description": "Three layers of moist cocoa sponge, sandwiched with Belgian dark chocolate truffle and finished with a glossy ganache drip.",
     "weights": ["500 g", "1 kg", "2 kg"]},
    {"id": 2, "slug": "red-velvet", "image": "red-velvet.jpg", "gallery": ["red-velvet.jpg", "red-velvet-alt.jpg"], "image": "red-velvet.jpg", "gallery": ["red-velvet.jpg", "red-velvet-alt.jpg"], "name": "Red Velvet", "price": 750, "rating": 4.8, "reviews": 187,
     "category": "birthday anniversary wedding", "tag": "Fan Favourite",
     "short": "Velvety crimson sponge with cream-cheese frosting.",
     "description": "Soft buttermilk red velvet sponge layered with tangy cream-cheese frosting and finished with delicate crumbs.",
     "weights": ["500 g", "1 kg", "2 kg"]},
    {"id": 3, "slug": "strawberry-cake", "image": "strawberry-cake.jpg", "gallery": ["strawberry-cake.jpg", "strawberry-cake-alt.jpg"], "image": "strawberry-cake.jpg", "gallery": ["strawberry-cake.jpg", "strawberry-cake-alt.jpg"], "name": "Strawberry Cake", "price": 600, "rating": 4.7, "reviews": 156,
     "category": "fruit birthday anniversary", "tag": "Fresh",
     "short": "Light sponge, whipped cream and juicy strawberries.",
     "description": "Vanilla sponge soaked in strawberry syrup, filled with fresh whipped cream and topped with hand-picked strawberries.",
     "weights": ["500 g", "1 kg", "2 kg"]},
    {"id": 4, "slug": "vanilla-cake", "image": "vanilla-cake.jpg", "gallery": ["vanilla-cake.jpg", "vanilla-cake-alt.jpg"], "image": "vanilla-cake.jpg", "gallery": ["vanilla-cake.jpg", "vanilla-cake-alt.jpg"], "name": "Vanilla Cake", "price": 500, "rating": 4.6, "reviews": 132,
     "category": "birthday wedding", "tag": "Classic",
     "short": "Classic Madagascar vanilla, soft and buttery.",
     "description": "A timeless vanilla bean sponge with light buttercream, finished with festive sprinkles. Perfect for any celebration.",
     "weights": ["500 g", "1 kg", "2 kg"]},
    {"id": 5, "slug": "black-forest", "image": "black-forest.jpg", "gallery": ["black-forest.jpg"], "image": "black-forest.jpg", "gallery": ["black-forest.jpg"], "name": "Black Forest", "price": 650, "rating": 4.8, "reviews": 203,
     "category": "chocolate birthday", "tag": "Best Seller",
     "short": "Chocolate sponge, cherries and whipped cream.",
     "description": "Cocoa sponge layered with cherry compote and whipped cream, covered in chocolate shavings and glazed cherries.",
     "weights": ["500 g", "1 kg", "2 kg"]},
    {"id": 6, "slug": "blueberry-cake", "image": "blueberry-cake.jpg", "gallery": ["blueberry-cake.jpg"], "image": "blueberry-cake.jpg", "gallery": ["blueberry-cake.jpg"], "name": "Blueberry Cake", "price": 700, "rating": 4.7, "reviews": 98,
     "category": "fruit anniversary", "tag": "New",
     "short": "Blueberry compote folded into airy cream.",
     "description": "Soft sponge layered with tangy blueberry compote and mascarpone cream, crowned with plump blueberries.",
     "weights": ["500 g", "1 kg", "2 kg"]},
    {"id": 7, "slug": "pineapple-cake", "image": "pineapple-cake.jpg", "gallery": ["pineapple-cake.jpg"], "image": "pineapple-cake.jpg", "gallery": ["pineapple-cake.jpg"], "name": "Pineapple Cake", "price": 550, "rating": 4.5, "reviews": 121,
     "category": "fruit birthday", "tag": "Tropical",
     "short": "Tropical pineapple chunks in light vanilla cream.",
     "description": "Fluffy sponge with golden pineapple pieces and whipped cream, decorated with glazed pineapple rings and cherries.",
     "weights": ["500 g", "1 kg", "2 kg"]},
    {"id": 8, "slug": "butterscotch-cake", "image": "butterscotch-cake.jpg", "gallery": ["butterscotch-cake.jpg"], "image": "butterscotch-cake.jpg", "gallery": ["butterscotch-cake.jpg"], "name": "Butterscotch Cake", "price": 600, "rating": 4.8, "reviews": 176,
     "category": "birthday", "tag": "Crunchy",
     "short": "Caramel cream with crunchy praline.",
     "description": "Butterscotch sponge with caramel cream, caramel drizzle and crunchy roasted praline nuts.",
     "weights": ["500 g", "1 kg", "2 kg"]},
    {"id": 9, "slug": "oreo-chocolate-cake", "image": "oreo-chocolate-cake.jpg", "gallery": ["oreo-chocolate-cake.jpg"], "image": "oreo-chocolate-cake.jpg", "gallery": ["oreo-chocolate-cake.jpg"], "name": "Oreo Chocolate Cake", "price": 750, "rating": 4.9, "reviews": 245,
     "category": "chocolate birthday", "tag": "Kids' Pick",
     "short": "Cookies-and-cream over dark chocolate sponge.",
     "description": "Dark chocolate sponge layered with Oreo cream and crushed cookies, finished with whole Oreo crowns.",
     "weights": ["500 g", "1 kg", "2 kg"]},
    {"id": 10, "slug": "mango-cream-cake", "image": "mango-cream-cake.jpg", "gallery": ["mango-cream-cake.jpg"], "image": "mango-cream-cake.jpg", "gallery": ["mango-cream-cake.jpg"], "name": "Mango Cream Cake", "price": 650, "rating": 4.7, "reviews": 110,
     "category": "fruit birthday", "tag": "Seasonal",
     "short": "Alphonso mango pulp and silky cream.",
     "description": "Light sponge with Alphonso mango mousse and fresh mango cubes, glazed with mango gel.",
     "weights": ["500 g", "1 kg", "2 kg"]},
]

CATEGORIES = [
    {"key": "birthday", "label": "Birthday Cakes", "icon": "fa-cake-candles"},
    {"key": "anniversary", "label": "Anniversary Cakes", "icon": "fa-heart"},
    {"key": "wedding", "label": "Wedding Cakes", "icon": "fa-ring"},
    {"key": "chocolate", "label": "Chocolate Cakes", "icon": "fa-cookie-bite"},
    {"key": "fruit", "label": "Fruit Cakes", "icon": "fa-apple-whole"},
    {"key": "custom", "label": "Customized Cakes", "icon": "fa-pen-fancy"},
    {"key": "cupcakes", "label": "Cupcakes", "icon": "fa-mug-hot"},
    {"key": "hampers", "label": "Gift Hampers", "icon": "fa-gift"},
]

OFFERS = [
    {"title": "Birthday Combo", "text": "Any 1 kg cake + 6 cupcakes + candles.", "code": "BLISS10", "badge": "Save 10%"},
    {"title": "Couple's Treat", "text": "Two 500 g cakes of your choice with free heart topper.", "code": "LOVE15", "badge": "Save 15%"},
    {"title": "Festive Special", "text": "Free delivery on all orders above ₹999 this season.", "code": "FREESHIP", "badge": "Free Delivery"},
]

REVIEWS = [
    {"name": "Priya S.", "rating": 5, "text": "The Red Velvet was unbelievably soft. Everyone at the party asked where it came from!"},
    {"name": "Arun K.", "rating": 5, "text": "Ordered a custom anniversary cake. Looked exactly like the design and tasted even better."},
    {"name": "Meena R.", "rating": 4, "text": "Delivered on time and still fresh. The Chocolate Truffle is my family's new favourite."},
]

# Delivery rules shared with JS via the base template
DELIVERY = {"charge": 50, "free_above": 999}


def _order_product_schema(cursor):
    """Find the existing cake/product table and the columns needed for checkout."""
    cursor.execute(
        """
        SELECT TABLE_NAME, COLUMN_NAME
        FROM information_schema.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
        """
    )
    columns_by_table = {}
    for row in cursor.fetchall():
        if isinstance(row, dict):
            table_name = row["TABLE_NAME"]
            column_name = row["COLUMN_NAME"]
        else:
            table_name, column_name = row
        columns_by_table.setdefault(table_name, set()).add(column_name.lower())

    choices = (
        ("cakes", ("cake_id", "product_id", "id"), ("cake_name", "name", "product_name")),
        ("products", ("product_id", "id", "cake_id"), ("name", "product_name", "cake_name")),
    )
    for table, id_names, name_names in choices:
        columns = columns_by_table.get(table)
        if not columns:
            continue
        id_column = next((name for name in id_names if name in columns), None)
        name_column = next((name for name in name_names if name in columns), None)
        price_column = next((name for name in ("price", "unit_price") if name in columns), None)
        stock_column = next((name for name in ("stock_quantity", "stock", "quantity", "available_stock") if name in columns), None)
        availability_column = next((name for name in ("is_available", "available", "status") if name in columns), None)
        if id_column and name_column and price_column and stock_column:
            return table, id_column, name_column, price_column, stock_column, availability_column

    raise RuntimeError("MySQL needs a cakes/products table with id, name, price and stock columns")


def _valid_text(value, field, max_length):
    if not isinstance(value, str):
        raise ValueError(f"{field} is required.")
    value = value.strip()
    if not value or len(value) > max_length:
        raise ValueError(f"{field} is required and must be at most {max_length} characters.")
    return value


def get_product(slug):
    return next((p for p in PRODUCTS if p["slug"] == slug), None)


@app.context_processor
def inject_globals():
    """Make catalogue + delivery rules available to every template (and to cart.js)."""
    return {"all_products": PRODUCTS, "delivery_rules": DELIVERY, "categories": CATEGORIES}


# --------------------------------------------------------------------------
# Page routes
# --------------------------------------------------------------------------
@app.route("/")
def index():
    return render_template("index.html", products=PRODUCTS, offers=OFFERS, reviews=REVIEWS)


@app.route("/cakes")
def cakes():
    return render_template("cakes.html", products=PRODUCTS, active=request.args.get("category", "all"))


@app.route("/cakes/<slug>")
def cake_details(slug):
    product = get_product(slug)
    if not product:
        abort(404)
    related = [p for p in PRODUCTS if p["slug"] != slug][:4]
    return render_template("cake_details.html", product=product, related=related)


@app.route("/cart")
def cart():
    return render_template("cart.html")


@app.route("/checkout")
def checkout():
    return render_template("checkout.html")


@app.route("/about")
def about():
    return render_template("about.html")


@app.route("/offers")
def offers():
    return render_template("offers.html", offers=OFFERS)


@app.get("/admin/analytics")
def admin_analytics():
    if session.get("is_admin") is not True:
        return redirect(url_for("login"))

    csrf_token = session.setdefault("_csrf_token", secrets.token_urlsafe(32))
    connection = get_db_connection()
    if connection is None:
        return render_template(
            "admin_analytics.html", analytics_available=False,
            analytics_error="MySQL is unavailable.", summary=None, total_customers=0,
            daily_sales=[], chart_points="", best_sellers=[], order_statuses=[],
            payment_methods=[], payment_statuses=[], csrf_token=csrf_token,
        ), 503

    cursor = None
    try:
        cursor = connection.cursor(dictionary=True)
        cursor.execute("SELECT total_orders, total_sales, total_quantity, refreshed_at FROM analytics_overview WHERE snapshot_id = 1")
        summary = cursor.fetchone()
        cursor.execute("SELECT COUNT(*) AS total_customers FROM customers")
        total_customers = cursor.fetchone()["total_customers"]
        cursor.execute("SELECT sales_date, order_count, revenue, total_quantity FROM analytics_daily_sales ORDER BY sales_date DESC LIMIT 30")
        daily_sales = list(reversed(cursor.fetchall()))
        cursor.execute("SELECT cake_id, cake_name, quantity_sold, revenue, rank_position FROM analytics_best_selling_cakes ORDER BY rank_position LIMIT 10")
        best_sellers = cursor.fetchall()
        cursor.execute("SELECT status, order_count, revenue FROM analytics_order_status ORDER BY status")
        stored_order_statuses = cursor.fetchall()
        cursor.execute("SELECT method, order_count, revenue FROM analytics_payment_method ORDER BY method")
        stored_payment_methods = cursor.fetchall()
        cursor.execute("SELECT status, order_count, revenue FROM analytics_payment_status ORDER BY status")
        payment_statuses = cursor.fetchall()

        order_statuses = {
            label: {"status": label, "order_count": 0, "revenue": Decimal("0.00")}
            for label in ("Pending", "Confirmed", "Processing", "Delivered", "Cancelled", "Other")
        }
        order_status_map = {
            "pending": "Pending", "received": "Pending", "placed": "Pending",
            "confirmed": "Confirmed", "processing": "Processing", "baking": "Processing",
            "out for delivery": "Processing", "delivered": "Delivered",
            "cancelled": "Cancelled", "canceled": "Cancelled",
        }
        for row in stored_order_statuses:
            label = order_status_map.get(str(row["status"]).strip().casefold(), "Other")
            order_statuses[label]["order_count"] += row["order_count"]
            order_statuses[label]["revenue"] += row["revenue"]

        payment_methods = {
            label: {"method": label, "order_count": 0, "revenue": Decimal("0.00")}
            for label in ("Cash on Delivery", "UPI", "Card", "Other")
        }
        payment_method_map = {
            "cod": "Cash on Delivery", "cash on delivery": "Cash on Delivery",
            "upi": "UPI", "card": "Card",
        }
        for row in stored_payment_methods:
            label = payment_method_map.get(str(row["method"]).strip().casefold(), "Other")
            payment_methods[label]["order_count"] += row["order_count"]
            payment_methods[label]["revenue"] += row["revenue"]

        max_revenue = max((row["revenue"] for row in daily_sales), default=Decimal("0.00"))
        chart_points = []
        if daily_sales:
            for index, row in enumerate(daily_sales):
                x = 48 + (804 * index / max(len(daily_sales) - 1, 1))
                y = 192 - (144 * float(row["revenue"] / max_revenue)) if max_revenue else 192
                row["chart_x"] = round(x, 1)
                row["chart_y"] = round(y, 1)
                chart_points.append(f"{x:.1f},{y:.1f}")
        return render_template(
            "admin_analytics.html",
            analytics_available=summary is not None,
            analytics_error=None,
            summary=summary,
            total_customers=total_customers,
            daily_sales=daily_sales,
            chart_points=" ".join(chart_points),
            best_sellers=best_sellers,
            order_statuses=list(order_statuses.values()),
            payment_methods=list(payment_methods.values()),
            payment_statuses=payment_statuses,
            csrf_token=csrf_token,
        )
    except Exception:
        app.logger.exception("Admin analytics query failed")
        return render_template(
            "admin_analytics.html",
            analytics_available=False,
            analytics_error="Analytics tables are not ready. Apply the reporting migration and run the Airflow DAG.",
            summary=None,
            total_customers=0,
            daily_sales=[],
            chart_points="",
            best_sellers=[],
            order_statuses=[],
            payment_methods=[],
            payment_statuses=[],
            csrf_token=csrf_token,
        ), 503
    finally:
        if cursor:
            cursor.close()
        connection.close()


@app.post("/logout")
def logout():
    expected_token = session.get("_csrf_token", "")
    provided_token = request.form.get("csrf_token", "")
    if not expected_token or not hmac.compare_digest(expected_token, provided_token):
        abort(400)
    session.clear()
    return redirect(url_for("login"))


@app.route("/contact")
def contact():
    return render_template("contact.html")


@app.route("/login")
def login():
    return render_template("login.html")


@app.route("/register")
def register():
    return render_template("register.html")


@app.errorhandler(404)
def not_found(_e):
    return render_template("404.html"), 404


# --------------------------------------------------------------------------
# API endpoints - frontend forms POST JSON here
# --------------------------------------------------------------------------
@app.get("/api/products")
def api_products():
    return jsonify(PRODUCTS)


@app.post("/api/orders")
def api_create_order():
    data = request.get_json(silent=True) or {}
    if not isinstance(data, dict):
        return jsonify({"ok": False, "message": "A JSON order is required."}), 400

    customer = data.get("customer")
    delivery = data.get("delivery")
    items = data.get("items")
    if not isinstance(customer, dict) or not isinstance(delivery, dict):
        return jsonify({"ok": False, "message": "Customer and delivery details are required."}), 400
    if not isinstance(items, list) or not items or len(items) > 50:
        return jsonify({"ok": False, "message": "Add between 1 and 50 order items."}), 400

    try:
        customer_name = _valid_text(customer.get("name"), "Customer name", 120)
        email = _valid_text(customer.get("email"), "Email", 254).lower()
        if not re.fullmatch(r"[^\s@]+@[^\s@]+\.[^\s@]+", email):
            raise ValueError("Enter a valid email address.")
        phone = _valid_text(customer.get("phone"), "Phone", 32)
        address = _valid_text(customer.get("address"), "Delivery address", 500)
        delivery_date = _valid_text(delivery.get("date"), "Delivery date", 10)
        parsed_delivery_date = datetime.strptime(delivery_date, "%Y-%m-%d").date()
        if parsed_delivery_date < datetime.now(timezone.utc).date():
            raise ValueError("Delivery date cannot be in the past.")
        delivery_time = _valid_text(delivery.get("time"), "Delivery time", 40)
        instructions = delivery.get("instructions", "")
        if not isinstance(instructions, str) or len(instructions) > 300:
            raise ValueError("Special instructions must be at most 300 characters.")
        payment_method = data.get("payment_method")
        if payment_method not in {"cod", "upi", "card"}:
            raise ValueError("Choose a valid payment method.")

        normalized = []
        requested = {}
        for item in items:
            if not isinstance(item, dict):
                raise ValueError("Each order item must be an object.")
            product_id = item.get("product_id")
            quantity = item.get("quantity")
            if isinstance(product_id, bool) or not isinstance(product_id, int) or product_id <= 0:
                raise ValueError("Each item needs a valid product ID.")
            if isinstance(quantity, bool) or not isinstance(quantity, int) or not 1 <= quantity <= 10:
                raise ValueError("Item quantities must be whole numbers from 1 to 10.")
            weight = item.get("weight", "500 g")
            multipliers = {"500 g": 1, "1 kg": 2, "2 kg": 4}
            if weight not in multipliers:
                raise ValueError("Choose a valid cake size.")
            message = item.get("message", "")
            if not isinstance(message, str) or len(message) > 120:
                raise ValueError("Cake messages must be at most 120 characters.")
            requested[product_id] = requested.get(product_id, 0) + quantity
            normalized.append({"product_id": product_id, "quantity": quantity, "weight": weight,
                               "multiplier": multipliers[weight], "message": message.strip()})
    except (ValueError, TypeError) as exc:
        return jsonify({"ok": False, "message": str(exc)}), 400

    connection = get_db_connection()
    if connection is None:
        return jsonify({"ok": False, "message": "Database connection failed."}), 503

    cursor = None
    try:
        cursor = connection.cursor(dictionary=True)
        connection.start_transaction()
        table, id_col, name_col, price_col, stock_col, availability_col = _order_product_schema(cursor)
        identifiers = (table, id_col, name_col, price_col, stock_col, availability_col)
        if any(not re.fullmatch(r"[a-zA-Z_][a-zA-Z0-9_]*", name) for name in identifiers if name):
            raise RuntimeError("Invalid product schema identifier")
        availability_select = f"`{availability_col}` AS availability" if availability_col else "NULL AS availability"
        product_ids = list(requested)
        placeholders = ", ".join(["%s"] * len(product_ids))
        cursor.execute(
            f"SELECT `{id_col}` AS product_id, `{name_col}` AS name, `{price_col}` AS price, "
            f"`{stock_col}` AS stock, {availability_select} FROM `{table}` "
            f"WHERE `{id_col}` IN ({placeholders}) FOR UPDATE",
            tuple(product_ids),
        )
        products = {row["product_id"]: row for row in cursor.fetchall()}
        if len(products) != len(product_ids):
            raise ValueError("One or more selected cakes are unavailable.")

        order_items = []
        subtotal = Decimal("0.00")
        for item in normalized:
            product = products[item["product_id"]]
            available = product["availability"]
            if available is not None and str(available).lower() in {"0", "false", "no", "unavailable", "inactive", "disabled"}:
                raise ValueError(f"{product['name']} is currently unavailable.")
            if available is not None and str(available).lower() in {"1", "true", "yes", "available", "active", "enabled"}:
                pass
            elif available is not None and str(available).lower() not in {"0", "false", "no", "unavailable", "inactive", "disabled"}:
                raise ValueError(f"{product['name']} has an unsupported availability status.")
            stock = int(product["stock"] or 0)
            needed_stock = requested[item["product_id"]]
            if stock < needed_stock:
                raise ValueError(f"Insufficient stock for {product['name']}.")
            try:
                unit_price = Decimal(str(product["price"])) * item["multiplier"]
            except (InvalidOperation, TypeError):
                raise RuntimeError("A product has an invalid database price")
            if not unit_price.is_finite() or unit_price < 0:
                raise RuntimeError("A product has an invalid database price")
            line_total = unit_price * item["quantity"]
            subtotal += line_total
            order_items.append({
                "product_id": item["product_id"], "name": product["name"], "weight": item["weight"],
                "quantity": item["quantity"], "unit_price": str(unit_price.quantize(Decimal("0.01"))),
                "line_total": str(line_total.quantize(Decimal("0.01"))), "message": item["message"]
            })

        delivery_charge = Decimal(str(DELIVERY["charge"])) if subtotal and subtotal < DELIVERY["free_above"] else Decimal("0")
        total = subtotal + delivery_charge
        order_id = "BB" + uuid.uuid4().hex[:10].upper()
        created_at = datetime.now(timezone.utc).isoformat()
        order_event = {
            "event_type": "order.created", "order_id": order_id, "created_at": created_at,
            "customer_id": session.get("customer_id"),
            "customer": {"name": customer_name, "email": email, "phone": phone, "address": address},
            "delivery": {"date": delivery_date, "time": delivery_time, "instructions": instructions.strip()},
            "payment_method": payment_method, "items": order_items,
            "amounts": {"subtotal": str(subtotal.quantize(Decimal("0.01"))),
                        "delivery": str(delivery_charge.quantize(Decimal("0.01"))),
                        "total": str(total.quantize(Decimal("0.01"))), "currency": "INR"},
            "status": "Received"
        }

        # Wait for the broker acknowledgement while row locks prevent concurrent overselling.
        producer.send("cake_orders", key=order_id, value=order_event).get(timeout=10)
        for product_id, quantity in requested.items():
            cursor.execute(
                f"UPDATE `{table}` SET `{stock_col}` = `{stock_col}` - %s WHERE `{id_col}` = %s AND `{stock_col}` >= %s",
                (quantity, product_id, quantity),
            )
            if cursor.rowcount != 1:
                raise RuntimeError("Stock changed while the order was being processed")
        connection.commit()
        return jsonify({"ok": True, "order_id": order_id, "status": "Received", "amounts": order_event["amounts"]}), 201
    except ValueError as exc:
        connection.rollback()
        return jsonify({"ok": False, "message": str(exc)}), 400
    except Exception:
        connection.rollback()
        app.logger.exception("Order validation or Kafka publishing failed")
        return jsonify({"ok": False, "message": "Unable to process your order. Please try again."}), 503
    finally:
        if cursor:
            cursor.close()
        connection.close()


@app.get("/api/orders/<order_id>")
def api_order_status(order_id):
    # TODO: SELECT status FROM orders WHERE id=...
    return jsonify({"order_id": order_id, "status": "Baking"})


@app.post("/api/contact")
def api_contact():
    # TODO: store message / notify admin
    return jsonify({"ok": True}), 201


@app.post("/api/auth/login")
def api_login():
    data = request.get_json(silent=True) or {}
    if not isinstance(data, dict):
        return jsonify({"ok": False, "message": "Email and password are required."}), 400

    email = data.get("email", "").strip().casefold()
    password = data.get("password", "")

    if not email or not password:
        return jsonify({
            "ok": False,
            "message": "Email and password are required."
        }), 400

    connection = get_db_connection()

    if connection is None:
        return jsonify({
            "ok": False,
            "message": "Database connection failed."
        }), 500

    cursor = None

    try:
        cursor = connection.cursor(dictionary=True)

        cursor.execute(
            """
            SELECT customer_id, customer_name, email, password_hash
            FROM customers
            WHERE email = %s
            """,
            (email,)
        )

        customer = cursor.fetchone()

        if not customer or not check_password_hash(
            customer["password_hash"], password
        ):
            return jsonify({
                "ok": False,
                "message": "Invalid email or password."
            }), 401

        customer_email = customer["email"].strip().casefold()
        is_admin = customer_email in _configured_admin_emails()

        # Rotate the signed session payload after successful password verification,
        # then repopulate it before the frontend follows redirect_url.
        session.clear()
        session["customer_id"] = customer["customer_id"]
        session["customer_name"] = customer["customer_name"]
        session["customer_email"] = customer_email
        session["is_admin"] = is_admin
        session["_csrf_token"] = secrets.token_urlsafe(32)

        return jsonify({
            "ok": True,
            "message": "Login successful!",
            "redirect_url": url_for("admin_analytics" if is_admin else "index"),
        }), 200

    except Exception:
        app.logger.exception("Login failed")
        return jsonify({
            "ok": False,
            "message": "Something went wrong. Please try again."
        }), 500

    finally:
        if cursor:
            cursor.close()
        connection.close()


@app.post("/api/auth/register")
def api_register():
    data = request.get_json(silent=True) or {}

    name = data.get("name", "").strip()
    email = data.get("email", "").strip().lower()
    phone = data.get("phone", "").strip()
    password = data.get("password", "")

    if not name or not email or not phone or not password:
        return jsonify({
            "ok": False,
            "message": "All fields are required."
        }), 400

    if len(password) < 6:
        return jsonify({
            "ok": False,
            "message": "Password must contain at least 6 characters."
        }), 400

    password_hash = generate_password_hash(password)

    connection = get_db_connection()

    if connection is None:
        return jsonify({
            "ok": False,
            "message": "Database connection failed."
        }), 500

    cursor = None

    try:
        cursor = connection.cursor()

        query = """
            INSERT INTO customers
            (customer_name, email, phone, password_hash)
            VALUES (%s, %s, %s, %s)
        """

        cursor.execute(query, (name, email, phone, password_hash))
        connection.commit()

        return jsonify({
            "ok": True,
            "message": "Registration successful!"
        }), 201

    except IntegrityError:
        connection.rollback()
        return jsonify({
            "ok": False,
            "message": "This email is already registered."
        }), 409

    except Exception:
        connection.rollback()
        app.logger.exception("Registration failed")
        return jsonify({
            "ok": False,
            "message": "Registration failed. Please try again."
        }), 500

    finally:
        if cursor:
            cursor.close()
        connection.close()


if __name__ == "__main__":
    app.run(debug=os.environ.get("FLASK_DEBUG") == "1")
