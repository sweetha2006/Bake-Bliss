# Bake & Bliss

Bake & Bliss is a Flask cake shop with a real-time Kafka order pipeline, MySQL persistence, and scheduled Airflow sales analytics.

## Architecture

```mermaid
flowchart LR
    C[Customer checkout] --> F[Flask API]
    F -->|order.created JSON, wait for ack| K[(Kafka: cake_orders)]
    K -->|bake-bliss-mysql-consumer| W[Python consumer]
    W -->|transaction, idempotent order_ref| M[(MySQL: bake_bliss)]
    W --> J[orders.jsonl]
    M --> A[Airflow daily analytics DAG]
    A --> R[CSV sales report]
    A --> T[(MySQL reporting tables)]
    T --> D[Admin analytics dashboard]
```

Kafka handles real-time order delivery. `order_consumer.py` persists each event to MySQL and `orders.jsonl`. Airflow runs on a daily schedule to extract persisted MySQL orders, validate and aggregate them, write CSV, and refresh reporting tables. The Flask admin dashboard reads those reporting tables. Airflow does not run a Kafka consumer.

## Technology

- Python 3.14, Flask 3.1
- Apache Kafka 4.4 in KRaft mode, `kafka-python` 3.0.13
- MySQL and `mysql-connector-python`
- Apache Airflow 3.4 (separate `airflow_venv`)
- Jinja templates, HTML, CSS and JavaScript

## Ubuntu / WSL setup

Run commands from the project root:

```bash
cd /mnt/d/bake_bliss
```

### 1. Python and configuration

Create/activate the Flask environment and install application dependencies:

```bash
python3 -m venv venv
source venv/bin/activate
python -m pip install -r requirements.txt
cp .env.example .env
```

Edit `.env` with local MySQL settings. Generate a Flask secret with:

```bash
python -c 'import secrets; print(secrets.token_hex(32))'
```

Put the generated value in `FLASK_SECRET_KEY`. Set `ADMIN_EMAILS` to the comma-separated email addresses of registered accounts allowed to view `/admin/analytics`, for example `ADMIN_EMAILS=admin@example.com,owner@example.com`. If `.env` has no `ADMIN_EMAILS` line, add it; do not replace the existing database credentials or Flask secret. Never commit `.env`.

### 2. MySQL

Create the database and load the clean-install schema:

```bash
mysql -u YOUR_MYSQL_USER -p < database/schema.sql
```

The schema creates `customers`, `cakes`, `orders`, `order_items`, and the Airflow analytics tables. `customers.password_hash` is required for registered customers; guest checkouts are stored on `orders` with a nullable `customer_id` and customer snapshot fields. The consumer never creates guest accounts or passwords.

For an existing database that has the original project schema, apply each migration once, in order:

```bash
mysql -h localhost -u YOUR_MYSQL_USER -p bake_bliss < database/migrations/001_order_consumer_guest_dedup.sql
mysql -h localhost -u YOUR_MYSQL_USER -p bake_bliss < database/migrations/002_sales_analytics.sql
mysql -h localhost -u YOUR_MYSQL_USER -p bake_bliss < database/migrations/003_payment_method_analytics.sql
```

Migration 001 adds the unique Kafka `order_ref`, supports guest orders, and preserves delivery and cake customization fields. Migration 002 creates the core reporting tables; migration 003 adds payment-method aggregates for COD, UPI and card. The current development database has these migrations applied.

### 3. Kafka (KRaft, no ZooKeeper)

Kafka binaries and data are intentionally excluded from Git. Install Kafka 4.4.0 locally and unpack its distribution as `./kafka`. For a **brand-new empty cluster only**, format storage once:

```bash
KAFKA_CLUSTER_ID="$(./kafka/bin/kafka-storage.sh random-uuid)"
./kafka/bin/kafka-storage.sh format --standalone -t "$KAFKA_CLUSTER_ID" -c ./kafka/config/server.properties
```

Do not format an existing Kafka data directory. Start the KRaft broker in its own terminal:

```bash
cd /mnt/d/bake_bliss
./kafka/bin/kafka-server-start.sh ./kafka/config/server.properties
```

Create the topic on a fresh cluster only if it does not already exist:

```bash
./kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic cake_orders --partitions 3 --replication-factor 1
```

### 4. Flask website and producer

With MySQL and Kafka running:

```bash
cd /mnt/d/bake_bliss
source venv/bin/activate
python app.py
```

Open `http://127.0.0.1:5000/checkout`. Flask validates the order, reads authoritative cake prices/stock from MySQL, creates the order reference and timestamp, publishes to `cake_orders`, waits for Kafka acknowledgement, then updates stock. The successful response is returned only after Kafka and the MySQL stock transaction succeed.

### 5. Kafka consumer

In another terminal:

```bash
cd /mnt/d/bake_bliss
source venv/bin/activate
python order_consumer.py
```

The consumer group is `bake-bliss-mysql-consumer`. It validates each JSON event, inserts the order and item rows in one transaction, appends one JSON object per line to `orders.jsonl`, then commits that Kafka message offset. A unique `orders.order_ref` and a JSONL check make redelivery safe. Invalid or unrelated messages are logged and skipped without stopping the consumer. Database or file failures are retried from the last committed offset.

To inspect the topic in a separate terminal:

```bash
./kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic cake_orders --from-beginning
```

For a broker-only connectivity check that does not create an order:

```bash
source venv/bin/activate
python kafka_producer_test.py
```

### 6. Airflow analytics

Airflow is a separate environment. Install the database connector dependency there, then run the Airflow 3 services:

```bash
cd /mnt/d/bake_bliss
export AIRFLOW_HOME=/mnt/d/bake_bliss/airflow
source airflow_venv/bin/activate
python -m pip install -r airflow/requirements.txt
airflow db migrate
```

Start the scheduler and API server in separate terminals (set `AIRFLOW_HOME` and activate `airflow_venv` in each):

```bash
airflow scheduler
```

```bash
airflow api-server
```

The DAG ID remains `bake_bliss_first_dag` and runs daily at 02:00 UTC. To execute a manual local test run:

```bash
airflow dags test bake_bliss_first_dag 2026-12-13
```

Tasks are `extract_orders` → `validate_orders` → `transform_sales` → (`generate_report` and `load_analytics`). Bad database records are written to `reports/rejected/`; valid runs create `reports/sales_report_*.csv` and refresh MySQL reporting tables. Extracts and generated reports are ignored by Git because they can contain order data.

### 7. Admin analytics

Register a user whose email is listed in `ADMIN_EMAILS`, then log in. The login API sends administrators to `/admin/analytics` and normal customers to `/`. The dashboard shows MySQL-backed total orders, total charged sales, quantity sold, customer count, daily sales, best-selling cakes, order status, payment method and payment status. Run the Airflow DAG at least once to create the analytics snapshot.

## Order event example

The Flask producer sends this shape to `cake_orders` (prices and totals are calculated server-side):

```json
{
  "event_type": "order.created",
  "order_id": "BB0123456789",
  "created_at": "2026-12-13T08:30:00+00:00",
  "customer_id": null,
  "customer": {
    "name": "Asha Kumar",
    "email": "asha@example.com",
    "phone": "9876543210",
    "address": "12 Sample Road, Erode"
  },
  "delivery": {
    "date": "2026-12-14",
    "time": "09:00 AM - 12:00 PM",
    "instructions": "Write Happy Birthday"
  },
  "payment_method": "cod",
  "items": [
    {
      "product_id": 1,
      "name": "Chocolate Truffle",
      "weight": "500 g",
      "quantity": 2,
      "unit_price": "650.00",
      "line_total": "1300.00",
      "message": "Happy Birthday"
    }
  ],
  "amounts": {
    "subtotal": "1300.00",
    "delivery": "0.00",
    "total": "1300.00",
    "currency": "INR"
  },
  "status": "Received"
}
```

## Database tables

- `customers`: registered users and password hashes only.
- `cakes`: authoritative product names, base prices and stock.
- `orders`: integer database key, unique `order_ref`, optional registered `customer_id`, customer/delivery snapshots, totals and statuses.
- `order_items`: cake foreign key and price/quantity/item-total snapshots, plus weight and cake message.
- `analytics_overview`, `analytics_daily_sales`, `analytics_best_selling_cakes`, `analytics_payment_status`, `analytics_payment_method`, `analytics_order_status`: scheduled aggregate snapshots used by the dashboard.

Reported sales use `orders.total_amount`: the amount charged after delivery and discounts. Cake revenue in the best-seller table uses item totals and excludes delivery.

## Google Sheets

CSV reporting is enabled. No Google service-account credential, Airflow Google connection, or Sheets client library is configured in this workspace, so the DAG does not attempt a Sheets export. To add it later, configure a Google service-account credential outside the repository and an Airflow connection, then export the generated report from that credential-backed connection.

## Tests and checks

```bash
source venv/bin/activate
python -m py_compile app.py order_consumer.py database/db_connection.py
node --check static/js/checkout.js
```

With Airflow configured, run `airflow dags test bake_bliss_first_dag YYYY-MM-DD`. The consumer can be verified by checking that the same `order_ref` has one `orders` row, its matching `order_items`, one JSONL line, and one Kafka offset commit.

## Screenshots

Add screenshots of the storefront, checkout success, Airflow DAG run and admin analytics page under `docs/screenshots/`. No screenshots are included yet.

## GitHub privacy

`.gitignore` excludes `.env`, virtual environments, Airflow metadata/config/logs, generated Airflow credentials, Kafka binaries/data/logs, `orders.jsonl`, generated reports, and local backups. Review `git status` and inspect every staged file before committing. Do not commit real customer/order data or credentials.
