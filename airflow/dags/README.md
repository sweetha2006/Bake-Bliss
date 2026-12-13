# Bake & Bliss Airflow DAG

`bake_bliss_first_dag.py` is an Airflow 3 TaskFlow DAG scheduled daily at 02:00 UTC. It extracts orders from the shared MySQL database, quarantines invalid records, calculates sales metrics, writes a CSV under `reports/`, and refreshes the dashboard reporting tables.

The DAG uses the project's dotenv-aware `database.db_connection.get_db_connection()` helper. Credentials come from the ignored project `.env`; do not put secrets in this directory. Install Airflow-only DB dependencies with:

```bash
source airflow_venv/bin/activate
python -m pip install -r airflow/requirements.txt
```

Kafka consumption is handled by the separate top-level `order_consumer.py`; the DAG does not consume Kafka.
