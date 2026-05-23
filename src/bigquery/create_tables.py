import os
import logging
from google.cloud import bigquery
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

PROJECT    = os.getenv("GCP_PROJECT")
DATASET    = os.getenv("BQ_DATASET")
TABLE      = os.getenv("BQ_TABLE")

def create_orders_table():
    client     = bigquery.Client(project=PROJECT)
    table_ref  = f"{PROJECT}.{DATASET}.{TABLE}"

    schema = [
        bigquery.SchemaField("event_id",         "STRING",    mode="REQUIRED"),
        bigquery.SchemaField("order_id",          "STRING",    mode="REQUIRED"),
        bigquery.SchemaField("customer_id",       "STRING",    mode="REQUIRED"),
        bigquery.SchemaField("customer_name",     "STRING",    mode="NULLABLE"),
        bigquery.SchemaField("customer_email",    "STRING",    mode="NULLABLE"),
        bigquery.SchemaField("customer_state",    "STRING",    mode="NULLABLE"),
        bigquery.SchemaField("customer_city",     "STRING",    mode="NULLABLE"),
        bigquery.SchemaField("product_id",        "STRING",    mode="NULLABLE"),
        bigquery.SchemaField("product_name",      "STRING",    mode="NULLABLE"),
        bigquery.SchemaField("category",          "STRING",    mode="NULLABLE"),
        bigquery.SchemaField("quantity",          "INTEGER",   mode="NULLABLE"),
        bigquery.SchemaField("unit_price",        "FLOAT",     mode="NULLABLE"),
        bigquery.SchemaField("total_amount",      "FLOAT",     mode="NULLABLE"),
        bigquery.SchemaField("payment_type",      "STRING",    mode="NULLABLE"),
        bigquery.SchemaField("order_status",      "STRING",    mode="NULLABLE"),
        bigquery.SchemaField("is_delivered",      "BOOLEAN",   mode="NULLABLE"),
        bigquery.SchemaField("event_timestamp",   "TIMESTAMP", mode="REQUIRED"),
        bigquery.SchemaField("processed_at",      "TIMESTAMP", mode="NULLABLE"),
        bigquery.SchemaField("revenue_tier",      "STRING",    mode="NULLABLE")
    ]

    table = bigquery.Table(table_ref, schema=schema)

    # partitioned by day on event_timestamp — critical for query performance
    table.time_partitioning = bigquery.TimePartitioning(
        type_=bigquery.TimePartitioningType.DAY,
        field="event_timestamp",
    )

    # clustered by category and order_status — speeds up filtered queries
    table.clustering_fields = ["category", "order_status"]

    try:
        table = client.create_table(table)
        logger.info(f"Created table: {table_ref}")
        logger.info(f"Partitioned by: event_timestamp (DAY)")
        logger.info(f"Clustered by: category, order_status")
    except Exception as e:
        if "Already Exists" in str(e):
            logger.info(f"Table already exists: {table_ref}")
        else:
            logger.error(f"Failed to create table: {e}")

if __name__ == "__main__":
    create_orders_table()