import json
import logging
import os
from datetime import datetime

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.io.gcp.bigquery import WriteToBigQuery, BigQueryDisposition
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

PROJECT      = os.getenv("GCP_PROJECT")
SUBSCRIPTION = f"projects/{PROJECT}/subscriptions/{os.getenv('PUBSUB_SUBSCRIPTION')}"
BQ_TABLE     = f"{PROJECT}:{os.getenv('BQ_DATASET')}.{os.getenv('BQ_TABLE')}"
REGION       = os.getenv("GCP_REGION", "us-central1")

# --- transforms ---

class ParseOrderEvent(beam.DoFn):
    """Parse raw Pub/Sub JSON message into a dict."""

    def process(self, message):
        try:
            event = json.loads(message.decode("utf-8"))
            event["processed_at"] = datetime.utcnow().isoformat() + "Z"
            yield event
        except Exception as e:
            logger.error(f"Failed to parse message: {e} | raw: {message}")

class ValidateEvent(beam.DoFn):
    """Validate required fields — route valid/invalid to separate outputs."""

    VALID   = "valid"
    INVALID = "invalid"

    REQUIRED_FIELDS = [
        "event_id", "order_id", "customer_id", "event_timestamp"
    ]

    def process(self, event):
        missing = [f for f in self.REQUIRED_FIELDS if not event.get(f)]
        if missing:
            logger.warning(f"Invalid event missing fields {missing}: {event}")
            yield beam.pvalue.TaggedOutput(self.INVALID, event)
        else:
            yield beam.pvalue.TaggedOutput(self.VALID, event)

class EnrichEvent(beam.DoFn):
    """Add derived fields useful for analytics."""

    def process(self, event):
        # revenue tier — useful for segmentation in dashboard
        amount = event.get("total_amount", 0)
        if amount >= 1000:
            event["revenue_tier"] = "high"
        elif amount >= 300:
            event["revenue_tier"] = "medium"
        else:
            event["revenue_tier"] = "low"

        # normalize timestamp format for BigQuery
        ts = event.get("event_timestamp", "")
        event["event_timestamp"] = ts.replace("Z", "") \
            if ts.endswith("Z") else ts

        yield event

class LogEvent(beam.DoFn):
    """Log each processed event — useful for monitoring."""

    def process(self, event):
        logger.info(
            f"Processed | "
            f"{event.get('order_id')} | "
            f"{event.get('product_name')} | "
            f"R${event.get('total_amount')} | "
            f"{event.get('order_status')} | "
            f"tier={event.get('revenue_tier')}"
        )
        yield event

# BigQuery schema matching create_tables.py
BQ_SCHEMA = {
    "fields": [
        {"name": "event_id",        "type": "STRING",    "mode": "REQUIRED"},
        {"name": "order_id",        "type": "STRING",    "mode": "REQUIRED"},
        {"name": "customer_id",     "type": "STRING",    "mode": "REQUIRED"},
        {"name": "customer_name",   "type": "STRING",    "mode": "NULLABLE"},
        {"name": "customer_email",  "type": "STRING",    "mode": "NULLABLE"},
        {"name": "customer_state",  "type": "STRING",    "mode": "NULLABLE"},
        {"name": "customer_city",   "type": "STRING",    "mode": "NULLABLE"},
        {"name": "product_id",      "type": "STRING",    "mode": "NULLABLE"},
        {"name": "product_name",    "type": "STRING",    "mode": "NULLABLE"},
        {"name": "category",        "type": "STRING",    "mode": "NULLABLE"},
        {"name": "quantity",        "type": "INTEGER",   "mode": "NULLABLE"},
        {"name": "unit_price",      "type": "FLOAT",     "mode": "NULLABLE"},
        {"name": "total_amount",    "type": "FLOAT",     "mode": "NULLABLE"},
        {"name": "payment_type",    "type": "STRING",    "mode": "NULLABLE"},
        {"name": "order_status",    "type": "STRING",    "mode": "NULLABLE"},
        {"name": "is_delivered",    "type": "BOOLEAN",   "mode": "NULLABLE"},
        {"name": "event_timestamp", "type": "TIMESTAMP", "mode": "REQUIRED"},
        {"name": "processed_at",    "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "revenue_tier",    "type": "STRING",    "mode": "NULLABLE"},
    ]
}

def run():
    options = PipelineOptions()
    options.view_as(StandardOptions).streaming = True

    logger.info(f"Starting pipeline")
    logger.info(f"Subscription: {SUBSCRIPTION}")
    logger.info(f"BigQuery table: {BQ_TABLE}")

    with beam.Pipeline(options=options) as pipeline:

        # step 1 — read from Pub/Sub
        raw_messages = (
            pipeline
            | "Read from Pub/Sub" >> beam.io.ReadFromPubSub(
                subscription=SUBSCRIPTION
            )
        )

        # step 2 — parse JSON
        parsed = (
            raw_messages
            | "Parse JSON" >> beam.ParDo(ParseOrderEvent())
        )

        # step 3 — validate, split into valid/invalid
        validated = (
            parsed
            | "Validate" >> beam.ParDo(ValidateEvent()).with_outputs(
                ValidateEvent.VALID,
                ValidateEvent.INVALID
            )
        )

        # step 4 — enrich valid events
        enriched = (
            validated[ValidateEvent.VALID]
            | "Enrich"   >> beam.ParDo(EnrichEvent())
            | "Log"      >> beam.ParDo(LogEvent())
        )

        # step 5 — write to BigQuery
        (
            enriched
            | "Write to BigQuery" >> WriteToBigQuery(
                table=BQ_TABLE,
                schema=BQ_SCHEMA,
                write_disposition=BigQueryDisposition.WRITE_APPEND,
                create_disposition=BigQueryDisposition.CREATE_NEVER,
            )
        )

        # step 6 — log invalid events separately
        (
            validated[ValidateEvent.INVALID]
            | "Log invalid" >> beam.Map(
                lambda e: logger.warning(f"Invalid event dropped: {e}")
            )
        )

    logger.info("Pipeline finished.")

if __name__ == "__main__":
    run()