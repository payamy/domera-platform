"""Load demo PostgreSQL tables through the public Domera API."""

import argparse
import json
from time import monotonic, sleep
from urllib.parse import quote
from urllib.request import Request, urlopen

from .models import event_models


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8000")
    parser.add_argument("--profile", default="default")
    parser.add_argument("--catalog-only", action="store_true", help="Refresh only products and merchants.")
    args = parser.parse_args()

    def api(path, payload=None, method=None):
        data = json.dumps(payload).encode() if payload is not None else None
        request = Request(args.url.rstrip("/") + path, data=data, method=method,
                          headers={"Content-Type": "application/json"})
        with urlopen(request, timeout=30) as response:
            return json.load(response)

    def wait(run):
        deadline = monotonic() + 300
        while monotonic() < deadline:
            status = api(f"/api/runs/{run['id']}")
            if status["status"] == "succeeded":
                print(f"Built {status['target_table']}", flush=True)
                return
            if status["status"] == "failed":
                raise RuntimeError(f"{status['target_table']}: {status['error']}")
            sleep(1)
        raise TimeoutError(f"Run {run['id']} is still active.")

    existing = {model["target_table"] for model in api("/api/models")}

    def queue(model):
        target = model["target_table"]
        if target not in existing:
            api("/api/models", model)
        return api(f"/api/models/{quote(target, safe='')}/runs", method="POST")

    for table in ("products", "merchants"):
        wait(api("/api/runs", {
            "source_profile": args.profile, "source_schema": "ecommerce_catalog",
            "source_table": table, "target_table": f"bronze.{table}",
        }))
    if args.catalog_only:
        return

    wait(api("/api/runs", {
        "source_profile": args.profile, "source_schema": "public",
        "source_table": "ecommerce_events", "target_table": "bronze.ecommerce_events",
    }))
    for run in [queue(model) for model in event_models()]:
        wait(run)
    wait(queue({
        "layer": "gold", "name": "daily_payment_report", "language": "sql",
        "target_table": "gold.daily_payment_report",
        "inputs": {
            "completed": "silver.payment_completed",
            "failed": "silver.payment_failed",
            "refunds": "silver.refund_created",
        },
        "code": """
            WITH payment_events AS (
                SELECT TO_DATE(event_time) AS event_date, event_type, amount FROM completed
                UNION ALL
                SELECT TO_DATE(event_time), event_type, amount FROM failed
                UNION ALL
                SELECT TO_DATE(event_time), event_type, amount FROM refunds
            )
            SELECT event_date,
                   SUM(CASE WHEN event_type = 'payment_completed' THEN 1 ELSE 0 END) AS completed_count,
                   SUM(CASE WHEN event_type = 'payment_failed' THEN 1 ELSE 0 END) AS failed_count,
                   SUM(CASE WHEN event_type = 'refund_created' THEN 1 ELSE 0 END) AS refund_count,
                   SUM(CASE WHEN event_type = 'payment_completed' THEN amount ELSE 0 END) AS completed_amount,
                   SUM(CASE WHEN event_type = 'refund_created' THEN amount ELSE 0 END) AS refunded_amount
            FROM payment_events
            GROUP BY event_date
        """,
    }))


if __name__ == "__main__":
    main()
