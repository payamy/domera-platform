from .generator.generator import EventType


def event_models():
    fields = {
        EventType.PRODUCT_VIEWED: ", product_id, merchant_id",
        EventType.PRODUCT_ADDED_TO_CART: ", product_id, merchant_id",
        EventType.PAYMENT_ATTEMPTED: ", amount, payment_method",
        EventType.PAYMENT_COMPLETED: ", amount, payment_method",
        EventType.PAYMENT_FAILED: ", amount, payment_method, failure_reason",
        EventType.REFUND_CREATED: ", amount",
    }
    for kind in EventType:
        yield {
            "layer": "silver",
            "name": kind.value,
            "language": "sql",
            "inputs": {"events": "bronze.ecommerce_events"},
            "target_table": f"silver.{kind.value}",
            "code": (
                f"SELECT DISTINCT event_id, event_type, event_time, user_id, session_id, device_id"
                f"{fields.get(kind, '')}\nFROM events\nWHERE event_type = '{kind.value}'"
            ),
        }
