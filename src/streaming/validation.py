import math
from datetime import datetime, timedelta

SUPPORTED_SCHEMA_VERSIONS = {1}
# Both are measured from ingested_at (when the producer fetched the price), not from now, so an
# event that only waited in Kafka is accepted and every replay gives the same answer
MAX_FUTURE_SKEW = timedelta(seconds=60)
MAX_EVENT_AGE = timedelta(hours=1)
PRICE_RANGE_TOLERANCE = 0.01  # 1%

REQUIRED_FIELDS = {
    "schema_version": int,
    "event_id": str,
    "exchange": str,
    "pair": str,
    "base_asset": str,
    "price": (int, float),
    "high_24h": (int, float),
    "low_24h": (int, float),
    "open_24h": (int, float),
    "volume_24h_quote": (int, float),
    "event_time": str,
    "ingested_at": str,
}


def parse_utc(event, field, errors):
    """The field as a time zone-aware datetime, or None after adding the problem to errors."""
    try:
        value = datetime.fromisoformat(event[field])
    except ValueError:
        errors.append(f"{field}_unparseable")
        return None
    if value.tzinfo is None:
        errors.append(f"{field}_not_utc")
        return None
    return value


def validate_event(event):
    """Return a list of problems. An empty list means the event is valid."""
    if not isinstance(event, dict):
        return ["not_an_object"]

    errors = []

    for field, expected_type in REQUIRED_FIELDS.items():
        if field not in event or event[field] is None:
            errors.append(f"missing:{field}")
        elif isinstance(event[field], bool) or not isinstance(event[field], expected_type):
            errors.append(f"wrong_type:{field}")

    if errors:
        return errors  # the checks below need the fields to exist and have the right type

    if event["schema_version"] not in SUPPORTED_SCHEMA_VERSIONS:
        errors.append("unsupported_schema_version")

    price = event["price"]
    if not math.isfinite(price) or price <= 0:
        errors.append("price_not_positive")

    if not math.isfinite(event["volume_24h_quote"]) or event["volume_24h_quote"] < 0:
        errors.append("volume_negative")

    low, high = event["low_24h"], event["high_24h"]
    if high < low:
        errors.append("high_below_low")
    elif price > 0 and not (low * (1 - PRICE_RANGE_TOLERANCE) <= price <= high * (1 + PRICE_RANGE_TOLERANCE)):
        errors.append("price_outside_24h_range")

    event_time = parse_utc(event, "event_time", errors)
    ingested_at = parse_utc(event, "ingested_at", errors)
    if event_time and ingested_at:
        if event_time > ingested_at + MAX_FUTURE_SKEW:
            errors.append("event_time_in_future")
        elif event_time < ingested_at - MAX_EVENT_AGE:
            errors.append("event_time_too_old")

    return errors
