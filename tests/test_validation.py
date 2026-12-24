from datetime import timedelta

import pytest

from src.streaming.validation import validate_event


def test_valid_event_has_no_errors(make_event):
    assert validate_event(make_event()) == []


def test_an_event_read_long_after_it_was_fetched_is_accepted(make_event, now):
    # Fetched on time, then waited in Kafka while the consumer was down. The fixture's events are
    # from October 2026, so here they're read months later, and the answer must not depend on that.
    event = make_event(ingested_at=(now + timedelta(seconds=30)).isoformat())
    assert validate_event(event) == []
    assert validate_event(event) == validate_event(dict(event))  # same answer on every replay


def test_stale_data_from_coingecko_is_still_rejected(make_event, now):
    # CoinGecko's price was already 2 hours old when the producer fetched it
    fetched = now + timedelta(hours=2)
    assert validate_event(make_event(ingested_at=fetched.isoformat())) == ["event_time_too_old"]


def test_a_price_from_after_the_fetch_is_rejected(make_event, now):
    fetched = now - timedelta(minutes=5)
    assert validate_event(make_event(ingested_at=fetched.isoformat())) == ["event_time_in_future"]


@pytest.mark.parametrize(
    "overrides, expected",
    [
        ({"price": 0.0}, "price_not_positive"),
        ({"price": float("nan")}, "price_not_positive"),
        ({"price": 500.0}, "price_outside_24h_range"),
        ({"high_24h": 80.0}, "high_below_low"),
        ({"volume_24h_quote": -1.0}, "volume_negative"),
        ({"schema_version": 99}, "unsupported_schema_version"),
        ({"event_time": "2026-10-25T14:00:00+00:00"}, "event_time_in_future"),
        ({"event_time": "2026-10-25T09:00:00+00:00"}, "event_time_too_old"),
        ({"event_time": "yesterday"}, "event_time_unparseable"),
        ({"event_time": "2026-10-25T12:00:00"}, "event_time_not_utc"),
        ({"ingested_at": "yesterday"}, "ingested_at_unparseable"),
        ({"ingested_at": "2026-10-25T12:00:00"}, "ingested_at_not_utc"),
        ({"ingested_at": 1761393600}, "wrong_type:ingested_at"),
    ],
)
def test_bad_values_are_rejected(make_event, overrides, expected):
    assert expected in validate_event(make_event(**overrides))


def test_missing_and_wrong_type_fields(make_event):
    event = make_event()
    del event["price"]
    event["volume_24h_quote"] = "lots"
    errors = validate_event(event)
    assert "missing:price" in errors
    assert "wrong_type:volume_24h_quote" in errors


def test_bool_is_not_accepted_as_a_number(make_event):
    assert "wrong_type:price" in validate_event(make_event(price=True))


def test_non_object_is_rejected():
    assert validate_event([1, 2, 3]) == ["not_an_object"]
