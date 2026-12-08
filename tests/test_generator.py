import json

from generator.events import EVENT_TYPES, stream, to_json


def test_same_seed_gives_same_events():
    a = [to_json(e) for e in stream(50, seed=7)]
    b = [to_json(e) for e in stream(50, seed=7)]
    assert a == b


def test_different_seed_differs():
    assert [to_json(e) for e in stream(20, seed=1)] != [to_json(e) for e in stream(20, seed=2)]


def test_event_shape_and_ranges():
    for e in stream(500, seed=3, n_accounts=10):
        assert e["type"] in EVENT_TYPES
        assert 1 <= e["account_id"] <= 10
        assert e["amount"] > 0
        assert set(e["props"]) == {"channel", "merchant_category"}
        json.loads(to_json(e))  # serialisable


def test_event_ids_unique_and_time_moves_forward():
    events = list(stream(1000, seed=5))
    assert len({e["event_id"] for e in events}) == 1000
    stamps = [e["ts"] for e in events]
    assert stamps == sorted(stamps)
