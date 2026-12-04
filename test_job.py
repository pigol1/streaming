import json

from job import DEFAULT_PAGES, agg_query, make_env


def ev(event_type, page, ts, product_id="P1", quantity=1, price=10.0):
    return {"event_id": "x", "event_type": event_type, "page": page, "product_id": product_id,
            "quantity": quantity, "price": price, "user_id": "U1", "session_id": "S1", "ts": ts}


def test_filter_and_tumbling_window(tmp_path):
    events = [
        ev("add_to_cart", "/product/shoes/P1", "2026-12-04T10:00:05.000Z", quantity=2),
        ev("add_to_cart", "/product/bags/P1", "2026-12-04T10:00:50.000Z"),
        ev("add_to_cart", "/search?q=sale", "2026-12-04T10:00:10.000Z"),  # dropped: page not allowed
        ev("page_view", "/product/shoes/P1", "2026-12-04T10:00:20.000Z"),  # dropped: event type
        ev("checkout", "/checkout/confirm", "2026-12-04T10:00:30.000Z", quantity=3),
        ev("checkout", "/checkout/confirm", "2026-12-04T10:01:05.000Z"),  # next window
    ]
    (tmp_path / "events.jsonl").write_text("\n".join(json.dumps(e) for e in events) + "\nnot json\n")

    t_env = make_env(str(tmp_path), streaming=False)
    with t_env.execute_sql(agg_query(DEFAULT_PAGES.split(","))).collect() as rows:
        got = {(str(r[0]), r[3]): (r[4], r[5], r[6]) for r in rows}

    assert got == {
        ("2026-12-04 10:00:00", "add_to_cart"): (2, 3, 30.0),
        ("2026-12-04 10:00:00", "checkout"): (1, 3, 30.0),
        ("2026-12-04 10:01:00", "checkout"): (1, 1, 10.0),
    }
