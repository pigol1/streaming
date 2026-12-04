"""Write simulated clickstream events as JSON-lines files into a folder Flink watches."""
import argparse
import json
import math
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

PRODUCTS = {f"P{i}": round(random.uniform(5, 200), 2) for i in range(100, 110)}
CATEGORIES = ["shoes", "shirts", "bags", "watches"]
NOISE_PAGES = ["/search?q=sale", "/blog/how-to-style", "/about", "/help/returns"]


def event(event_type, page, session, product_id=None, quantity=None):
    lateness = timedelta(seconds=random.uniform(0, 3))  # out-of-order arrival
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "page": page,
        "product_id": product_id,
        "quantity": quantity,
        "price": PRODUCTS[product_id] if product_id else None,
        "user_id": session["user_id"],
        "session_id": session["session_id"],
        "ts": (datetime.now(timezone.utc) - lateness).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
    }


def session_events():
    """One user session: home -> product -> maybe cart -> maybe checkout, with noise pages mixed in."""
    s = {"user_id": f"U{random.randint(1, 500)}", "session_id": uuid.uuid4().hex[:8]}
    out = [event("page_view", "/home", s)]
    if random.random() < 0.4:
        out.append(event("page_view", random.choice(NOISE_PAGES), s))
        # add_to_cart from a noise page: the page filter must drop this
        if random.random() < 0.3:
            out.append(event("add_to_cart", "/search?q=sale", s, random.choice(list(PRODUCTS)), 1))
    cart = []
    for pid in random.sample(list(PRODUCTS), random.randint(1, 3)):
        page = f"/product/{random.choice(CATEGORIES)}/{pid}"
        out.append(event("page_view", page, s, pid))
        out.append(event("click", page, s, pid))
        if random.random() < 0.5:
            qty = random.randint(1, 3)
            cart.append((pid, qty))
            out.append(event("add_to_cart", page, s, pid, qty))
    if cart:
        out.append(event("page_view", "/cart", s))
        if random.random() < 0.6:
            for pid, qty in cart:  # one checkout event per line item
                out.append(event("checkout", "/checkout/confirm", s, pid, qty))
    return out


def positive(x):
    v = float(x)
    if not (math.isfinite(v) and v > 0):
        raise argparse.ArgumentTypeError(f"must be a positive finite number, got {x}")
    return v


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out", default="data/events")
    p.add_argument("--rate", type=positive, default=20, help="approx events per second")
    p.add_argument("--batch-seconds", type=positive, default=2)
    p.add_argument("--count", type=int, help="stop after this many events")
    a = p.parse_args(argv)
    if a.count is not None and a.count <= 0:
        p.error("--count must be positive")

    os.makedirs(a.out, exist_ok=True)
    written, n = 0, 0
    while a.count is None or written < a.count:
        batch = []
        while len(batch) < a.rate * a.batch_seconds:
            batch.extend(session_events())
        if a.count is not None:
            batch = batch[: a.count - written]
        tmp = os.path.join(a.out, f"_events-{n}.jsonl.tmp")  # leading "_" = ignored by Flink
        with open(tmp, "w") as f:
            f.writelines(json.dumps(e) + "\n" for e in batch)
        os.rename(tmp, os.path.join(a.out, f"events-{time.time_ns()}-{n}.jsonl"))  # atomic publish
        written += len(batch)
        n += 1
        print(f"wrote {len(batch)} events (total {written})", flush=True)
        time.sleep(a.batch_seconds)


if __name__ == "__main__":
    main()
