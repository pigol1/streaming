# Clickstream on PyFlink

Simulated clickstream JSON lines go into a folder. A Flink SQL job keeps only the top-level pages
`/home /product /cart /checkout` and prints add_to_cart / checkout counts, units and value per product
for every 1-minute tumbling window (event time, 5 s watermark delay).

```sh
uv sync                                          # Python 3.12 + apache-flink 2.3.0
export JAVA_HOME=/opt/homebrew/opt/openjdk@17
uv run clicks-gen --out data/events              # terminal A: ~20 events/s, a new file every 2 s
uv run clicks-job --in data/events               # terminal B: prints +I[window_start, window_end, product, type, events, units, value]
uv run pytest                                    # batch-mode check of the filter + window logic
```

Interactive SQL shell over the live stream (needs `brew install apache-flink`; run from the repo root):
```sh
$(brew --prefix apache-flink)/libexec/bin/sql-client.sh -i sql/init.sql
Flink SQL> SELECT event_type, COUNT(*) FROM clicks GROUP BY event_type;
```
Press `Ctrl+C` to cancel a running query, and type `QUIT;` to exit.

Options: `clicks-gen --rate 50 --batch-seconds 1 --count 1000`, `clicks-job --pages /product,/cart`.

Event schema (one per line):
`{"event_id","event_type":"page_view|click|add_to_cart|checkout","page","product_id","quantity","price","user_id","session_id","ts":"ISO-8601 Z"}`

Notes
- Files are written as `_events-*.tmp` and then renamed. Flink ignores files that start with `_`, so it never reads a half-written file.
- A window closes only after newer events push the watermark past it. Once the generator stops, the last window stays open.
- Delete `data/events` to start over. The job reads every file in the folder when it starts.
