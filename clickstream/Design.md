# PyFlink clickstream demo — add-to-cart & checkout per product, 1-min windows

## Context
Sample streaming app to try Flink from Python, run from the command line in
`/Users/pigol/Work/data/streaming` (currently empty). JSON click events are written to disk
by a generator, Flink watches the folder, keeps only events from allowlisted top-level pages,
and prints per-product add_to_cart / checkout aggregates every minute.

## Decisions (confirmed with you)
- Filter: **keep only** top-level pages `/home, /product, /cart, /checkout` (overridable via `--pages`).
- Aggregation: **tumbling 1-minute event-time windows**, grouped by **event_type + product_id**.
- Source: **generator writes JSON-lines files into a watched folder**; Flink filesystem source monitors it.
- Schema: includes **quantity + price**.
- API: **Table API / Flink SQL**. Sink: **console (print)**.

## My calls (correct any)
- Python **3.12** via `uv` (PyFlink doesn't support 3.15); Java **17** (`/opt/homebrew/opt/openjdk@17`) via `JAVA_HOME`.
- Latest `apache-flink` release that supports Python 3.12, running as a local embedded mini-cluster (no Docker or cluster install).
- Top-level page = first path segment: `/product/shoes/123` → `/product`.
- A `checkout` event is emitted **per line item** (carries product_id/qty/price), so it can be grouped by product.
- The generator also emits noise pages (`/search`, `/blog`, `/about`) and `page_view`/`click` events, so the filter has something to drop.
- Only `add_to_cart` and `checkout` are aggregated. The other event types are dropped after the page filter.
- Parallelism 1 plus a source idle-timeout, so watermarks keep advancing in a local demo.

## Event (one JSON object per line, `*.jsonl`)
```json
{"event_id":"uuid4","event_type":"page_view|click|add_to_cart|checkout",
 "page":"/product/shoes/123","product_id":"P123","quantity":2,"price":49.99,
 "user_id":"U42","session_id":"S9f2","ts":"2026-12-04T13:45:12.345Z"}
```
`product_id/quantity/price` are null on page_view/click for non-product pages.

## Files
```
clickstream/
  pyproject.toml      # deps: apache-flink; scripts: clicks-gen, clicks-job; requires-python ==3.12.*
  generator.py        # clicks-gen: writes events-<n>.jsonl batches into --out (default data/events)
  job.py              # clicks-job: Flink SQL pipeline
  test_job.py         # one check: run job SQL in batch mode on a fixed fixture, assert counts
  README.md           # 3 commands to run it
```
Same pattern as the sibling `data-sketches/pyproject.toml` (setuptools, `py-modules`, `[project.scripts]`).

### generator.py
- argparse: `--out`, `--rate` (events/sec, default 20), `--batch-seconds` (default 2), `--count` (optional stop).
- Simulates sessions: home → product view → maybe add_to_cart → maybe cart → maybe checkout, plus noise pages.
- Each batch is written to `_events-<n>.jsonl.tmp`, then renamed atomically to `events-<n>.jsonl`
  (Flink's file source skips files starting with `_` or `.`, so it never reads a half-written file).
- `ts` = now with small random lateness (0–3 s) so watermarks matter.

### job.py
- argparse: `--in` (default data/events), `--pages` (default `/home,/product,/cart,/checkout`).
- `TableEnvironment` in streaming mode; source DDL:
  - `connector=filesystem`, `format=json`, `source.monitor-interval=1s`, `json.ignore-parse-errors=true`
  - `ts TIMESTAMP_LTZ(3)` (ISO-8601 parsed via `json.timestamp-format.standard='ISO-8601'`), `WATERMARK FOR ts AS ts - INTERVAL '5' SECOND`
- Query (TVF window):
  ```sql
  SELECT window_start, window_end, product_id, event_type,
         COUNT(*) AS events, SUM(quantity) AS units, SUM(quantity*price) AS value
  FROM TABLE(TUMBLE(TABLE clicks, DESCRIPTOR(ts), INTERVAL '1' MINUTE))
  WHERE '/' || SPLIT_INDEX(page, '/', 1) IN (<pages>)
    AND event_type IN ('add_to_cart','checkout')
  GROUP BY window_start, window_end, product_id, event_type
  ```
- Sink: `print` connector, so each closed window's rows go to stdout.
- The SQL is built by one function `build_sql(path, pages, streaming)`, so the test can reuse it in batch mode.

### test_job.py
Write a small fixture of `.jsonl` lines (including a `/search` add_to_cart that must be dropped,
and events in two different minutes) to a temp dir, run the query in **batch** mode, collect the
results, and assert the per-window/product/type counts and sums.

## Verification
1. `uv sync` (Python 3.12), then `uv run pytest`, and the fixture test passes.
2. Terminal A: `uv run clicks-gen --out data/events`.
3. Terminal B: `JAVA_HOME=/opt/homebrew/opt/openjdk@17 uv run clicks-job --in data/events`.
   About 65 s after start, the first window's rows print (add_to_cart/checkout per product). No `/search`/`/blog` traffic appears.
4. Stop the generator. The last window closes only when newer data arrives, which is normal for event-time windows and will be noted in the README.

## Skipped (add when needed)
Kafka source, checkpointing/state backend, sliding windows, conversion-ratio column, file output sink.
