# Hacker News Ask HN Collector

A small, reliable asynchronous collector for Ask HN stories using the official Hacker News Firebase API, HTTPX, Pydantic, and SQLite.

## What the collector does

The collector discovers a bounded number of Ask HN story IDs, fetches each item concurrently using a reusable `httpx.AsyncClient`, validates the response structure with Pydantic while preserving extra fields, and stores the original raw JSON payload in a local SQLite database. At the end of each run, it outputs a structured summary of discovered, stored, skipped, unavailable, and failed items.

## How the Hacker News API works

The official Hacker News Firebase API exposes read-only JSON endpoints under `https://hacker-news.firebaseio.com/v0/`:

- **Story discovery (`askstories.json`)**: Returns a JSON array of integer story IDs ordered by Ask HN ranking.
- **Item retrieval (`item/{id}.json`)**: Returns a JSON object for a single item (story, comment, job, poll, etc.), or `null` if the item does not exist. Items may also be marked `deleted: true` or `dead: true`.

### Story discovery vs. item retrieval

Story discovery only returns a list of IDs—not titles, authors, or text. To inspect a story's content, the collector must perform a second phase of individual `item/{id}.json` requests bounded by a concurrency limit (`asyncio.Semaphore`).

## Data flow

1. **Discovery**: `HNCollector` requests `askstories.json` and slices the list to `max_stories`.
2. **Deduplication check**: Before fetching an item, it checks SQLite for `(source, item_id)`. If already present, the item is counted under `existing_skipped` and not re-fetched.
3. **Item fetch**: For new IDs, `HNCollector` fetches `item/{id}.json` using the shared `httpx.AsyncClient` with configured timeouts and bounded concurrency.
4. **Validation & classification**:
   - `null` responses are stored with `status="temporarily_unavailable"` and counted in `unavailable_items`; they are retried on subsequent runs and upgraded if the item later appears.
   - Items with `deleted=True` or `dead=True` are stored with `status="deleted"` or `status="dead"` and counted in `unavailable_items`; they are skipped on future runs.
   - Non-dict payloads, invalid `HNItem` schemas (including non-strict-int IDs), or mismatched `item.id != requested_id` are counted under `validation_failures` and not stored.
   - Valid items are stored with `status="collected"` and their original raw JSON text preserved verbatim.
5. **Summary**: Returns a `CollectionSummary` with:
   - `ids_discovered`: Number of Ask HN IDs returned by discovery (capped at `max_stories`).
   - `items_attempted`: Number of discovered items processed by the collector.
   - `items_stored`: Number of items newly stored (or upgraded from `temporarily_unavailable`) with `status="collected"`.
   - `existing_skipped`: Number of items skipped because they already exist with `collected`, `deleted`, or `dead` status.
   - `unavailable_items`: Number of items that returned `null`, `deleted=True`, or `dead=True`.
   - `validation_failures`: Number of items that failed schema validation, strict ID checks, or source-identity checks.
   - `request_failures`: Number of discovery or item requests that failed due to network/timeout/HTTP errors or invalid JSON.

## Deduplication

Deduplication is enforced at the database level with `UNIQUE(source, item_id)` in the `raw_items` table and `INSERT OR IGNORE` in `SQLiteStorage.save_item()`. Repeated runs will not create duplicate rows and will not silently overwrite the original raw payload.

### Collection Run Counter Semantics (`collection_runs`)

- `discovered_count`: Unique story IDs returned by discovery (capped at `max_stories`).
- `attempted_count`: Unique items processed by the collector (never double-counting retries).
- `fetched_count`: Items that received a valid HTTP response (`collected` or `unavailable`).
- `new_snapshots_count`: New `source_snapshots` rows created.
- `unchanged_count`: `collected` items whose `content_hash` matched the latest snapshot.
- `skipped_count`: Items skipped before fetching because they are in a terminal state (`deleted`/`dead`).
- `failed_count`: Total terminal failure events (item-level failures after retries, plus `1` for a discovery failure, fatal run-level exception, or cancellation).

### Durable Checkpoints and Resuming Interrupted Runs

- **Checkpoints (`collection_run_items`)**: After story discovery, all unique discovered IDs are persisted as `pending` checkpoints before item processing begins. Each item transitions `pending` → `in_progress` (with a persisted `active_attempt_id`) → `succeeded`, `skipped`, or `failed`.
- **Why `active_attempt_id` is reused**: If a process crashes after committing an observation but before marking the checkpoint `succeeded`, resuming reuses the same `active_attempt_id` so `source_observations` idempotency prevents duplicate observations or snapshots.
- **Request retries vs. collection recovery**: HTTPX retries handle transient network/429/5xx errors within a single item attempt; checkpoints and `--resume-run-id` recover an entire interrupted run across process restarts.
- **Single-active-collector limitation**: Ensure the previous collector process has stopped before running `--resume-run-id <ID>`. Multiple simultaneous resume processes for the same run are not supported.

```powershell
python -m hn_collector.cli --resume-run-id 1
```

## Errors, retries, and rate limiting

Configuration precedence for `HNCollector`:
- **`base_url`**: explicit collector `base_url` argument → selected adapter `SourceMetadata.base_url` → default HN base URL.
- **`max_requests_per_second`**: explicit collector `max_requests_per_second` argument → selected adapter `SourceMetadata.max_requests_per_second` → unrestricted (`None`).

Retryable failures use bounded retries with exponential backoff (`base_backoff * 2**attempt`):
- Network errors (`httpx.NetworkError`) and timeouts (`httpx.TimeoutException`)
- HTTP `429` responses (respects both numeric `Retry-After` seconds and HTTP-date `Retry-After` headers)
- HTTP `5xx` responses

Non-retryable failures (other `4xx` responses, invalid JSON, unexpected response shapes, Pydantic validation errors) fail immediately without retrying.

Concurrency (`--max-concurrency`) bounds how many item requests are in flight at once via `asyncio.Semaphore`. Request rate (`--max-rps`) bounds how frequently new requests are started via an in-process `asyncio.Lock` + monotonic interval check.

The CLI exits with code `1` if `request_failures > 0`, and `0` otherwise.

## Running the collector and tests (Windows + PostgreSQL)

### 1. PostgreSQL prerequisites

Install PostgreSQL 17 locally on Windows (no Docker required) and ensure the `postgresql-x64-17` service is running. Create the application and test databases:

```powershell
createdb -U postgres lead_gen
createdb -U postgres lead_gen_test
```

### 2. Environment configuration

Copy `.env.example` to `.env` (or set environment variables in PowerShell):

```powershell
$env:DATABASE_URL = "postgresql+psycopg://postgres:YOUR_PASSWORD@localhost:5432/lead_gen"
$env:TEST_DATABASE_URL = "postgresql+psycopg://postgres:YOUR_PASSWORD@localhost:5432/lead_gen_test"
```

### 3. Install dependencies

```powershell
pip install -e ".[dev]"
```

### 4. Apply Alembic migrations

```powershell
alembic upgrade head
alembic current
```

### 5. Run the collector

```powershell
python -m hn_collector.cli --max-stories 10
```

### 6. Run the test suite

All HTTP tests use `httpx.MockTransport` (offline). PostgreSQL integration tests run against `TEST_DATABASE_URL` when set:

```powershell
pytest -v
```

## Known limitations

- Only numeric `Retry-After` headers (seconds) are parsed; HTTP-date `Retry-After` values fall back to exponential backoff.
- Items already stored in SQLite are skipped on subsequent runs, so score/comment updates on previously collected stories are not re-fetched.
- No scheduling or daemon mode is included; each invocation performs a single bounded run.
