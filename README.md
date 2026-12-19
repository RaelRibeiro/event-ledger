# Event Ledger

An event ingestion service for a producer that may retry after a timeout. A repeated request must preserve the original amount and create at most one job for downstream processing. If a request reuses an ID with a different payload, the service rejects the change.

Rust · Axum · Tokio · SQLite · Docker

![Event Ledger CI output for concurrency, idempotency, and outbox rollback](docs/preview.webp)

## Recovery and contention

```mermaid
flowchart LR
  A[Axum] --> B[SQLite transaction] --> C[Event and outbox]
  C --> D[Pending queue] --> E[Idempotent acknowledgement]
```

Run `cargo build --locked`, install psutil, then run `python benchmarks/recovery.py target/debug/event-ledger` (append .exe on Windows). The [debug-build test](benchmarks/recovery.json) raced 400 requests from eight clients. The API created 100 events and replayed 300. After 40 acknowledgements the test killed and restarted the service, then checked the exact set of 60 pending IDs. Peak sampled RSS was 17,408,000 bytes. At 285 requests/s p95 reached 44 ms and p99 reached 893 ms. The long tail warrants profiling the serialized SQLite writer and connection setup. This loopback run includes client connection costs. The independent [read sample](benchmarks/local.json) polls an empty outbox.

## Run the demo

```sh
docker build -t event-ledger .
docker run --rm -p 127.0.0.1:3000:3000 event-ledger
```

In another terminal:

```sh
curl -i http://localhost:3000/events -H 'Content-Type: application/json' -d '{"id":"evt-demo","account":"demo","amount_cents":1200}'
curl -s http://localhost:3000/outbox
curl -i -X POST http://localhost:3000/outbox/evt-demo/ack
curl -s http://localhost:3000/outbox
```

The first POST returns **201**. Repeating the identical POST returns **200** and leaves one outbox item. Changing the amount while keeping the ID returns **409**. After acknowledgement, the pending list is empty, even if the producer retries again. Amounts are integer cents.

Without Docker, use `cargo test --locked` and `cargo run --locked`. Add `-v event-ledger-data:/data` to keep data across container runs.

## Design and failure cases

```mermaid
flowchart LR
  Producer -->|POST event| API
  API -->|one transaction| SQLite[(Events and outbox)]
  Worker -->|poll pending and acknowledge| API
```

- The [SQLite repository](src/event/sqlite_repository.rs) writes the event and its outbox row in a single transaction. A duplicate with identical contents returns the original event. A successful acknowledgement is safe to retry. The [HTTP adapter](src/http.rs) maps repository results to the existing API.
- [Integration tests](tests/http.rs) exercise simultaneous retries, conflicting payloads, acknowledgement followed by replay, and a forced outbox failure that rolls back the event.
- [Migrations](migrations) preserve existing event rows. The outbox tracks events ingested after the outbox migration.
- SQLite operations run off the Tokio scheduler. A mutex serializes access to one connection in this process. The polling endpoint returns up to 100 pending items in sequence order.

The API exposes a consumer contract. A worker must deduplicate downstream effects by event ID if it crashes after sending and before acknowledgement. The demo uses one process and does not model leases for competing workers.

The [Outbox Retry Race lab](labs/outbox-race) includes a deterministic starter failure, a reference solution and tests for retries, conflicting payloads and rollback. Run it with Cargo on a host with SQLite bundled through the existing dependency.
