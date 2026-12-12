# Outbox Retry Race

Two clients submit the same event at the same time after one client loses its original response. A correct service returns one created result (201) and one replay (200), with one event and one outbox row. A different amount with the same ID returns 409.

The fixture applies the real Event Ledger SQLite migrations to a fresh in-memory database. Both starter workers read the event before a barrier releases their writes. This guarantees the same check-then-write interleaving on every run. One worker wins the insert. The other hits the unique outbox constraint, which breaks the replay contract without creating a duplicate row.

## Exercise

1. Run the starter contract test and reproduce the failure.
2. Edit [starter.rs](starter.rs) so the new event and its outbox row are written in one transaction. Base the replay decision on whether the event insert changed the database.
3. Re-run the contract. Preserve status 409 for a changed payload and verify that a failed outbox write leaves zero committed records.

```sh
cargo test --locked --test outbox_race_lab starter_fails_contract -- --ignored --exact
cargo test --locked --test outbox_race_lab reference_preserves_retry_contract -- --exact
cargo test --locked --test outbox_race_lab
```

The first command fails on the starter as shipped. The second runs the [reference solution](reference.rs). The normal suite covers the known starter failure, the corrected retry contract and atomic rollback.

The barrier models two threads in one process. For a multi-process deployment, retest with separate connections and explicit SQLite busy handling before drawing conclusions about throughput.
