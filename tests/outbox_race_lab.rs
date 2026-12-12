#[path = "../labs/outbox-race/reference.rs"]
mod reference;
#[path = "../labs/outbox-race/starter.rs"]
mod starter;

use rusqlite::{Connection, ErrorCode};
use std::sync::{Barrier, Mutex};

type Ingest = fn(&Mutex<Connection>, &Barrier, &str, i64) -> rusqlite::Result<u16>;

fn database() -> Mutex<Connection> {
    let db = Connection::open_in_memory().unwrap();
    db.pragma_update(None, "foreign_keys", true).unwrap();
    db.execute_batch(include_str!("../migrations/001_events.sql")).unwrap();
    db.execute_batch(include_str!("../migrations/002_outbox.sql")).unwrap();
    Mutex::new(db)
}

fn counts(database: &Mutex<Connection>) -> (i64, i64) {
    database.lock().unwrap().query_row(
        "SELECT (SELECT COUNT(*) FROM events), (SELECT COUNT(*) FROM outbox)",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap()
}

fn race(database: &Mutex<Connection>, method: Ingest) -> [rusqlite::Result<u16>; 2] {
    let start = Barrier::new(2);
    std::thread::scope(|scope| {
        let first = scope.spawn(|| method(database, &start, "retry-1", 1200));
        let second = scope.spawn(|| method(database, &start, "retry-1", 1200));
        [first.join().unwrap(), second.join().unwrap()]
    })
}

fn assert_retry_contract(method: Ingest) {
    let db = database();
    let responses = race(&db, method);
    let mut statuses: Vec<_> = responses.into_iter().map(|result| {
        result.expect("Both simultaneous requests must succeed and return 201 and 200")
    }).collect();
    statuses.sort_unstable();
    assert_eq!(statuses, [200, 201]);
    assert_eq!(counts(&db), (1, 1));
    let conflict = method(&db, &Barrier::new(1), "retry-1", 5100).unwrap();
    assert_eq!(conflict, 409);
    assert_eq!(counts(&db), (1, 1));
}

#[test]
fn starter_reproduces_constraint_failure() {
    let db = database();
    let responses = race(&db, starter::ingest);
    assert_eq!(responses.iter().filter(|r| matches!(r, Ok(201))).count(), 1);
    assert_eq!(responses.iter().filter_map(|r| r.as_ref().err())
        .filter(|e| e.sqlite_error_code() == Some(ErrorCode::ConstraintViolation)).count(), 1);
    assert_eq!(counts(&db), (1, 1));
}

#[test]
fn reference_preserves_retry_contract() {
    assert_retry_contract(reference::ingest);
}

#[test]
fn reference_rolls_back_failed_outbox_write() {
    let db = database();
    db.lock().unwrap().execute_batch(
        "CREATE TRIGGER reject_outbox BEFORE INSERT ON outbox BEGIN SELECT RAISE(ABORT, 'delivery unavailable'); END;",
    ).unwrap();
    assert!(reference::ingest(&db, &Barrier::new(1), "failed-1", 1200).is_err());
    assert_eq!(counts(&db), (0, 0));
}

#[test]
#[ignore]
fn starter_fails_contract() {
    assert_retry_contract(starter::ingest);
}
