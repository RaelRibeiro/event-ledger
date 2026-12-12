use rusqlite::{Connection, OptionalExtension, params};
use std::sync::{Barrier, Mutex};

pub fn ingest(database: &Mutex<Connection>, start: &Barrier, id: &str, amount: i64) -> rusqlite::Result<u16> {
    let known = database
        .lock()
        .unwrap()
        .query_row("SELECT amount_cents FROM events WHERE id = ?1", [id], |row| row.get::<_, i64>(0))
        .optional()?;
    start.wait();
    if let Some(previous) = known {
        return Ok(if previous == amount { 200 } else { 409 });
    }
    let mut connection = database.lock().unwrap();
    let transaction = connection.transaction()?;
    transaction.execute(
        "INSERT INTO events (id, account, amount_cents) VALUES (?1, 'demo', ?2) ON CONFLICT(id) DO NOTHING",
        params![id, amount],
    )?;
    transaction.execute("INSERT INTO outbox (event_id) VALUES (?1)", [id])?;
    transaction.commit()?;
    Ok(201)
}
