use rusqlite::{Connection, params};
use std::sync::{Barrier, Mutex};

pub fn ingest(database: &Mutex<Connection>, start: &Barrier, id: &str, amount: i64) -> rusqlite::Result<u16> {
    start.wait();
    let mut connection = database.lock().unwrap();
    let transaction = connection.transaction()?;
    let inserted = transaction.execute(
        "INSERT INTO events (id, account, amount_cents) VALUES (?1, 'demo', ?2) ON CONFLICT(id) DO NOTHING",
        params![id, amount],
    )?;
    let status = if inserted == 1 {
        transaction.execute("INSERT INTO outbox (event_id) VALUES (?1)", [id])?;
        201
    } else {
        let previous = transaction.query_row(
            "SELECT amount_cents FROM events WHERE id = ?1", [id], |row| row.get::<_, i64>(0),
        )?;
        if previous == amount { 200 } else { 409 }
    };
    transaction.commit()?;
    Ok(status)
}
