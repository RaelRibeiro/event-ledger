use super::model::{Event, LedgerError, OutboxItem};
use rusqlite::{Connection, OptionalExtension, params};
use std::sync::{Arc, Mutex};

const MIGRATION: &str = include_str!("../../migrations/001_events.sql");
const OUTBOX_MIGRATION: &str = include_str!("../../migrations/002_outbox.sql");

impl From<rusqlite::Error> for LedgerError {
    fn from(_: rusqlite::Error) -> Self {
        Self::Storage
    }
}

#[derive(Clone)]
pub(crate) struct SqliteEventRepository(Arc<Mutex<Connection>>);

impl SqliteEventRepository {
    pub(crate) fn open(connection: Connection) -> rusqlite::Result<Self> {
        connection.pragma_update(None, "foreign_keys", true)?;
        connection.execute_batch(MIGRATION)?;
        connection.execute_batch(OUTBOX_MIGRATION)?;
        Ok(Self(Arc::new(Mutex::new(connection))))
    }

    pub(crate) async fn add(&self, event: Event) -> Result<(bool, Event), LedgerError> {
        self.run(move |connection| {
            let transaction = connection.transaction()?;
            let inserted = transaction.execute(
                "INSERT INTO events (id, account, amount_cents) VALUES (?1, ?2, ?3)
                 ON CONFLICT(id) DO NOTHING",
                params![event.id, event.account, event.amount_cents],
            )?;

            if inserted == 1 {
                transaction.execute("INSERT INTO outbox (event_id) VALUES (?1)", [&event.id])?;
            } else if find_event(&transaction, &event.id)?.as_ref() != Some(&event) {
                return Err(LedgerError::Conflict);
            }

            transaction.commit()?;
            Ok((inserted == 1, event))
        })
        .await
    }

    pub(crate) async fn get(&self, id: String) -> Result<Event, LedgerError> {
        self.run(move |connection| find_event(connection, &id)?.ok_or(LedgerError::Missing))
            .await
    }

    pub(crate) async fn pending(&self) -> Result<Vec<OutboxItem>, LedgerError> {
        self.run(|connection| {
            let mut query = connection.prepare_cached(
                "SELECT o.sequence, e.id, e.account, e.amount_cents FROM outbox o
                 JOIN events e ON e.id = o.event_id WHERE o.acknowledged_at IS NULL
                 ORDER BY o.sequence LIMIT 100",
            )?;
            let items = query.query_map([], |row| {
                Ok(OutboxItem {
                    sequence: row.get(0)?,
                    event: Event {
                        id: row.get(1)?,
                        account: row.get(2)?,
                        amount_cents: row.get(3)?,
                    },
                })
            })?;
            Ok(items.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    pub(crate) async fn acknowledge(&self, id: String) -> Result<(), LedgerError> {
        self.run(move |connection| {
            let rows = connection.execute(
                "UPDATE outbox SET acknowledged_at = CURRENT_TIMESTAMP
                 WHERE event_id = ?1 AND acknowledged_at IS NULL",
                [&id],
            )?;
            if rows == 0 && !connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM outbox WHERE event_id = ?1)",
                [&id],
                |row| row.get::<_, bool>(0),
            )? {
                return Err(LedgerError::Missing);
            }
            Ok(())
        })
        .await
    }

    async fn run<T, F>(&self, operation: F) -> Result<T, LedgerError>
    where
        T: Send + 'static,
        F: FnOnce(&mut Connection) -> Result<T, LedgerError> + Send + 'static,
    {
        let connection = Arc::clone(&self.0);
        tokio::task::spawn_blocking(move || {
            let mut database = connection.lock().map_err(|_| LedgerError::Storage)?;
            operation(&mut database)
        })
        .await
        .map_err(|_| LedgerError::Storage)?
    }
}

fn find_event(connection: &Connection, id: &str) -> rusqlite::Result<Option<Event>> {
    connection
        .query_row(
            "SELECT id, account, amount_cents FROM events WHERE id = ?1",
            [id],
            |row| {
                Ok(Event {
                    id: row.get(0)?,
                    account: row.get(1)?,
                    amount_cents: row.get(2)?,
                })
            },
        )
        .optional()
}
