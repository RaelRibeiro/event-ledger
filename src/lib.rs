use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};

const MIGRATION: &str = include_str!("../migrations/001_events.sql");
const OUTBOX_MIGRATION: &str = include_str!("../migrations/002_outbox.sql");

#[derive(Clone)]
struct Store(Arc<Mutex<Connection>>);

#[derive(Debug, Deserialize, Serialize, PartialEq)]
struct Event {
    id: String,
    account: String,
    amount_cents: i64,
}

#[derive(Serialize)]
struct OutboxItem {
    sequence: i64,
    event: Event,
}

impl Event {
    fn valid(&self) -> bool {
        fn valid_key(value: &str) -> bool {
            (1..=80).contains(&value.len())
                && value
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        }

        valid_key(&self.id)
            && valid_key(&self.account)
            && (1..=100_000_000).contains(&self.amount_cents)
    }
}

enum ApiError {
    Invalid,
    Conflict,
    Missing,
    Storage,
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        #[derive(Serialize)]
        struct ErrorBody {
            error: &'static str,
        }
        let (status, error) = match self {
            Self::Invalid => (StatusCode::UNPROCESSABLE_ENTITY, "invalid_event"),
            Self::Conflict => (StatusCode::CONFLICT, "id_payload_conflict"),
            Self::Missing => (StatusCode::NOT_FOUND, "event_not_found"),
            Self::Storage => (StatusCode::INTERNAL_SERVER_ERROR, "storage_error"),
        };
        (status, Json(ErrorBody { error })).into_response()
    }
}

impl Store {
    async fn run<T, F>(&self, operation: F) -> Result<T, ApiError>
    where
        T: Send + 'static,
        F: FnOnce(&mut Connection) -> Result<T, ApiError> + Send + 'static,
    {
        let connection = Arc::clone(&self.0);
        tokio::task::spawn_blocking(move || {
            let mut database = connection.lock().map_err(|_| ApiError::Storage)?;
            operation(&mut database)
        })
        .await
        .map_err(|_| ApiError::Storage)?
    }
}

fn find_event(connection: &Connection, id: &str) -> Result<Option<Event>, ApiError> {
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
        .map_err(|_| ApiError::Storage)
}

async fn ingest(
    State(store): State<Store>,
    Json(event): Json<Event>,
) -> Result<(StatusCode, Json<Event>), ApiError> {
    if !event.valid() {
        return Err(ApiError::Invalid);
    }
    let status = store
        .run(move |connection| {
            let transaction = connection.transaction().map_err(|_| ApiError::Storage)?;
            let inserted = transaction
                .execute(
                    "INSERT INTO events (id, account, amount_cents) VALUES (?1, ?2, ?3)
                     ON CONFLICT(id) DO NOTHING",
                    params![event.id, event.account, event.amount_cents],
                )
                .map_err(|_| ApiError::Storage)?;

            let code = if inserted == 1 {
                transaction
                    .execute("INSERT INTO outbox (event_id) VALUES (?1)", [&event.id])
                    .map_err(|_| ApiError::Storage)?;
                StatusCode::CREATED
            } else if find_event(&transaction, &event.id)?.as_ref() == Some(&event) {
                StatusCode::OK
            } else {
                return Err(ApiError::Conflict);
            };
            transaction.commit().map_err(|_| ApiError::Storage)?;
            Ok((code, event))
        })
        .await?;
    Ok((status.0, Json(status.1)))
}

async fn read(State(store): State<Store>, Path(id): Path<String>) -> Result<Json<Event>, ApiError> {
    store
        .run(move |connection| find_event(connection, &id)?.ok_or(ApiError::Missing))
        .await
        .map(Json)
}

async fn pending(State(store): State<Store>) -> Result<Json<Vec<OutboxItem>>, ApiError> {
    store
        .run(|connection| {
            let mut query = connection
                .prepare(
                    "SELECT o.sequence, e.id, e.account, e.amount_cents FROM outbox o
             JOIN events e ON e.id = o.event_id WHERE o.acknowledged_at IS NULL
             ORDER BY o.sequence LIMIT 100",
                )
                .map_err(|_| ApiError::Storage)?;
            let items = query
                .query_map([], |row| {
                    Ok(OutboxItem {
                        sequence: row.get(0)?,
                        event: Event {
                            id: row.get(1)?,
                            account: row.get(2)?,
                            amount_cents: row.get(3)?,
                        },
                    })
                })
                .map_err(|_| ApiError::Storage)?;
            items
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|_| ApiError::Storage)
        })
        .await
        .map(Json)
}

async fn acknowledge(
    State(store): State<Store>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    store
        .run(move |connection| {
            let rows = connection.execute(
            "UPDATE outbox SET acknowledged_at = COALESCE(acknowledged_at, CURRENT_TIMESTAMP)
             WHERE event_id = ?1",
            [id],
        ).map_err(|_| ApiError::Storage)?;
            if rows == 0 {
                return Err(ApiError::Missing);
            }
            Ok(StatusCode::NO_CONTENT)
        })
        .await
}

pub fn app(connection: Connection) -> rusqlite::Result<Router> {
    connection.pragma_update(None, "foreign_keys", true)?;
    connection.execute_batch(MIGRATION)?;
    connection.execute_batch(OUTBOX_MIGRATION)?;
    let store = Store(Arc::new(Mutex::new(connection)));
    Ok(Router::new()
        .route("/events", post(ingest))
        .route("/events/{id}", get(read))
        .route("/outbox", get(pending))
        .route("/outbox/{id}/ack", post(acknowledge))
        .with_state(store))
}
