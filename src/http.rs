use crate::event::{
    model::{Event, LedgerError, OutboxItem},
    sqlite_repository::SqliteEventRepository,
};
use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::Serialize;

pub(crate) fn routes(repository: SqliteEventRepository) -> Router {
    Router::new()
        .route("/events", post(ingest))
        .route("/events/{id}", get(read))
        .route("/outbox", get(pending))
        .route("/outbox/{id}/ack", post(acknowledge))
        .with_state(repository)
}

impl IntoResponse for LedgerError {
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

async fn ingest(
    State(repository): State<SqliteEventRepository>,
    Json(event): Json<Event>,
) -> Result<(StatusCode, Json<Event>), LedgerError> {
    if !event.valid() {
        return Err(LedgerError::Invalid);
    }
    let (created, event) = repository.add(event).await?;
    let status = if created { StatusCode::CREATED } else { StatusCode::OK };
    Ok((status, Json(event)))
}

async fn read(
    State(repository): State<SqliteEventRepository>,
    Path(id): Path<String>,
) -> Result<Json<Event>, LedgerError> {
    repository.get(id).await.map(Json)
}

async fn pending(
    State(repository): State<SqliteEventRepository>,
) -> Result<Json<Vec<OutboxItem>>, LedgerError> {
    repository.pending().await.map(Json)
}

async fn acknowledge(
    State(repository): State<SqliteEventRepository>,
    Path(id): Path<String>,
) -> Result<StatusCode, LedgerError> {
    repository.acknowledge(id).await?;
    Ok(StatusCode::NO_CONTENT)
}
