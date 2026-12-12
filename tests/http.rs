use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use event_ledger::app;
use rusqlite::Connection;
use serde_json::{Value, json};
use tower::ServiceExt;

async fn post(app: Router, amount: i64) -> StatusCode {
    let request = Request::post("/events")
        .header("content-type", "application/json")
        .body(Body::from(
            json!({"id":"evt-001","account":"demo","amount_cents":amount}).to_string(),
        ))
        .unwrap();
    app.oneshot(request).await.unwrap().status()
}

#[tokio::test]
async fn concurrent_retry_reuses_event_and_conflict_preserves_original() {
    let app = app(Connection::open_in_memory().unwrap()).unwrap();
    let (first, second) = tokio::join!(post(app.clone(), 1200), post(app.clone(), 1200));
    assert!([first, second].contains(&StatusCode::CREATED));
    assert!([first, second].contains(&StatusCode::OK));
    assert_eq!(post(app.clone(), 1300).await, StatusCode::CONFLICT);

    let request = Request::get("/events/evt-001").body(Body::empty()).unwrap();
    let response = app.oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), 4096).await.unwrap();
    let event: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(event["amount_cents"], 1200);
}

#[tokio::test]
async fn rejects_invalid_payload_and_handles_missing_id() {
    let app = app(Connection::open_in_memory().unwrap()).unwrap();
    assert_eq!(
        post(app.clone(), -1).await,
        StatusCode::UNPROCESSABLE_ENTITY
    );
    let request = Request::get("/events/evt-001").body(Body::empty()).unwrap();
    assert_eq!(
        app.oneshot(request).await.unwrap().status(),
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn writes_one_outbox_item_and_keeps_acknowledgement_on_retry() {
    let app = app(Connection::open_in_memory().unwrap()).unwrap();
    assert_eq!(post(app.clone(), 1200).await, StatusCode::CREATED);
    assert_eq!(post(app.clone(), 1200).await, StatusCode::OK);

    async fn get_pending(app: Router) -> Value {
        let request = Request::get("/outbox").body(Body::empty()).unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap()
    }

    let pending = get_pending(app.clone()).await;
    assert_eq!(pending.as_array().unwrap().len(), 1);
    assert_eq!(pending[0]["event"]["id"], "evt-001");
    for _ in 0..2 {
        let ack = Request::post("/outbox/evt-001/ack")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.clone().oneshot(ack).await.unwrap().status(),
            StatusCode::NO_CONTENT
        );
    }
    assert_eq!(post(app.clone(), 1200).await, StatusCode::OK);
    assert_eq!(get_pending(app).await, json!([]));
}

#[tokio::test]
async fn rolls_back_the_event_if_the_outbox_write_fails() {
    let connection = Connection::open_in_memory().unwrap();
    connection
        .execute_batch(include_str!("../migrations/001_events.sql"))
        .unwrap();
    connection
        .execute_batch(include_str!("../migrations/002_outbox.sql"))
        .unwrap();
    connection
        .execute_batch(
            "CREATE TRIGGER fail_outbox BEFORE INSERT ON outbox
         BEGIN SELECT RAISE(ABORT, 'test failure'); END;",
        )
        .unwrap();
    let app = app(connection).unwrap();
    assert_eq!(
        post(app.clone(), 1200).await,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    let request = Request::get("/events/evt-001").body(Body::empty()).unwrap();
    assert_eq!(
        app.oneshot(request).await.unwrap().status(),
        StatusCode::NOT_FOUND
    );
}
