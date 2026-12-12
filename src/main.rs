use event_ledger::app;
use rusqlite::Connection;
use std::{env, error::Error};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let database = env::var("EVENT_DB").unwrap_or_else(|_| "events.sqlite".into());
    let bind = env::var("EVENT_BIND").unwrap_or_else(|_| "127.0.0.1:3000".into());
    let router = app(Connection::open(database)?)?;
    let listener = TcpListener::bind(&bind).await?;
    eprintln!("Event Ledger listening on {}", listener.local_addr()?);
    axum::serve(listener, router).await?;
    Ok(())
}
