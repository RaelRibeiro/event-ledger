mod event;
mod http;

use axum::Router;
use event::sqlite_repository::SqliteEventRepository;
use rusqlite::Connection;

pub fn app(connection: Connection) -> rusqlite::Result<Router> {
    Ok(http::routes(SqliteEventRepository::open(connection)?))
}
