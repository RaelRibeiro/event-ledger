use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize, PartialEq)]
pub(crate) struct Event {
    pub(crate) id: String,
    pub(crate) account: String,
    pub(crate) amount_cents: i64,
}

#[derive(Serialize)]
pub(crate) struct OutboxItem {
    pub(crate) sequence: i64,
    pub(crate) event: Event,
}

pub(crate) enum LedgerError {
    Invalid,
    Conflict,
    Missing,
    Storage,
}

impl Event {
    pub(crate) fn valid(&self) -> bool {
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
