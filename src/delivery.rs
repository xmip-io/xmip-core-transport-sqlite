//! A destination receipt must commit with its queue row. A sender can die
//! after this commit and before the Journey is marked Completed (ADR-0013).

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use transport::error::{Result, TransportError};

use super::{INSERT, engine_error};

const CREATE: &str = "CREATE TABLE IF NOT EXISTS xmip_delivery (
    journey TEXT PRIMARY KEY,
    row_id INTEGER NOT NULL UNIQUE REFERENCES xmip_transport(id)
) WITHOUT ROWID";

// Compare at the destination, without copying a second payload into Rust.
// Even a claimed row proves delivery. Missing or altered rows prove nothing.
const MATCHES: &str = "SELECT EXISTS (
    SELECT 1 FROM xmip_transport
    WHERE id = row_id AND target = ?2 AND payload = ?3
) FROM xmip_delivery WHERE journey = ?1";

pub(super) fn deliver(
    db: &mut Connection,
    target: &str,
    key: &str,
    bytes: &[u8],
    outgoing: &transport::Outgoing<'_>,
) -> Result<()> {
    if key.is_empty() {
        return Err(TransportError {
            message: "Empty SQLite delivery key".into(),
            retryable: false,
        });
    }
    // Serialize competing senders before checking absence. No check outside
    // this transaction is authority to append a row.
    let tx = db
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|error| engine_error(&error))?;
    tx.execute(CREATE, [])
        .map_err(|error| engine_error(&error))?;
    let previous: Option<bool> = tx
        .query_row(MATCHES, params![key, target, bytes], |row| row.get(0))
        .optional()
        .map_err(|error| engine_error(&error))?;
    match previous {
        Some(true) => return Ok(()),
        Some(false) => {
            return Err(TransportError {
                message: "SQLite delivery key conflicts with the original queue row".into(),
                retryable: false,
            });
        }
        None => {}
    }
    tx.execute(INSERT, params![target, bytes])
        .map_err(|error| engine_error(&error))?;
    tx.execute(
        "INSERT INTO xmip_delivery (journey, row_id) VALUES (?1, ?2)",
        params![key, tx.last_insert_rowid()],
    )
    .map_err(|error| engine_error(&error))?;
    tx.commit().map_err(|error| {
        outgoing.report(transport::outgoing::Delivery::Unconfirmed);
        engine_error(&error)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SqliteTransport;
    use transport::{Outgoing, Transport};

    fn send(db: &SqliteTransport, key: &str, bytes: &[u8]) -> Result<()> {
        db.send_from("orders", Outgoing::held(bytes).keyed(key))
    }

    fn count(db: &SqliteTransport) -> i64 {
        db.open()
            .expect("database")
            .query_row("SELECT COUNT(*) FROM xmip_transport", [], |row| row.get(0))
            .expect("rows")
    }

    #[test]
    fn concurrent_retries_and_reopened_claimed_rows_stay_single() {
        let folder = file::temporary::Folder::new("sqlite-retry");
        let path = folder.join("queue.sqlite");
        let db = SqliteTransport::new(&path);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| send(&db, "one", b"order").expect("accepted"));
            }
        });
        assert_eq!(count(&db), 1);
        db.open()
            .expect("claim")
            .execute("UPDATE xmip_transport SET claimed = 1", [])
            .expect("claim");
        let other = SqliteTransport::new(&path);
        send(&other, "one", b"order").expect("already claimed");
        assert_eq!(count(&other), 1);
        send(&other, "two", b"order").expect("distinct Journey");
        other.send("orders", b"order").expect("unkeyed");
        other.send("orders", b"order").expect("unkeyed again");
        assert_eq!(count(&other), 4);
        assert!(
            !send(&other, "one", b"different")
                .expect_err("different bytes")
                .retryable
        );
        let another = Outgoing::held(b"order").keyed("one");
        assert!(other.send_from("other", another).is_err());
        assert_eq!(count(&other), 4);
    }

    #[test]
    fn receipt_failure_rolls_back_the_queue_row() {
        let folder = file::temporary::Folder::new("sqlite-rollback");
        let db = SqliteTransport::new(folder.join("queue.sqlite"));
        let connection = db.open().expect("queue");
        connection.execute(CREATE, []).expect("receipts");
        connection
            .execute_batch(
                "CREATE TRIGGER refused BEFORE INSERT ON xmip_delivery
             BEGIN SELECT RAISE(ABORT, 'receipt unavailable'); END;",
            )
            .expect("trigger");
        assert!(send(&db, "one", b"order").is_err());
        assert_eq!(count(&db), 0);
        connection
            .execute("DROP TRIGGER refused", [])
            .expect("restore");
        send(&db, "one", b"order").expect("retry");
        assert_eq!(count(&db), 1);
    }
}
