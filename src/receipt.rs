//! One receive's rows, and the one transaction that claims those accepted.
//!
//! A receive reads the unclaimed rows in one statement and hands each back
//! whole, a BLOB being one value; a statement per row would take and give
//! back the file's lock once a row. Once every row has its verdict
//! (`transport::together`), the accepted ones are claimed in one write
//! transaction — one durable commit for the receive, as when a receive
//! claimed every row it read, where a commit per row would cost the file's
//! flush to disk once a row. A refusal is not a consumption: a Stream
//! refused at a transport gate was never written to the Ledger, so the row
//! is the only copy. A refused row is left unclaimed and remembered by its
//! id with a hash of its payload ([`RefusedRows`]), the stamp every SQL
//! technology remembers a row by (`transport::sql::accept::stamp`), and no
//! receive hands it on again while it is unchanged. A failed row is left
//! unclaimed for the next receive. A row whose verdict never comes is not
//! claimed.
//!
//! No row is a durable record to Receive (`Arrived::with_record`): SQLite gives
//! the id of a deleted last row to the next one, a file made anew counts from
//! one, and an operator may unclaim a row to have it received again. Until
//! 2026-12-25 the id was the record, and such a row was accepted and dropped.
//! A row published by a node that died before claiming it is received again:
//! delivery is at least once.

use std::fmt::NumBuffer;

use rusqlite::Connection;
use transport::Arrived;
use transport::Refused;
use transport::Verdict;
use transport::error::Result;
use transport::sql::accept::stamp;
use transport::together::together;

use crate::claim::CLAIM;
use crate::engine_error;

/// The rows a Location refused and left unclaimed: each by its id, with a
/// hash of its payload.
pub type RefusedRows = Refused<i64, u64>;

/// The rows read on `connection`, id and payload, but those `refused`
/// holds as they lie, as arrivals from `origin` and the id; the last
/// verdict claims the accepted ones, and a refused one is remembered.
#[must_use]
pub fn arrivals(
    mut connection: Connection,
    rows: Vec<(i64, Vec<u8>)>,
    refused: &RefusedRows,
    origin: &str,
    database: &str,
) -> Vec<Arrived> {
    let rows = refused.sift(rows, |(id, _)| id, |(_, payload)| Some(stamp(payload)));
    let ids: Vec<i64> = rows.iter().map(|(id, _)| *id).collect();
    let acknowledgements = together(
        rows.len(),
        |_, _| Ok(()),
        move |verdicts| {
            let consumed: Vec<i64> = ids
                .iter()
                .zip(verdicts)
                .filter(|(_, verdict)| matches!(verdict, Some(Verdict::Accepted)))
                .map(|(id, _)| *id)
                .collect();
            claim(&mut connection, &consumed)
        },
    );
    rows.into_iter()
        .zip(acknowledgements)
        .map(|((id, payload), acknowledgement)| {
            let told = refused.remembering(id, stamp(&payload), acknowledgement);
            Arrived::whole(origin_of(origin, id), payload, told)
                .detected()
                .database(None, database)
                .row(id.to_string())
        })
        .collect()
}

/// `origin` and the row's `id` after it, in one allocation of their length.
fn origin_of(origin: &str, id: i64) -> String {
    let mut number = NumBuffer::new();
    let id = id.format_into(&mut number);
    let mut at = String::with_capacity(origin.len().saturating_add(id.len()));
    at.push_str(origin);
    at.push_str(id);
    at
}

/// Claim `consumed` in one transaction.
fn claim(connection: &mut Connection, consumed: &[i64]) -> Result<()> {
    if consumed.is_empty() {
        return Ok(());
    }
    let transaction = connection
        .transaction()
        .map_err(|error| engine_error(&error))?;
    {
        let mut claim = transaction
            .prepare_cached(CLAIM)
            .map_err(|error| engine_error(&error))?;
        for id in consumed {
            claim.execute([id]).map_err(|error| engine_error(&error))?;
        }
    }
    transaction.commit().map_err(|error| engine_error(&error))
}
