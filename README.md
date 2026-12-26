# xmip-core-transport-sqlite

SQLite transport: a database file as a queue, one row one Stream. A Send Location inserts each Message as a row; a Receive Location reads the oldest unclaimed rows and marks each claimed once its receive cycle accepted it, the row being the claim. A technology of [xmip-core-transport](https://github.com/xmip-io/xmip-core-transport).

## Sender recovery

A keyed send commits its Stream and its Journey ID in one SQLite transaction.
The first keyed send adds `xmip_delivery` to the destination database without
changing the existing queue columns. No receipt can be inferred for older rows.
Keep both tables together, including during backup and restore.

If the sender dies before recording completion, a replacement can retry against
the same database. The same key, target and bytes succeed without another row,
even after a consumer claims the original. A conflict or missing original row
fails the send. Separate Journeys carrying identical bytes remain separate
deliveries. Unkeyed inserts still append every time. Separate database files
have independent receipts.

## The queue

A SQLite file is the queue two processes on one machine already share: a producer inserts, an integrator polls, and the file's own locking is the broker. Nothing is installed and nothing listens; the engine is compiled into the crate (`rusqlite`, bundled), and what is spoken is the Structured Query Language (SQL) to it. A Location's address is the file, `sqlite:///C:/queue/inbox.sqlite`. Its directory, the file and the queue table, `xmip_transport` (`id`, `target`, `payload`, `claimed`), are made at the first send, and a receive of a file nobody has sent to finds nothing. An arrival's origin names the row, `sqlite:///C:/queue/inbox.sqlite?row=41`.

A send inserts the Message whole, a binary large object (BLOB), as one row, its `target` column the target the send names; a Send Location names its own address in this technology's terms (`Configured::own_target`), so its rows carry the file's path there (open problem 313). A Receive Location takes every unclaimed row, or those its `target` setting names. Nothing is deleted: a claimed row stays as the record of what passed (ADR-0040), and no ceiling holds a payload. The row is the artifact and `claimed` its claim (ADR-0024; `src/claim.rs`). A busy or locked file is worth retrying; a file that is not a database is refused for good.

## Acknowledgement

A row is consumed only after the runtime's whole receive cycle. A receive reads the oldest unclaimed rows in one statement and hands each back whole, a BLOB being one value, unclaimed (`src/receipt.rs`).

- `Accepted` notes it, and the last verdict of the receive (`transport::together`) claims every accepted row (`UPDATE … SET claimed = 1 WHERE id = ? AND claimed = 0`) in one write transaction: one durable commit per receive, where a commit per row would flush the file to storage once a row.
- `Refused` claims nothing: a Stream refused at a transport gate was never written to the Ledger, so the row is the only copy. The row stays unclaimed, and the Location remembers it by its id with a hash of its payload (`transport::Refused`, by the stamp every SQL technology remembers a row by, `transport::sql::accept::stamp`) and does not receive it again while it is unchanged. The memory is the node process's, so a node that starts again, or another node, receives it once more.
- `Failed` leaves it unclaimed, and the next receive takes it again.

Two nodes polling one file may therefore both read a row until one accepts it; the second's claim finds nothing left.

A node that dies after its Ledger has the Message and before the row is claimed leaves the row unclaimed, and it is received again: a receive is at least once. The row's id is no record of what was received (`Arrived::with_record`): SQLite gives a deleted last row's id to the next one, and a file made anew counts from one. Until 2026-12-25 it was, and a row under an id already seen was claimed and lost.

## Security

- **The wire.** The host's, both ways: the file, protected by the file system's permissions and the accounts that may open it.
- **What it presents.** Nothing: the crate declares no frame (`Configured::FRAMES`), and a SQLite Location naming a `secret` is refused as its node starts.
- **Not spoken yet.** Nothing: SQLite's file format defines no protection of its own (open problem 278).

## The declaration

`src/declaration.rs` declares the Receive Location's `target` and the scheme `sqlite`, which `Configured` reads; the crate builds with its `declaration` feature alone, as the capability's guide says: [The declaration](https://github.com/xmip-io/xmip-core-transport/blob/main/doc/adding-a-transport.md#the-declaration). The declaration takes nothing from the transport capability, so the capability itself is behind the default feature, beside the engine.

| setting | side | default | what it sets |
| --- | --- | --- | --- |
| `target` | receive | optional | which rows a receive takes: those sent to it |

## Verification

The included workflow is manual-only and calls the versioned shared workflow at
`xmip-io/.github@v1`.
