# Log contract

One ordered log that many streams on a node share: actors, Raft groups,
transactions. It follows
[std.wal v1](https://github.com/atto-lang/atto-spec/blob/main/architecture/std-wal-v1.md),
which is a proposal. The log knows bytes, streams and positions, and nothing
about actors, epochs or quorums.

## Rules

- **Written is not durable.** `append` returns a position. Report success only
  after `sync_through` returns for it. `read` shows durable batches only.
- **One sync serves everyone.** It covers every batch written so far. Callers
  that waited together pay for one disk sync.
- **A batch is whole or absent**, whichever streams it touches.
- **A failed sync is final.** The system may already have dropped the data, so
  a second sync could succeed without saving it. The log refuses all further
  work until it is opened again.
- **Opening proves everything again.** Records that nothing shows to be synced
  are copied to a new file and synced before anyone sees them.
- **Creating never recovers an existing log.** An existing segment returns `Exists`
  without disk changes. Only canonical segment names with an extra `.new`
  suffix are reserved for temporary files.
- **Files are never changed in place.** Batches are added at the end. A new file
  gets its real name only when it is complete, and from its first position on it
  replaces whatever older files hold.
- **Damage stops recovery.** A corrupt history leaves all published segments
  intact. A failed copy may leave a temporary file for the next open to discard.
- **A missing log is not an empty one.** `open` fails with `Missing`. A Raft
  voter that gets this must not vote under its old identity.
- **Trimming needs readers.** `trim` removes whole files that every registered
  reader has passed. Without readers it removes nothing. Readers are not
  stored, so register them all after `open`.
  A reader position beyond the durable end returns `Limit` and leaves the
  previous retention position in place.
- **`Full` and `Limit` write nothing.**

Durable means on this node's disk. It does not mean committed: Raft decides that.

## Limits

- **The last batches can be lost to damage without notice.** If they are
  damaged and nothing later mentions them, one disk cannot tell that from an
  unfinished write. Only a copy on another node can.
- The checksum finds accidents, not tampering. Use a random log ID and keep it
  from guest code.
- Calls block. There is no thread inside, and no way yet to sync while others
  append.
- Recovery scans each file in windows of at most 64 KiB. It checks each
  candidate frame across window boundaries and rechecks the bytes while
  copying the uncertain tail. The copy is published only after a successful
  file sync. A disk read error stops recovery even at the end of the log.
- The window bounds individual recovery reads and writes. The index and
  recovery metadata still grow with frame counts and stream keys. Ordinary
  reads materialize the selected batches. Lowering the append limit leaves
  previously valid larger frames readable.
- Each `open` starts a new file.
- One process at a time, on a local filesystem. Unix only.
- A removed file at the very start looks like trimming.

## Compared with SQLite

It is **not faster than SQLite** when SQLite also puts waiting callers in one
transaction. Commits per second with 200-byte records, lowest and highest of
three rounds.

Linux, GitHub-hosted runner:

| Callers per sync | atto-wal | SQLite, one transaction | SQLite, one each |
|---|---|---|---|
| 1 | 5464–6184 | 8633–9192 | 9273–9380 |
| 8 | 37069–41970 | 66772–71129 | 6879–9805 |
| 64 | 192070–208030 | 254953–270376 | 4470–9257 |
| 512 | 355181–450460 | 434948–510195 | 8334–9708 |

Apple M4 Max, busy with other work, full disk flush:

| Callers per sync | atto-wal | SQLite, one transaction | SQLite, one each |
|---|---|---|---|
| 1 | 102–184 | 107–164 | 127–180 |
| 8 | 931–1405 | 849–1155 | 109–146 |
| 64 | 5944–8419 | 6460–10243 | 93–174 |
| 512 | 23871–28776 | 22320–38118 | 106–166 |

SQLite is faster in every Linux round. On the Mac the disk flush takes nearly all
the time and neither is ahead. The gain comes from sharing the sync. So SQLite
stays the default provider, and nothing should move to this log for speed.

Run it with `cargo run --release --example compare`.

## Tests

| File | Covers |
|---|---|
| `tests/faults.rs` | A stop or an error at every disk operation, then another during recovery, with and without power loss. Also random chains of faults. |
| `tests/log.rs` | Each rule above. Every byte changed, and every file cut at every length. |
| `tests/crash.rs` | Kills a real writer process eight times |

Power loss is simulated: unsynced sectors, file lengths and names survive or
vanish at random, and a failed sync makes the system forget what it had not
saved. No machine was powered off.
