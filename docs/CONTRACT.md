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
  that waited together share the flush cost.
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

## Guarded logs

For a fresh installation use `Log::create_guarded`. Persist that choice in
the installation configuration. Always reopen with `Log::open_with` and
`Recovery::guarded()` so a missing marker is an error. Regular open honors
a marker if present. Older binaries do not know this format and must never
write guarded logs. There is no automatic conversion of existing directories.

After syncing the segment, write `ATTO.SYNC.new`, sync it, rename it over
`ATTO.SYNC` and sync the directory before acknowledging. The 36 bytes are
`ATTOSYN1`, the 16-byte log ID, the big-endian inclusive position and the
big-endian CRC32 of the first 32 bytes. A failed sync or marker publication
poisons the writer. The old or new marker may survive. Recovery refuses
history shorter than the published position before changing any files. It
also records any additional batches made durable by recovery. A failed initial
creation can leave an incomplete installation. Do not automatically recreate it.

This costs an extra file sync and a directory sync per advancing group commit.
Reserve space for both marker files outside the segment byte budget. The
marker detects a missing acknowledged suffix while the marker survives. It
cannot detect rollback of the whole directory, replacement with a different
valid history of equal length, or loss before the retained prefix. It supplies
no independent replica or quorum evidence.

`Recovery` can also cap segments, records and aggregate stream key bytes.
All scanned segments count, including superseded records and duplicate keys.
Exceeding any budget returns `Limit` before publication. Allow headroom for
overlapping segments after a crash. These are admission limits, not an RSS
guarantee. The directory listing, allocator overhead and later appends are
outside the limits. The defaults preserve previous behavior.

## Limits

- **Legacy logs may lose damaged final batches without notice.** If they are
  damaged and nothing later mentions them, one disk cannot tell that from an
  unfinished write. A surviving watermark can establish the acknowledged floor.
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
| `tests/guarded.rs` | Marker replacement faults, suffix loss, budgets, rotation and trim |
| `tests/log.rs` | Each rule above. Every byte changed, and every file cut at every length. |
| `tests/crash.rs` | Kills a real writer process eight times |

Power loss is simulated: unsynced sectors, file lengths and names survive or
vanish at random, and a failed sync makes the system forget what it had not
saved. No machine was powered off.
