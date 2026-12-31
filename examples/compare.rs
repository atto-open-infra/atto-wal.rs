//! Commits per second of this log and of SQLite, on the same disk.
//! `cargo run --release --example compare`
use atto_wal::{Directory, Limits, Log, Record};
use rusqlite::{params, Connection};
use std::time::{Duration, Instant};

const TIME: Duration = Duration::from_millis(1500);

/// Call `commit` until the time is up. Each call commits `callers` records.
fn rate(callers: usize, mut commit: impl FnMut()) -> f64 {
    let (start, mut rounds) = (Instant::now(), 0);
    while start.elapsed() < TIME {
        commit();
        rounds += 1;
    }
    (rounds * callers) as f64 / start.elapsed().as_secs_f64()
}

fn main() {
    let data = vec![7u8; 200];
    println!("records of {} bytes, commits per second", data.len());
    println!("| callers per sync | atto-wal | SQLite, one transaction | SQLite, one each |");
    println!("|---|---|---|---|");
    for callers in [1, 8, 64, 512] {
        let dir = tempfile::tempdir().unwrap();
        let disk = Directory::open(dir.path()).unwrap();
        let mut log = Log::create(disk, [1; 16], Limits::default()).unwrap();
        let ours = rate(callers, || {
            for caller in 0..callers {
                let record = Record {
                    stream: caller.to_be_bytes().to_vec(),
                    data: data.clone(),
                };
                log.append(&[record]).unwrap();
            }
            log.sync_through(log.last()).unwrap();
        });

        let sqlite = |shared: bool| {
            let dir = tempfile::tempdir().unwrap();
            let mut db = Connection::open(dir.path().join("db")).unwrap();
            db.execute_batch(
                "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA fullfsync=ON;
                 CREATE TABLE log(position INTEGER PRIMARY KEY, stream BLOB, data BLOB);
                 CREATE INDEX streams ON log(stream, position);",
            )
            .unwrap();
            let insert = "INSERT INTO log(stream,data) VALUES(?1,?2)";
            rate(callers, || {
                if shared {
                    let tx = db.transaction().unwrap();
                    for caller in 0..callers {
                        let mut add = tx.prepare_cached(insert).unwrap();
                        add.execute(params![caller.to_be_bytes(), data]).unwrap();
                    }
                    tx.commit().unwrap();
                } else {
                    for caller in 0..callers {
                        let mut add = db.prepare_cached(insert).unwrap();
                        add.execute(params![caller.to_be_bytes(), data]).unwrap();
                    }
                }
            })
        };
        let (together, apart) = (sqlite(true), sqlite(false));
        println!("| {callers} | {ours:.0} | {together:.0} | {apart:.0} |");
    }
}
