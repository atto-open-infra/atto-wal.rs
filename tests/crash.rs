//! Kill a real process that writes to a real directory.
use atto_wal::{Directory, Limits, Log, LogId, Record};
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Command, Stdio};

const ID: LogId = [3; 16];
const PATH: &str = "ATTO_WAL_CRASH_PATH";
const LIMITS: Limits = Limits {
    segment: 4000,
    total: 1 << 30,
    batch: 4096,
};

fn open(path: &Path) -> Log<Directory> {
    match Log::open(Directory::open(path).unwrap(), ID, LIMITS) {
        Ok(log) => log,
        Err((_, e)) => panic!("{e:?}"),
    }
}

/// Not a test by itself: the parent runs this binary again as the writer.
#[test]
fn writer_process() {
    let Ok(path) = std::env::var(PATH) else {
        return;
    };
    let mut log = open(Path::new(&path));
    loop {
        for _ in 0..3 {
            let next = (log.last() + 1).to_string();
            let record = Record {
                stream: b"a".to_vec(),
                data: next.into_bytes(),
            };
            log.append(&[record]).unwrap();
        }
        // Printed only after the sync, as a reply would be sent.
        println!("durable {}", log.sync_through(log.last()).unwrap());
    }
}

#[test]
fn a_killed_writer_loses_nothing_it_reported() {
    let dir = tempfile::tempdir().unwrap();
    drop(Log::create(Directory::open(dir.path()).unwrap(), ID, LIMITS).unwrap());
    let mut end = 0;
    for round in 1..=8 {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["writer_process", "--exact", "--nocapture"])
            .env(PATH, dir.path())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let mut reported = 0;
        let mut lines = lines.map_while(Result::ok);
        for line in lines.by_ref() {
            if let Some((_, n)) = line.split_once("durable ") {
                reported = n.parse().unwrap();
                if reported > end + 20 * round {
                    child.kill().unwrap();
                    break;
                }
            }
        }
        // Lines printed before the kill also count.
        for line in lines {
            if let Some((_, n)) = line.split_once("durable ") {
                reported = n.parse().unwrap_or(reported);
            }
        }
        child.wait().unwrap();
        let log = open(dir.path());
        end = log.durable();
        assert!(end >= reported, "round {round}: {end} < {reported}");
        let all = log.read(b"a", 0, usize::MAX).unwrap();
        assert_eq!(all.len() as u64, end);
        for (position, records) in all {
            assert_eq!(records, [position.to_string().into_bytes()]);
        }
    }
}
