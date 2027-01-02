//! Verify a two GiB log with a small index. Uses a fresh temporary directory.
//! Run the release binary under a process address space limit, as in the README.
use atto_wal::{Directory, Limits, Log, Record, Recovery};
fn main() {
    let dir = tempfile::tempdir().unwrap();
    let limits = Limits {
        segment: 3 << 30,
        total: 3 << 30,
        batch: 2 << 20,
    };
    let id = [33; 16];
    let disk = || Directory::open(dir.path()).unwrap();
    let mut log = Log::create_guarded(disk(), id, limits).unwrap();
    for i in 0u64..2048 {
        let mut data = vec![(i % 251) as u8; 1 << 20];
        data[..8].copy_from_slice(&i.to_be_bytes());
        log.append(&[Record {
            stream: b"counter".to_vec(),
            data,
        }])
        .unwrap();
    }
    assert_eq!(log.sync_through(2048).unwrap(), 2048);
    println!("synced {} bytes", log.size());
    drop(log);
    let recovery = Recovery {
        max_segments: 4,
        max_records: 2048,
        max_key_bytes: 7 * 2048,
        ..Recovery::guarded()
    };
    let log = Log::open_with(disk(), id, limits, recovery)
        .map_err(|(_, e)| e)
        .unwrap();
    assert_eq!(log.durable(), 2048);
    for i in 0u64..2048 {
        let data = log.read(b"counter", i, 1).unwrap();
        assert_eq!(data[0].0, i + 1);
        let body = &data[0].1[0];
        assert_eq!(body.len(), 1 << 20);
        assert_eq!(body[..8], i.to_be_bytes());
        assert!(body[8..].iter().all(|v| *v == (i % 251) as u8));
    }
    println!("2048 payloads verified");
    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        if let Some(peak) = status.lines().find(|line| line.starts_with("VmHWM:")) {
            println!("{peak}");
        }
    }
}
