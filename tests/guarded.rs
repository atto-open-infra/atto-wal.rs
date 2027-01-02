//! Only independently published evidence can distinguish a lost final sync
//! from a torn append when no subsequent frame records that sync.
mod support;
use atto_wal::{Directory, Error, Limits, Log, Record, Recovery};
use support::{Fault, Sim};

const ID: [u8; 16] = [8; 16];
fn append(log: &mut Log<Sim>, value: u8) {
    log.append(&[Record {
        stream: b"key".to_vec(),
        data: vec![value; 1024],
    }])
    .unwrap();
}
fn guarded(d: &Sim) -> Log<Sim> {
    let mut log = Log::create_guarded(d.clone(), ID, Limits::default()).unwrap();
    append(&mut log, 1);
    log.sync_through(1).unwrap();
    log
}
fn reopen(d: &Sim) -> Result<Log<Sim>, Error> {
    Log::open_with(d.clone(), ID, Limits::default(), Recovery::guarded()).map_err(|(_, e)| e)
}
fn segment(d: &Sim) -> String {
    d.names()
        .into_iter()
        .filter(|s| s.ends_with(".wal"))
        .max()
        .unwrap()
}
#[test]
fn the_last_acknowledged_byte_is_protected_before_cleanup() {
    let d = Sim::new(2);
    drop(guarded(&d));
    let name = segment(&d);
    d.overwrite(&name, |b| {
        b.pop();
    });
    let names = d.names();
    let start = d.operations();
    assert!(matches!(
        reopen(&d),
        Err(Error::CorruptHistory { position: 1 })
    ));
    assert!(matches!(
        Log::open(d.clone(), ID, Limits::default()),
        Err((_, Error::CorruptHistory { position: 1 }))
    ));
    assert_eq!(start, d.operations());
    assert_eq!(names, d.names());
}
#[test]
fn missing_wrong_and_damaged_evidence_stop_open() {
    let d = Sim::new(2);
    drop(guarded(&d));
    for i in 0..d.bytes("ATTO.SYNC").len() {
        let bad = d.fork();
        bad.overwrite("ATTO.SYNC", |b| b[i] ^= 1);
        assert!(matches!(reopen(&bad), Err(Error::CorruptHistory { .. })));
    }
    assert!(matches!(
        Log::open(d.clone(), [9; 16], Limits::default()),
        Err((_, Error::WrongLog))
    ));
    d.forget("ATTO.SYNC");
    assert!(matches!(reopen(&d), Err(Error::Missing)));
}
#[test]
fn interrupted_publication_never_loses_the_previous_ack() {
    for seed in 1..=12 {
        for stop in [Fault::Stop, Fault::Error] {
            for step in 0..6 {
                let d = Sim::new(seed);
                let mut log = guarded(&d);
                append(&mut log, 2);
                d.plan(step, stop);
                assert!(matches!(
                    log.sync_through(2),
                    Err(Error::OutcomeUnknown { durable: 1, .. })
                ));
                assert!(matches!(log.sync_through(2), Err(Error::Failed)));
                drop(log);
                d.lose_power();
                let log = reopen(&d).unwrap();
                assert!((1..=2).contains(&log.durable()));
                assert_eq!(log.read(b"key", 0, 1).unwrap(), [(1, vec![vec![1; 1024]])]);
                let end = log.durable();
                drop(log);
                d.lose_power();
                assert_eq!(reopen(&d).unwrap().durable(), end);
            }
        }
    }
}
#[test]
fn recovery_protects_its_own_newly_synced_tail() {
    let d = Sim::new(2);
    let mut log = guarded(&d);
    append(&mut log, 2);
    drop(log);
    assert_eq!(reopen(&d).unwrap().durable(), 2);
    d.lose_power();
    d.overwrite(&segment(&d), |b| {
        b.pop();
    });
    assert!(matches!(
        reopen(&d),
        Err(Error::CorruptHistory { position: 2 })
    ));
}
#[test]
fn budget_failure_precedes_publication_even_for_repeated_keys() {
    let d = Sim::new(2);
    let mut log = guarded(&d);
    append(&mut log, 2);
    drop(log);
    let start = d.operations();
    let exact = Recovery {
        max_segments: 1,
        max_records: 2,
        max_key_bytes: 6,
        ..Recovery::guarded()
    };
    for options in [
        Recovery {
            max_segments: 0,
            ..exact
        },
        Recovery {
            max_records: 1,
            ..exact
        },
        Recovery {
            max_key_bytes: 5,
            ..exact
        },
    ] {
        assert!(matches!(
            Log::open_with(d.clone(), ID, Limits::default(), options),
            Err((_, Error::Limit))
        ));
        assert_eq!(d.operations(), start);
    }
    let log = Log::open_with(d, ID, Limits::default(), exact)
        .map_err(|(_, e)| e)
        .unwrap();
    assert_eq!(log.durable(), 2);
}
#[test]
fn real_directory_reopens_after_rotation_and_trim() {
    let dir = tempfile::tempdir().unwrap();
    let disk = || Directory::open(dir.path()).unwrap();
    let limits = Limits {
        segment: 64,
        ..Limits::default()
    };
    let mut log = Log::create_guarded(disk(), ID, limits).unwrap();
    for i in 1..=8 {
        log.append(&[Record {
            stream: vec![1],
            data: vec![i],
        }])
        .unwrap();
        log.sync_through(i as u64).unwrap();
    }
    log.retain("checkpoint", 7).unwrap();
    assert_eq!(log.trim().unwrap(), 8);
    drop(log);
    let log = Log::open_with(disk(), ID, limits, Recovery::guarded())
        .map_err(|(_, e)| e)
        .unwrap();
    assert_eq!(log.read(&[1], 7, 1).unwrap(), [(8, vec![vec![8]])]);
}
