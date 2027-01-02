//! Each rule of the contract, and damage that no crash can cause.
mod support;
use atto_wal::{Directory, Error, Limits, Log, LogId, Record};
use support::{Fault, Sim};

const ID: LogId = *b"0123456789abcdef";
const SMALL: Limits = Limits {
    segment: 200,
    total: 1 << 20,
    batch: 1000,
};

fn one(stream: &str, data: &str) -> Vec<Record> {
    vec![Record {
        stream: stream.into(),
        data: data.into(),
    }]
}

fn open(sim: &Sim) -> Result<Log<Sim>, Error> {
    Log::open(sim.clone(), ID, SMALL).map_err(|(_, e)| e)
}

fn texts(log: &Log<Sim>, stream: &str, after: u64) -> Vec<(u64, String)> {
    let found = log.read(stream.as_bytes(), after, 1000).unwrap();
    let text = |r: Vec<Vec<u8>>| String::from_utf8(r.concat()).unwrap();
    found.into_iter().map(|(p, r)| (p, text(r))).collect()
}

/// Eight synced batches over several files.
fn filled() -> Sim {
    let sim = Sim::new(1);
    let mut log = Log::create(sim.clone(), ID, SMALL).unwrap();
    for n in 1..=8 {
        log.append(&one("a", &format!("record number {n}")))
            .unwrap();
        log.sync_through(n).unwrap();
    }
    sim
}

#[test]
fn one_sync_covers_every_waiting_caller() {
    let sim = Sim::new(1);
    let limits = Limits::default();
    let mut log = Log::create(sim.clone(), ID, limits).unwrap();
    for n in 0..100 {
        log.append(&one(&format!("actor{n}"), "x")).unwrap();
    }
    // Written is not durable, and readers do not see it.
    assert_eq!((log.last(), log.durable()), (100, 0));
    assert!(log.read(b"actor1", 0, 10).unwrap().is_empty());
    let before = sim.operations();
    for position in 1..=100 {
        assert_eq!(log.sync_through(position).unwrap(), 100);
    }
    assert_eq!(sim.operations() - before, 1);
    assert_eq!(log.read(b"actor1", 0, 10).unwrap().len(), 1);
    assert!(matches!(log.sync_through(101), Err(Error::Limit)));
}

#[test]
fn a_batch_keeps_its_streams_and_their_order() {
    let sim = Sim::new(1);
    let mut log = Log::create(sim.clone(), ID, SMALL).unwrap();
    let batch = [one("a", "1"), one("b", "2"), one("a", "3"), one("", "")].concat();
    log.append(&batch).unwrap();
    log.append(&one("b", "4")).unwrap();
    log.sync_through(2).unwrap();
    drop(log);
    let log = open(&sim).unwrap();
    let a = log.read(b"a", 0, 10).unwrap();
    assert_eq!(a, [(1, vec![b"1".to_vec(), b"3".to_vec()])]);
    assert_eq!(texts(&log, "b", 0), [(1, "2".into()), (2, "4".into())]);
    assert_eq!(texts(&log, "b", 1), [(2, "4".into())]);
    assert_eq!(log.read(b"b", 0, 1).unwrap().len(), 1);
    assert_eq!(log.read(b"", 0, 10).unwrap(), [(1, vec![vec![]])]);
    assert!(log.read(b"b", u64::MAX, 10).unwrap().is_empty());
    assert!(log.read(b"unknown", 0, 10).unwrap().is_empty());
}

#[test]
fn a_full_log_writes_nothing_and_stays_readable() {
    let sim = Sim::new(1);
    let limits = Limits {
        total: 400,
        ..SMALL
    };
    let mut log = Log::create(sim.clone(), ID, limits).unwrap();
    let last = loop {
        let before = (sim.operations(), log.last(), log.size());
        match log.append(&one("a", "0123456789")) {
            Ok(position) => log.sync_through(position).map(drop).unwrap(),
            Err(Error::Full) => {
                assert_eq!(before, (sim.operations(), log.last(), log.size()));
                break before.1;
            }
            Err(e) => panic!("{e}"),
        }
    };
    assert!(log.size() <= 400 && last > 2);
    assert_eq!(texts(&log, "a", 0).len() as u64, last);
    // Room returns once nobody needs the oldest file.
    log.retain("r", last).unwrap();
    assert!(log.trim().unwrap() > 1);
    log.append(&one("a", "0123456789")).unwrap();
    assert!(matches!(log.append(&[]), Err(Error::Limit)));
    let long = "x".repeat(SMALL.batch);
    assert!(matches!(log.append(&one("a", &long)), Err(Error::Limit)));
}

#[test]
fn trimming_waits_for_the_slowest_reader() {
    let sim = filled();
    let mut log = open(&sim).unwrap();
    assert_eq!(log.trim().unwrap(), 1, "no readers, so nothing is known");
    log.retain("raft", 8).unwrap();
    log.retain("actor", 5).unwrap();
    let first = log.trim().unwrap();
    assert!(first > 1 && first <= 6);
    let kept = texts(&log, "a", 5);
    assert_eq!(kept.iter().map(|(p, _)| *p).collect::<Vec<_>>(), [6, 7, 8]);
    assert!(matches!(log.read(b"a", 0, 9), Err(Error::Trimmed { first: f }) if f == first));
    assert!(matches!(log.retain("late", 0), Err(Error::Trimmed { .. })));
    log.release("actor");
    assert!(log.trim().unwrap() > first);
    let first = log.first();
    drop(log);
    assert_eq!(open(&sim).unwrap().first(), first);
}

#[test]
fn a_missing_log_is_not_an_empty_one() {
    let sim = Sim::new(1);
    assert!(matches!(open(&sim), Err(Error::Missing)));
    drop(Log::create(sim.clone(), ID, SMALL).unwrap());
    let again = Log::create(sim.clone(), ID, SMALL).map(drop);
    assert!(matches!(again, Err(Error::Exists)));
    let other = [7; 16];
    let wrong = Log::open(sim.clone(), other, SMALL).map(drop);
    assert!(matches!(wrong, Err((_, Error::WrongLog))));
    let taken = Log::create(sim, other, SMALL).map(drop);
    assert!(matches!(taken, Err(Error::Exists)));
}

#[test]
fn a_changed_byte_is_never_accepted() {
    let full = filled();
    let (mut refused, mut shortened) = (0, 0);
    for name in full.names() {
        for at in 0..full.bytes(&name).len() {
            let sim = full.fork();
            sim.overwrite(&name, |b| b[at] ^= 0x10);
            match open(&sim) {
                Err(Error::CorruptHistory { .. }) => refused += 1,
                // Nothing on this disk says the last batch had been synced.
                Ok(log) => {
                    assert_eq!(texts(&log, "a", 0).len(), 7, "{name} {at}");
                    assert_eq!(log.durable(), 7);
                    shortened += 1;
                }
                Err(e) => panic!("{name} {at}: {e}"),
            }
        }
    }
    assert!(refused > 300 && shortened > 20, "{refused} {shortened}");
}

#[test]
fn a_file_cut_anywhere_keeps_every_whole_batch_or_is_refused() {
    let full = filled();
    let names = full.names();
    for (n, name) in names.iter().enumerate() {
        for length in 0..full.bytes(name).len() {
            let sim = full.fork();
            sim.overwrite(name, |b| b.truncate(length));
            let opened = open(&sim);
            if n + 1 < names.len() {
                assert!(matches!(opened, Err(Error::CorruptHistory { .. })));
            } else if let Ok(log) = opened {
                for (p, text) in texts(&log, "a", 0) {
                    assert_eq!(text, format!("record number {p}"));
                }
            }
        }
    }
    // A whole file is gone from the middle.
    let sim = full.fork();
    sim.forget(&names[1]);
    assert!(matches!(open(&sim), Err(Error::CorruptHistory { .. })));
}

#[test]
fn damage_that_later_batches_disprove_is_refused() {
    let sim = Sim::new(1);
    let mut log = Log::create(sim.clone(), ID, Limits::default()).unwrap();
    log.append(&one("a", "first")).unwrap();
    log.append(&one("a", "second")).unwrap();
    log.sync_through(2).unwrap();
    // This one records that both were synced.
    log.append(&one("a", "third")).unwrap();
    drop(log);
    let name = sim.names().pop().unwrap();
    let at = |text: &[u8]| {
        let bytes = sim.bytes(&name);
        bytes.windows(text.len()).position(|w| w == text).unwrap()
    };
    let (second, third) = (at(b"second"), at(b"third"));
    let damaged = sim.fork();
    damaged.overwrite(&name, |b| b[second] = 0);
    assert!(matches!(
        open(&damaged),
        Err(Error::CorruptHistory { position: 2 })
    ));
    assert_eq!(
        damaged.names(),
        std::slice::from_ref(&name),
        "nothing may be changed"
    );
    // Without the third there is no proof, and the second is dropped.
    damaged.overwrite(&name, |b| b[third] = 0);
    assert_eq!(texts(&open(&damaged).unwrap(), "a", 0).len(), 1);
}

#[test]
fn records_that_look_like_frames_are_only_data() {
    // A whole valid file of another log, stored as a record.
    let other = Sim::new(1);
    let mut log = Log::create(other.clone(), [9; 16], Limits::default()).unwrap();
    for _ in 0..3 {
        log.append(&one("a", "x")).unwrap();
        log.sync_through(log.last()).unwrap();
    }
    let inner = other.bytes(&other.names()[0]);
    let sim = Sim::new(1);
    let mut log = Log::create(sim.clone(), ID, Limits::default()).unwrap();
    let batch = [Record {
        stream: b"a".to_vec(),
        data: inner.clone(),
    }];
    log.append(&batch).unwrap();
    drop(log);
    let name = sim.names().pop().unwrap();
    // Cut off its end, so that recovery has to search through it.
    sim.overwrite(&name, |b| b.truncate(b.len() - 1));
    assert_eq!(open(&sim).unwrap().last(), 0);
}

#[test]
fn a_failed_sync_is_final() {
    let sim = Sim::new(1);
    let mut log = Log::create(sim.clone(), ID, SMALL).unwrap();
    log.append(&one("a", "1")).unwrap();
    log.sync_through(1).unwrap();
    log.append(&one("a", "2")).unwrap();
    sim.plan(0, Fault::Error);
    let failed = log.sync_through(2);
    assert!(matches!(
        failed,
        Err(Error::OutcomeUnknown { durable: 1, .. })
    ));
    assert!(matches!(log.sync_through(2), Err(Error::Failed)));
    assert!(matches!(log.append(&one("a", "3")), Err(Error::Failed)));
    assert!(matches!(log.trim(), Err(Error::Failed)));
    assert!(matches!(log.retain("reader", 0), Err(Error::Failed)));
    // The cache still shows record 2. Opening makes it durable for real.
    drop(log);
    assert_eq!(texts(&open(&sim).unwrap(), "a", 0).len(), 2);
    for seed in 0..20 {
        let sim = sim.fork();
        sim.reseed(seed);
        sim.lose_power();
        assert_eq!(texts(&open(&sim).unwrap(), "a", 0).len(), 2);
    }
}

#[test]
fn a_directory_has_one_user_at_a_time() {
    let dir = tempfile::tempdir().unwrap();
    let mut log = Log::create(Directory::open(dir.path()).unwrap(), ID, SMALL).unwrap();
    assert!(Directory::open(dir.path()).is_err());
    for n in 1..=20 {
        log.append(&one("a", &format!("record number {n}")))
            .unwrap();
    }
    log.sync_through(20).unwrap();
    log.retain("r", 10).unwrap();
    let first = log.trim().unwrap();
    assert!(first > 1);
    drop(log);
    let Ok(log) = Log::open(Directory::open(dir.path()).unwrap(), ID, SMALL) else {
        panic!("cannot reopen")
    };
    assert_eq!((log.first(), log.durable()), (first, 20));
    assert_eq!(log.read(b"a", 10, 100).unwrap().len(), 10);
}

#[test]
fn a_batch_in_the_wrong_place_is_refused() {
    let sim = Sim::new(1);
    let mut log = Log::create(sim.clone(), ID, Limits::default()).unwrap();
    for text in ["one", "two", "six"] {
        log.append(&one("a", text)).unwrap();
        log.sync_through(log.last()).unwrap();
    }
    log.append(&one("a", "end")).unwrap();
    drop(log);
    // All batches have the same length. Write the first over the second, as a
    // disk that mixes up addresses would.
    sim.overwrite(&sim.names()[0], |b| {
        let length = (b.len() - 48) / 4;
        b.copy_within(48..48 + length, 48 + length);
    });
    assert!(matches!(
        open(&sim),
        Err(Error::CorruptHistory { position: 2 })
    ));
}

#[test]
fn create_is_not_recovery_and_cleanup_only_removes_log_temps() {
    use atto_wal::Disk;
    let sim = Sim::new(1);
    sim.create("notes.new").unwrap();
    sim.create("0000000000000001-0000000000000001.wal.new")
        .unwrap();
    let mut log = Log::create(sim.clone(), ID, SMALL).unwrap();
    log.append(&one("a", "first")).unwrap();
    drop(log);
    assert_eq!(
        sim.names(),
        ["0000000000000001-0000000000000001.wal", "notes.new"]
    );
    let before = sim.names();
    assert!(matches!(
        Log::create(sim.clone(), ID, SMALL),
        Err(Error::Exists)
    ));
    assert_eq!(sim.names(), before);
    assert_eq!(open(&sim).unwrap().last(), 1);
    assert!(sim.names().contains(&"notes.new".to_string()));
}

#[test]
fn duplicate_create_does_not_republish_the_tail() {
    let sim = filled();
    let before = sim.names();
    assert!(matches!(
        Log::create(sim.clone(), ID, SMALL),
        Err(Error::Exists)
    ));
    assert_eq!(sim.names(), before);
}

#[test]
fn a_future_cursor_cannot_release_history_after_more_writes() {
    let sim = filled();
    let mut log = open(&sim).unwrap();
    log.retain("reader", 0).unwrap();
    log.append(&one("a", "pending")).unwrap();
    assert!(matches!(log.retain("reader", 9), Err(Error::Limit)));
    assert!(matches!(log.retain("reader", u64::MAX), Err(Error::Limit)));
    log.sync_through(9).unwrap();
    assert_eq!(log.trim().unwrap(), 1);
}

#[test]
fn a_valid_frame_in_the_wrong_tail_slot_is_not_a_torn_write() {
    let sim = Sim::new(1);
    let mut log = Log::create(sim.clone(), ID, SMALL).unwrap();
    log.append(&one("a", "one")).unwrap();
    log.append(&one("a", "two")).unwrap();
    log.sync_through(2).unwrap();
    drop(log);
    let before = sim.names();
    sim.overwrite(&before[0], |b| {
        let length = (b.len() - 48) / 2;
        b.copy_within(48..48 + length, 48 + length);
    });
    assert!(matches!(
        open(&sim),
        Err(Error::CorruptHistory { position: 2 })
    ));
    assert_eq!(sim.names(), before);
}

#[test]
fn invalid_generation_and_header_budget_never_write() {
    use atto_wal::Disk;
    let sim = Sim::new(1);
    let tiny = Limits { total: 47, ..SMALL };
    assert!(matches!(
        Log::create(sim.clone(), ID, tiny),
        Err(Error::Full)
    ));
    assert!(sim.names().is_empty());
    sim.create("ffffffffffffffff-0000000000000001.wal").unwrap();
    let before = sim.names();
    assert!(matches!(open(&sim), Err(Error::Limit)));
    assert_eq!(sim.names(), before);
}

#[test]
fn a_frame_cannot_prove_its_own_durability() {
    let sim = filled();
    let before = sim.names();
    let name = before.last().unwrap();
    sim.overwrite(name, |b| {
        let frame = &mut b[48..];
        let length = u32::from_be_bytes(frame[4..8].try_into().unwrap()) as usize;
        frame.copy_within(8..16, 16);
        let mut sum = crc32fast::Hasher::new();
        sum.update(&ID);
        sum.update(&frame[..24]);
        sum.update(&frame[28..28 + length]);
        frame[24..28].copy_from_slice(&sum.finalize().to_be_bytes());
    });
    assert!(matches!(
        open(&sim),
        Err(Error::CorruptHistory { position: 7 })
    ));
    assert_eq!(sim.names(), before);
}

#[test]
fn recovery_streams_a_large_unproven_tail_and_preserves_the_index() {
    let sim = Sim::new(1);
    let mut log = Log::create(sim.clone(), ID, Limits::default()).unwrap();
    let key = vec![7; 70_000];
    let data = vec![9; 300_000];
    for n in 1..=8 {
        let batch = [
            Record {
                stream: key.clone(),
                data: data.clone(),
            },
            Record {
                stream: b"b".to_vec(),
                data: vec![n],
            },
        ];
        log.append(&batch).unwrap();
        if n == 2 {
            log.sync_through(2).unwrap();
        }
    }
    log.sync_through(8).unwrap();
    drop(log);
    for _ in 0..2 {
        sim.lose_power();
        sim.reset_max_io();
        // A smaller append budget on reopen must not erase larger old batches.
        let log = open(&sim).unwrap();
        assert!(
            sim.max_io() <= 64 * 1024,
            "largest recovery I/O: {}",
            sim.max_io()
        );
        assert_eq!(log.durable(), 8);
        assert_eq!(log.read(&key, 7, 1).unwrap(), [(8, vec![data.clone()])]);
        for n in 1..=8 {
            assert_eq!(
                log.read(b"b", n - 1, 1).unwrap(),
                [(n, vec![vec![n as u8]])]
            );
        }
    }
}

#[test]
fn sync_evidence_across_a_search_window_boundary_is_not_lost() {
    for back in 1..=4 {
        let sim = Sim::new(1);
        let mut log = Log::create(sim.clone(), ID, Limits::default()).unwrap();
        // The second frame's magic straddles the end of the scan window.
        let data = vec![0; 65536 - back - 41];
        log.append(&[Record {
            stream: vec![1],
            data,
        }])
        .unwrap();
        log.sync_through(1).unwrap();
        log.append(&one("a", "proof")).unwrap();
        drop(log);
        let names = sim.names();
        sim.overwrite(&names[0], |b| b[48] ^= 1);
        sim.reset_max_io();
        assert!(matches!(
            open(&sim),
            Err(Error::CorruptHistory { position: 1 })
        ));
        assert_eq!(sim.names(), names);
        assert!(sim.max_io() <= 65536);
    }
}

#[test]
fn a_read_failure_during_recovery_is_never_a_shorter_log() {
    let sim = Sim::new(1);
    let mut log = Log::create(sim.clone(), ID, Limits::default()).unwrap();
    let data = vec![5; 200_000];
    log.append(&[Record {
        stream: b"a".to_vec(),
        data: data.clone(),
    }])
    .unwrap();
    log.sync_through(1).unwrap();
    drop(log);
    let names = sim.names();
    let original = sim.bytes(&names[0]);
    // The second payload window is read once for verification and once
    // while copying. A failed copy must never receive a published name.
    for skip in 0..=1 {
        let disk = sim.fork();
        disk.fail_read(48 + 28 + 65536, skip);
        assert!(matches!(open(&disk), Err(Error::Io(_))));
        let published: Vec<_> = disk
            .names()
            .into_iter()
            .filter(|s| s.ends_with(".wal"))
            .collect();
        assert_eq!(published, names);
        assert_eq!(disk.bytes(&names[0]), original);
        disk.lose_power();
        let recovered = open(&disk).unwrap();
        assert_eq!(recovered.durable(), 1);
        assert_eq!(
            recovered.read(b"a", 0, 1).unwrap(),
            [(1, vec![data.clone()])]
        );
    }
}

#[test]
fn interrupted_large_tail_copy_never_publishes_a_partial_batch() {
    let sim = Sim::new(1);
    let mut log = Log::create(sim.clone(), ID, Limits::default()).unwrap();
    let data = vec![3; 150_000];
    log.append(&[Record {
        stream: b"a".to_vec(),
        data: data.clone(),
    }])
    .unwrap();
    log.sync_through(1).unwrap();
    drop(log);
    let clean = sim.fork();
    let start = clean.operations();
    drop(open(&clean).unwrap());
    let steps = clean.operations() - start;
    assert!(steps > 6);
    for step in 0..steps {
        for fault in [Fault::Stop, Fault::Error] {
            let disk = sim.fork();
            disk.plan(step, fault);
            assert!(open(&disk).is_err());
            disk.lose_power();
            let recovered = open(&disk).unwrap();
            assert_eq!(
                recovered.read(b"a", 0, 1).unwrap(),
                [(1, vec![data.clone()])]
            );
        }
    }
}

#[test]
fn a_different_valid_batch_on_the_second_pass_is_never_published() {
    let written = |data| {
        let disk = Sim::new(1);
        let mut log = Log::create(disk.clone(), ID, SMALL).unwrap();
        log.append(&one("a", data)).unwrap();
        log.sync_through(1).unwrap();
        disk
    };
    let disk = written("first");
    let other = written("other");
    let names = disk.names();
    // Both frames have valid checksums, equal lengths and identical positions.
    // Verification reads from byte zero. Copying starts after the file header.
    disk.replace_read(48, other.bytes(&names[0])[48..].to_vec());
    assert!(matches!(
        open(&disk),
        Err(Error::CorruptHistory { position: 1 })
    ));
    assert_eq!(
        disk.names().iter().filter(|s| s.ends_with(".wal")).count(),
        1
    );
    let log = open(&disk).unwrap();
    assert_eq!(texts(&log, "a", 0), [(1, "first".to_string())]);
}
