//! Stop or fail at every disk operation, then check what the log kept.
mod support;
use atto_wal::{Error, Limits, Log, LogId, Record};
use support::{Fault, Lcg, Sim};

const ID: LogId = *b"0123456789abcdef";
const LIMITS: Limits = Limits {
    segment: 1500,
    total: 1 << 20,
    batch: 4096,
};

type Batch = Vec<Record>;

/// What the caller was told, against which every recovery is checked.
#[derive(Clone, Default)]
struct Told {
    /// Every batch written, by position. Index 0 is position 1.
    written: Vec<Batch>,
    durable: u64,
    trimmed: u64,
}

fn batch(random: &mut Lcg, number: usize) -> Batch {
    (0..1 + random.pick(3))
        .map(|n| Record {
            stream: vec![b'a' + random.pick(3) as u8],
            data: format!("{number}.{n}")
                .into_bytes()
                .into_iter()
                .chain(std::iter::repeat_n(n as u8, random.pick(600) as usize))
                .collect(),
        })
        .collect()
}

/// Use the log until it fails or `steps` are done.
fn work(log: &mut Log<Sim>, told: &mut Told, random: &mut Lcg, steps: usize) -> bool {
    for _ in 0..steps {
        let result = match random.pick(10) {
            0..=5 => {
                let next = batch(random, told.written.len());
                told.written.push(next.clone());
                log.append(&next).map(|position| {
                    assert_eq!(position, told.written.len() as u64);
                })
            }
            6..=8 => log
                .sync_through(told.written.len() as u64)
                .map(|durable| told.durable = durable),
            _ => {
                let position = random.pick(told.durable + 1);
                // The reader may already be past this point.
                if position >= told.trimmed {
                    log.retain("reader", position).unwrap();
                }
                let trimmed = log.trim();
                if trimmed.is_ok() && position >= told.trimmed {
                    assert!(log.first() <= position + 1, "trimmed too much");
                }
                // A failed trim may have removed files.
                told.trimmed = told.trimmed.max(position);
                trimmed.map(drop)
            }
        };
        match result {
            Ok(()) => {}
            Err(Error::Io(_) | Error::OutcomeUnknown { .. }) => {
                assert!(matches!(log.append(&told.written[0]), Err(Error::Failed)));
                assert!(matches!(log.sync_through(0), Err(Error::Failed)));
                assert!(matches!(log.read(b"a", 0, 1), Err(Error::Failed)));
                return false;
            }
            Err(other) => panic!("{other:?}"),
        }
    }
    true
}

/// The log holds whole batches, in order, and all that were reported durable.
fn check(log: &Log<Sim>, told: &mut Told, context: &str) {
    let end = log.durable();
    assert!(
        end >= told.durable,
        "{context}: lost {end} of {}",
        told.durable
    );
    assert!(end <= told.written.len() as u64, "{context}: invented");
    assert_eq!(end, log.last(), "{context}");
    let start = log.first() - 1;
    assert!(
        start <= told.trimmed,
        "{context}: history starts at {start}"
    );
    for stream in [b"a", b"b", b"c"] {
        let found = log.read(stream, start, usize::MAX).unwrap();
        let ours = |b: &Batch| -> Vec<_> {
            let mine = b.iter().filter(|r| r.stream == stream);
            mine.map(|r| r.data.clone()).collect()
        };
        let expected: Vec<_> = (start + 1..=end)
            .map(|p| (p, ours(&told.written[p as usize - 1])))
            .filter(|(_, records)| !records.is_empty())
            .collect();
        assert!(found == expected, "{context}: wrong records");
    }
    told.written.truncate(end as usize);
    told.durable = end;
}

fn open(sim: &Sim) -> Result<Log<Sim>, Error> {
    Log::open(sim.clone(), ID, LIMITS).map_err(|(_, e)| e)
}

/// After the first fault: recover, with a second fault at each of recovery's
/// own operations, then go on working and lose power again.
fn recover(sim: &Sim, told: &Told, created: bool, seed: u64, context: &str) -> usize {
    let mut tried = 0;
    for second in 0.. {
        let sim = sim.fork();
        let mut told = told.clone();
        let fault = [Fault::Stop, Fault::Error][second % 2];
        sim.plan(second / 2, fault);
        let first_try = open(&sim);
        let finished = sim.waiting();
        if let Ok(log) = &first_try {
            check(log, &mut told, context);
        }
        if !finished {
            assert!(
                first_try.is_err(),
                "{context}: a failed recovery was served"
            );
            drop(first_try);
            match seed % 2 {
                0 => sim.restart(),
                _ => sim.lose_power(),
            }
        } else {
            drop(first_try);
            sim.restart();
        }
        let mut log = match open(&sim) {
            Err(Error::Missing) if !created => {
                Log::create(sim.clone(), ID, LIMITS).expect("create again")
            }
            other => other.unwrap_or_else(|e| panic!("{context} then {second}: {e:?}")),
        };
        check(&log, &mut told, context);
        assert!(work(&mut log, &mut told, &mut Lcg(seed + 99), 12));
        drop(log);
        sim.lose_power();
        check(&open(&sim).unwrap(), &mut told, context);
        tried += 1;
        if finished {
            return tried;
        }
    }
    unreachable!()
}

fn every_operation(seed: u64) {
    let steps = 45;
    let run = |plan: Option<(usize, Fault)>| {
        let sim = Sim::new(seed);
        if let Some((at, fault)) = plan {
            sim.plan(at, fault);
        }
        let mut told = Told::default();
        let mut random = Lcg(seed);
        let created = match Log::create(sim.clone(), ID, LIMITS) {
            Ok(mut log) => {
                work(&mut log, &mut told, &mut random, steps);
                true
            }
            Err(_) => false,
        };
        (sim, told, created)
    };
    let total = run(None).0.operations();
    let mut tried = 0;
    for at in 0..total {
        for fault in [Fault::Stop, Fault::Error] {
            let (sim, told, created) = run(Some((at, fault)));
            assert!(!sim.waiting());
            for (n, power) in [false, true, true].into_iter().enumerate() {
                let sim = sim.fork();
                let seed = seed * 1000 + at as u64 * 10 + n as u64;
                if power {
                    // A different choice of what survives each time.
                    sim.reseed(seed);
                    sim.lose_power();
                } else {
                    sim.restart();
                }
                let context = format!("seed {seed} {fault:?} at {at}, power {power}");
                tried += recover(&sim, &told, created, seed, &context);
            }
        }
    }
    println!("seed {seed}: {total} operations, {tried} recoveries");
    assert!(total > 60 && tried > 1000);
}

macro_rules! seeds {
    ($($name:ident $seed:literal)*) => { $(#[test] fn $name() { every_operation($seed) })* };
}
// Separate tests, so they run in parallel.
seeds!(seed_1 1 seed_2 2 seed_3 3 seed_4 4 seed_5 5 seed_6 6 seed_7 7 seed_8 8);

/// Faults follow each other at random, also during recovery, with and without
/// power loss in between.
fn chains(seed: u64) {
    let mut random = Lcg(seed);
    let mut most = 0;
    for _ in 0..1500 {
        let sim = Sim::new(random.pick(1 << 30));
        let mut log = Log::create(sim.clone(), ID, LIMITS).unwrap();
        let mut told = Told::default();
        let mut history = vec![];
        for _ in 0..4 {
            if random.pick(4) > 0 {
                let fault = [Fault::Stop, Fault::Error][random.pick(2) as usize];
                sim.plan(random.pick(25) as usize, fault);
            }
            let steps = random.pick(12) as usize;
            work(&mut log, &mut told, &mut random, steps);
            drop(log);
            let mut faults = 0;
            log = loop {
                match random.pick(2) {
                    0 => sim.restart(),
                    _ => sim.lose_power(),
                }
                if random.pick(4) > 0 {
                    let fault = [Fault::Stop, Fault::Error][random.pick(2) as usize];
                    let at = random.pick(9) as usize;
                    sim.plan(at, fault);
                    history.push((fault, at));
                }
                match open(&sim) {
                    Ok(log) => break log,
                    Err(Error::Io(_)) => faults += 1,
                    Err(e) => panic!("seed {seed} {history:?}: {e:?}"),
                }
            };
            sim.restart();
            most = most.max(faults);
            check(&log, &mut told, &format!("seed {seed} {history:?}"));
        }
    }
    assert!(most > 5, "{most}");
}

macro_rules! chains {
    ($($name:ident $seed:literal)*) => { $(#[test] fn $name() { chains($seed) })* };
}
chains!(chain_1 1 chain_2 2 chain_3 3 chain_4 4);
