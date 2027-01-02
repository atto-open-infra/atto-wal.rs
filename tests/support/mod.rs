//! A disk in memory that can stop or fail at any operation, and that forgets
//! unsynced data the way real ones do: by sector, in any order.
#![allow(dead_code)]
use atto_wal::Disk;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::rc::Rc;

const SECTOR: usize = 512;

pub struct Lcg(pub u64);
impl Lcg {
    pub fn pick(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) % n
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// The process stops during this operation.
    Stop,
    /// The operation reports an error and the process goes on.
    Error,
}

#[derive(Default, Clone)]
struct Inode {
    /// What reads return.
    cache: Vec<u8>,
    /// What survives power loss.
    disk: Vec<u8>,
    dirty: BTreeSet<usize>,
}

impl Inode {
    fn save(&mut self, sector: usize) {
        let (from, to) = (
            sector * SECTOR,
            ((sector + 1) * SECTOR).min(self.cache.len()),
        );
        if from < to {
            if self.disk.len() < to {
                self.disk.resize(to, 0);
            }
            self.disk[from..to].copy_from_slice(&self.cache[from..to]);
        }
    }
    fn save_length(&mut self) {
        self.disk.resize(self.cache.len(), 0);
    }
}

#[derive(Clone)]
struct ReadFault {
    offset: u64,
    skip: usize,
    replacement: Option<Vec<u8>>,
}

#[derive(Clone)]
struct State {
    inodes: Vec<Inode>,
    names: BTreeMap<String, usize>,
    saved_names: BTreeMap<String, usize>,
    random: u64,
    done: usize,
    plan: Option<(usize, Fault)>,
    stopped: bool,
    max_io: usize,
    read_fault: Option<ReadFault>,
}

#[derive(Clone)]
pub struct Sim(Rc<RefCell<State>>);

impl Sim {
    pub fn new(seed: u64) -> Self {
        Self(Rc::new(RefCell::new(State {
            inodes: vec![],
            names: BTreeMap::new(),
            saved_names: BTreeMap::new(),
            random: seed,
            done: 0,
            plan: None,
            stopped: false,
            max_io: 0,
            read_fault: None,
        })))
    }
    /// An independent copy of everything, including the cache.
    pub fn fork(&self) -> Self {
        Self(Rc::new(RefCell::new(self.0.borrow().clone())))
    }
    pub fn reseed(&self, seed: u64) {
        self.0.borrow_mut().random = seed;
    }
    /// Fail at the operation number `at`, counted from now.
    pub fn plan(&self, at: usize, fault: Fault) {
        let mut s = self.0.borrow_mut();
        s.plan = Some((s.done + at, fault));
    }
    pub fn reset_max_io(&self) {
        self.0.borrow_mut().max_io = 0;
    }
    pub fn max_io(&self) -> usize {
        self.0.borrow().max_io
    }
    /// Fail a read at this offset after skipping this many matching reads.
    pub fn fail_read(&self, offset: u64, skip: usize) {
        self.0.borrow_mut().read_fault = Some(ReadFault {
            offset,
            skip,
            replacement: None,
        });
    }
    pub fn replace_read(&self, offset: u64, bytes: Vec<u8>) {
        self.0.borrow_mut().read_fault = Some(ReadFault {
            offset,
            skip: 0,
            replacement: Some(bytes),
        });
    }
    pub fn operations(&self) -> usize {
        self.0.borrow().done
    }
    /// True if the planned fault has not happened.
    pub fn waiting(&self) -> bool {
        self.0.borrow().plan.is_some()
    }
    /// A new process on the same running machine. The cache is still there.
    pub fn restart(&self) {
        let mut s = self.0.borrow_mut();
        s.stopped = false;
        s.plan = None;
    }
    /// Unsynced sectors, lengths and names survive or vanish at random.
    pub fn lose_power(&self) {
        self.restart();
        let mut s = self.0.borrow_mut();
        let mut random = Lcg(s.random);
        for inode in &mut s.inodes {
            let dirty = std::mem::take(&mut inode.dirty);
            if !dirty.is_empty() && random.pick(2) == 0 {
                inode.save_length();
            }
            for sector in dirty {
                if random.pick(2) == 0 {
                    inode.save(sector);
                }
            }
            inode.cache = inode.disk.clone();
        }
        let (now, before) = (s.names.clone(), s.saved_names.clone());
        for name in now.keys().chain(before.keys()) {
            if now.get(name) != before.get(name) && random.pick(2) == 0 {
                match now.get(name) {
                    Some(inode) => s.saved_names.insert(name.clone(), *inode),
                    None => s.saved_names.remove(name),
                };
            }
        }
        s.names = s.saved_names.clone();
        s.random = random.0;
    }
    pub fn names(&self) -> Vec<String> {
        self.0.borrow().names.keys().cloned().collect()
    }
    pub fn bytes(&self, name: &str) -> Vec<u8> {
        let s = self.0.borrow();
        s.inodes[s.names[name]].cache.clone()
    }
    /// Change stored bytes behind everyone's back.
    pub fn overwrite(&self, name: &str, change: impl FnOnce(&mut Vec<u8>)) {
        let mut s = self.0.borrow_mut();
        let inode = s.names[name];
        change(&mut s.inodes[inode].cache);
        s.inodes[inode].disk = s.inodes[inode].cache.clone();
    }

    /// Lose a file for good.
    pub fn forget(&self, name: &str) {
        let mut s = self.0.borrow_mut();
        s.names.remove(name);
        s.saved_names.remove(name);
    }

    /// Decide what happens to one operation. `Err(Some(part))` means fail, and
    /// `part` picks how much of it is done first.
    fn begin(&self) -> Result<(), Option<u64>> {
        let mut s = self.0.borrow_mut();
        if s.stopped {
            return Err(None);
        }
        s.done += 1;
        match s.plan {
            Some((at, fault)) if s.done > at => {
                s.plan = None;
                s.stopped = fault == Fault::Stop;
                let mut random = Lcg(s.random);
                let part = random.pick(1 << 20);
                s.random = random.0;
                Err(Some(part))
            }
            _ => Ok(()),
        }
    }
    /// For operations that happen completely or not at all.
    fn atomic(&self, act: impl FnOnce(&mut State)) -> io::Result<()> {
        let result = self.begin();
        if matches!(result, Ok(())) || matches!(result, Err(Some(p)) if p % 2 == 1) {
            act(&mut self.0.borrow_mut());
        }
        result.map_err(|_| failure())
    }
}

fn failure() -> io::Error {
    io::Error::other("simulated")
}

impl Disk for Sim {
    type File = usize;

    fn list(&self) -> io::Result<Vec<String>> {
        Ok(self.names())
    }
    fn create(&self, name: &str) -> io::Result<usize> {
        if self.0.borrow().names.contains_key(name) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        let mut inode = 0;
        self.atomic(|s| {
            inode = s.inodes.len();
            s.inodes.push(Inode::default());
            s.names.insert(name.into(), inode);
        })?;
        Ok(inode)
    }
    fn open(&self, name: &str) -> io::Result<usize> {
        let s = self.0.borrow();
        s.names
            .get(name)
            .copied()
            .ok_or(io::ErrorKind::NotFound.into())
    }
    fn remove(&self, name: &str) -> io::Result<()> {
        assert!(self.0.borrow().names.contains_key(name), "{name}");
        self.atomic(|s| {
            s.names.remove(name);
        })
    }
    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        assert!(
            to == "ATTO.SYNC" || !self.0.borrow().names.contains_key(to),
            "{to}"
        );
        self.atomic(|s| {
            let inode = s.names.remove(from).unwrap();
            s.names.insert(to.into(), inode);
        })
    }
    fn sync_names(&self) -> io::Result<()> {
        self.atomic(|s| s.saved_names = s.names.clone())
    }
    fn size(&self, file: &usize) -> io::Result<u64> {
        Ok(self.0.borrow().inodes[*file].cache.len() as u64)
    }
    fn read(&self, file: &usize, offset: u64, length: usize) -> io::Result<Vec<u8>> {
        let mut s = self.0.borrow_mut();
        s.max_io = s.max_io.max(length);
        if let Some(fault) = &mut s.read_fault {
            if fault.offset == offset {
                if fault.skip == 0 {
                    let bytes = fault.replacement.take();
                    s.read_fault = None;
                    let bytes = bytes.ok_or_else(failure)?;
                    assert_eq!(bytes.len(), length);
                    return Ok(bytes);
                }
                fault.skip -= 1;
            }
        }
        let bytes = s.inodes[*file].cache.get(offset as usize..).unwrap_or(&[]);
        Ok(bytes
            .get(..length)
            .ok_or(io::ErrorKind::UnexpectedEof)?
            .into())
    }
    fn write(&self, file: &usize, offset: u64, bytes: &[u8]) -> io::Result<()> {
        {
            let mut s = self.0.borrow_mut();
            s.max_io = s.max_io.max(bytes.len());
        }
        let result = self.begin();
        let part = match result {
            Ok(()) => bytes.len(),
            Err(Some(part)) => part as usize % (bytes.len() + 1),
            Err(None) => 0,
        };
        let inode = &mut self.0.borrow_mut().inodes[*file];
        let (from, to) = (offset as usize, offset as usize + part);
        if part > 0 {
            if inode.cache.len() < to {
                inode.cache.resize(to, 0);
            }
            inode.cache[from..to].copy_from_slice(&bytes[..part]);
            inode.dirty.extend(from / SECTOR..=(to - 1) / SECTOR);
        }
        result.map_err(|_| failure())
    }
    fn sync(&self, file: &usize) -> io::Result<()> {
        let result = self.begin();
        let mut s = self.0.borrow_mut();
        let mut random = Lcg(s.random);
        let inode = &mut s.inodes[*file];
        match result {
            Ok(()) => {
                for sector in std::mem::take(&mut inode.dirty) {
                    inode.save(sector);
                }
                inode.save_length();
            }
            // Some sectors were saved. After an error the system forgets which
            // were not, so a later sync succeeds without saving them.
            Err(Some(_)) => {
                for sector in inode.dirty.clone() {
                    if random.pick(2) == 0 {
                        inode.save(sector);
                        inode.dirty.remove(&sector);
                    }
                }
                if !s.stopped {
                    s.inodes[*file].dirty.clear();
                }
            }
            Err(None) => {}
        }
        s.random = random.0;
        result.map_err(|_| failure())
    }
}
