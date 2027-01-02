//! One durable log that many streams on a node share. The rules are in
//! docs/CONTRACT.md. Calls block on disk, so keep them off scheduler threads.

mod disk;
mod frame;
mod recover;
mod watermark;
pub use recover::Recovery;

pub use disk::{Directory, Disk};
pub use frame::LogId;

use frame::{Frame, Header, HEADER};
use recover::Index;
use std::collections::{BTreeMap, HashMap};
use std::io;
use std::ops::Bound;

#[derive(Debug)]
pub enum Error {
    /// No log is here. A node that expected one has lost its history.
    Missing,
    /// `create` found an existing log.
    Exists,
    /// The files belong to a log with another ID.
    WrongLog,
    /// History is inconsistent. Published segments are unchanged.
    CorruptHistory {
        position: u64,
    },
    /// The disk limit is reached. Nothing was written.
    Full,
    /// A size or count is outside the limits. Nothing was written.
    Limit,
    /// An earlier write or sync failed. Drop this log and open it again.
    Failed,
    /// The sync failed. Batches after `durable` may or may not survive.
    OutcomeUnknown {
        durable: u64,
        cause: io::Error,
    },
    /// Records up to here were removed on purpose.
    Trimmed {
        first: u64,
    },
    Io(io::Error),
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Missing => write!(f, "no log here"),
            Self::Exists => write!(f, "a log already exists here"),
            Self::WrongLog => write!(f, "files of another log"),
            Self::CorruptHistory { position } => write!(f, "corrupt history at {position}"),
            Self::Full => write!(f, "log is full"),
            Self::Limit => write!(f, "limit exceeded"),
            Self::Failed => write!(f, "log failed earlier and must be opened again"),
            Self::OutcomeUnknown { durable, cause } => {
                write!(f, "sync failed after {durable}: {cause}")
            }
            Self::Trimmed { first } => write!(f, "history starts at {first}"),
            Self::Io(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for Error {}

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// Start a new file once the current one has this many bytes.
    pub segment: u64,
    /// Bytes on disk. `append` returns `Full` rather than pass it.
    pub total: u64,
    /// Bytes in one batch.
    pub batch: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            segment: 64 << 20,
            total: 4 << 30,
            batch: 4 << 20,
        }
    }
}

/// Opaque bytes for one stream: an actor, a Raft group, a coordinator.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    pub stream: Vec<u8>,
    pub data: Vec<u8>,
}

/// Ending of a file that is not complete yet.
const TEMPORARY: &str = ".new";

struct Segment<F> {
    header: Header,
    file: F,
    /// Bytes in the file. The next frame goes here.
    size: u64,
    /// Position of the last frame, or `first - 1` if there is none.
    last: u64,
}

/// Where a frame is: which segment generation, and which bytes.
#[derive(Clone, Copy)]
struct Place {
    generation: u64,
    offset: u64,
    length: usize,
}

pub struct Log<D: Disk> {
    disk: D,
    id: LogId,
    limits: Limits,
    /// Oldest first, never empty.
    segments: Vec<Segment<D::File>>,
    /// Frames of each stream, by position.
    index: HashMap<Vec<u8>, BTreeMap<u64, Place>>,
    readers: BTreeMap<String, u64>,
    durable: u64,
    failed: bool,
    guarded: bool,
}

impl<D: Disk> Log<D> {
    /// Start a new log. Use a random ID, and do not show it to guest code.
    pub fn create(disk: D, id: LogId, limits: Limits) -> Result<Self> {
        Self::create_inner(disk, id, limits, false)
    }

    /// Start a log with a separate synced high-water mark. Reopen with
    /// Recovery::guarded() so even loss of the marker itself is detected.
    pub fn create_guarded(disk: D, id: LogId, limits: Limits) -> Result<Self> {
        Self::create_inner(disk, id, limits, true)
    }

    fn create_inner(disk: D, id: LogId, limits: Limits, guarded: bool) -> Result<Self> {
        // Opening publishes a new segment. An unsuccessful create must not
        // recover, clean up or otherwise change an existing log.
        let names = disk.list()?;
        if names.iter().any(|name| {
            Header::from_name(name).is_some()
                || name == watermark::NAME
                || (guarded && name == watermark::TEMP)
        }) {
            return Err(Error::Exists);
        }
        if limits.total < HEADER as u64 {
            return Err(Error::Full);
        }
        remove_temps(&disk, &names)?;
        let segments = vec![new_segment(&disk, &id, 1, 1, |_| Ok(0))?];
        if guarded {
            watermark::publish(&disk, &id, 0)?;
        }
        Ok(Self::with(
            disk,
            id,
            limits,
            segments,
            Index::new(),
            guarded,
        ))
    }

    /// The last position that is safe against power loss.
    pub fn durable(&self) -> u64 {
        self.durable
    }

    /// The last position written, durable or not.
    pub fn last(&self) -> u64 {
        self.active().last
    }

    /// Bytes of records and headers on disk.
    pub fn size(&self) -> u64 {
        self.segments.iter().map(|s| s.size).sum()
    }

    /// Write one batch, all of it or none. This is not durable yet: report
    /// success only after `sync_through` returns for this position.
    pub fn append(&mut self, batch: &[Record]) -> Result<u64> {
        self.usable()?;
        let bytes = batch
            .iter()
            .try_fold(0usize, |sum, r| {
                sum.checked_add(8)?
                    .checked_add(r.stream.len())?
                    .checked_add(r.data.len())
            })
            .ok_or(Error::Limit)?;
        // The encoded body includes a four-byte count and must fit a u32.
        if batch.is_empty() || bytes > self.limits.batch || bytes > u32::MAX as usize - 4 {
            return Err(Error::Limit);
        }
        let turn = self.active().size >= self.limits.segment;
        let overhead = frame::FRAME + 4 + if turn { HEADER } else { 0 };
        let extra = bytes.checked_add(overhead).ok_or(Error::Limit)?;
        if extra as u64 > self.limits.total.saturating_sub(self.size()) {
            return Err(Error::Full);
        }
        // Reserve a successor for recovery, including after the last rotation.
        if self.last() >= u64::MAX - 1 || (turn && self.active().header.generation >= u64::MAX - 1)
        {
            return Err(Error::Limit);
        }
        self.failed = true;
        if turn {
            self.rotate()?;
        }
        let position = self.last() + 1;
        let frame = frame::encode(&self.id, position, self.durable, batch);
        let active = self.segments.last_mut().expect("never empty");
        self.disk.write(&active.file, active.size, &frame)?;
        let place = Place {
            generation: active.header.generation,
            offset: active.size,
            length: frame.len(),
        };
        active.size += frame.len() as u64;
        active.last = position;
        for record in batch {
            let stream = self.index.entry(record.stream.clone()).or_default();
            stream.insert(position, place);
        }
        self.failed = false;
        Ok(position)
    }

    /// Make everything up to `position` durable. One disk sync covers every
    /// batch written so far, so callers that waited together share it.
    pub fn sync_through(&mut self, position: u64) -> Result<u64> {
        self.usable()?;
        if position > self.last() {
            return Err(Error::Limit);
        }
        if position > self.durable {
            self.sync()?;
        }
        Ok(self.durable)
    }

    /// Durable batches of one stream after `after`, oldest first, at most
    /// `limit` of them.
    pub fn read(
        &self,
        stream: &[u8],
        after: u64,
        limit: usize,
    ) -> Result<Vec<(u64, Vec<Vec<u8>>)>> {
        self.usable()?;
        let first = self.first();
        if after.saturating_add(1) < first {
            return Err(Error::Trimmed { first });
        }
        let mut out = vec![];
        let Some(places) = self.index.get(stream) else {
            return Ok(out);
        };
        let visible = places
            .range((Bound::Excluded(after), Bound::Unbounded))
            .take(limit);
        for (&position, place) in visible.take_while(|(p, _)| **p <= self.durable) {
            let damaged = Error::CorruptHistory { position };
            let segment = self
                .segments
                .iter()
                .find(|s| s.header.generation == place.generation)
                .expect("indexed segments exist");
            let bytes = self.disk.read(&segment.file, place.offset, place.length)?;
            let records = frame::at(&self.id, &bytes, 0)
                .filter(|f| f.position == position)
                .and_then(|_| frame::records(&bytes))
                .ok_or(damaged)?;
            let ours = records.into_iter().filter(|r| r.stream == stream);
            out.push((position, ours.map(|r| r.data).collect()));
        }
        Ok(out)
    }

    /// Positions before this one have been trimmed.
    pub fn first(&self) -> u64 {
        self.segments[0].header.first
    }

    /// Declare that `reader` still needs everything after `position`. Readers
    /// are not stored: register them all again after `open`, before `trim`.
    pub fn retain(&mut self, reader: &str, position: u64) -> Result<()> {
        self.usable()?;
        if position > self.durable {
            return Err(Error::Limit);
        }
        if position.saturating_add(1) < self.first() {
            return Err(Error::Trimmed {
                first: self.first(),
            });
        }
        self.readers.insert(reader.into(), position);
        Ok(())
    }

    /// This reader needs nothing any more.
    pub fn release(&mut self, reader: &str) {
        self.readers.remove(reader);
    }

    /// Remove whole files that no reader needs. Without readers it removes
    /// nothing. Returns the first position that is left.
    pub fn trim(&mut self) -> Result<u64> {
        self.usable()?;
        let needed = self.readers.values().min().copied().unwrap_or(0);
        while self.segments.len() > 1 && self.segments[0].last <= needed.min(self.durable) {
            self.failed = true;
            // One at a time and in order, so a crash cannot leave a hole.
            self.disk.remove(&self.segments[0].header.name())?;
            self.disk.sync_names()?;
            self.failed = false;
            let gone = self.segments.remove(0).header.generation;
            self.index.retain(|_, places| {
                places.retain(|_, place| place.generation != gone);
                !places.is_empty()
            });
        }
        Ok(self.first())
    }

    fn with(
        disk: D,
        id: LogId,
        limits: Limits,
        segments: Vec<Segment<D::File>>,
        index: Index,
        guarded: bool,
    ) -> Self {
        Self {
            durable: segments.last().expect("never empty").last,
            disk,
            id,
            limits,
            segments,
            index,
            readers: BTreeMap::new(),
            guarded,
            failed: false,
        }
    }

    fn active(&self) -> &Segment<D::File> {
        self.segments.last().expect("never empty")
    }

    fn usable(&self) -> Result<()> {
        match self.failed {
            true => Err(Error::Failed),
            false => Ok(()),
        }
    }

    /// A failed sync is final. The system may already have dropped the data,
    /// so a second sync could succeed without saving it.
    fn sync(&mut self) -> Result<()> {
        let through = self.last();
        let result = self.disk.sync(&self.active().file).and_then(|()| {
            if self.guarded && through > self.durable {
                watermark::publish(&self.disk, &self.id, through)?;
            }
            Ok(())
        });
        if let Err(cause) = result {
            self.failed = true;
            return Err(Error::OutcomeUnknown {
                durable: self.durable,
                cause,
            });
        }
        self.durable = through;
        Ok(())
    }

    /// The old file is synced before the new one exists. Recovery relies on it.
    fn rotate(&mut self) -> Result<()> {
        self.sync()?;
        let generation = self.active().header.generation + 1;
        let segment = new_segment(&self.disk, &self.id, generation, self.durable + 1, |_| {
            Ok(0)
        })?;
        self.segments.push(segment);
        Ok(())
    }
}

fn remove_temps<D: Disk>(disk: &D, names: &[String]) -> io::Result<()> {
    for name in names {
        if name
            .strip_suffix(TEMPORARY)
            .and_then(Header::from_name)
            .is_some()
        {
            disk.remove(name)?;
        }
    }
    Ok(())
}

/// Fill a new file after its header. It is complete and synced before it gets its
/// name, and the name is synced before anything is appended.
fn new_segment<D: Disk>(
    disk: &D,
    id: &LogId,
    generation: u64,
    first: u64,
    fill: impl FnOnce(&D::File) -> Result<u64>,
) -> Result<Segment<D::File>> {
    let header = Header { generation, first };

    let temporary = header.name() + TEMPORARY;
    let file = disk.create(&temporary)?;
    disk.write(&file, 0, &header.encode(id))?;
    let size = HEADER as u64 + fill(&file)?;
    disk.sync(&file)?;
    disk.rename(&temporary, &header.name())?;
    disk.sync_names()?;
    Ok(Segment {
        header,
        file,
        size,
        last: first - 1,
    })
}
