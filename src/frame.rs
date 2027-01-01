//! Bytes of a segment file: one header, then frames without gaps.
use crate::Record;

pub const HEADER: usize = 48;
pub const FRAME: usize = 28;
const FILE_MAGIC: &[u8; 8] = b"ATTOWAL1";
const FRAME_MAGIC: &[u8; 4] = b"AWF1";

pub type LogId = [u8; 16];

/// A segment's identity. Everything before `first` was synced before the file
/// was created.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    pub generation: u64,
    pub first: u64,
}

impl Header {
    pub fn name(&self) -> String {
        format!("{:016x}-{:016x}.wal", self.generation, self.first)
    }

    pub fn from_name(name: &str) -> Option<Self> {
        let (generation, first) = name.strip_suffix(".wal")?.split_once('-')?;
        let header = Self {
            generation: u64::from_str_radix(generation, 16).ok()?,
            first: u64::from_str_radix(first, 16).ok()?,
        };
        (header.name() == name).then_some(header)
    }

    pub fn encode(&self, id: &LogId) -> Vec<u8> {
        let mut out = FILE_MAGIC.to_vec();
        out.extend(id);
        out.extend(self.generation.to_be_bytes());
        out.extend(self.first.to_be_bytes());
        out.extend([0; 4]);
        out.extend(crc32fast::hash(&out).to_be_bytes());
        out
    }

    pub fn decode(bytes: &[u8]) -> Option<(LogId, Self)> {
        let bytes = bytes.get(..HEADER)?;
        let sum = u32::from_be_bytes(bytes[44..].try_into().ok()?);
        if &bytes[..8] != FILE_MAGIC || crc32fast::hash(&bytes[..44]) != sum {
            return None;
        }
        let header = Self {
            generation: word(bytes, 24),
            first: word(bytes, 32),
        };
        Some((bytes[8..24].try_into().ok()?, header))
    }
}

/// Where one whole frame is in its file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Frame {
    pub position: u64,
    /// The highest position known to be synced when this was written.
    pub synced: u64,
    pub offset: usize,
    pub length: usize,
}

impl Frame {
    pub fn end(&self) -> usize {
        self.offset + self.length
    }
}

pub fn encode(id: &LogId, position: u64, synced: u64, batch: &[Record]) -> Vec<u8> {
    let mut body = (batch.len() as u32).to_be_bytes().to_vec();
    for record in batch {
        for part in [&record.stream, &record.data] {
            body.extend((part.len() as u32).to_be_bytes());
            body.extend(part);
        }
    }
    let mut out = FRAME_MAGIC.to_vec();
    out.extend((body.len() as u32).to_be_bytes());
    out.extend(position.to_be_bytes());
    out.extend(synced.to_be_bytes());
    out.extend(checksum(id, &out, &body).to_be_bytes());
    out.extend(body);
    out
}

/// The log's identity is part of the sum, so a frame of another log is invalid.
fn checksum(id: &LogId, head: &[u8], body: &[u8]) -> u32 {
    let mut sum = crc32fast::Hasher::new();
    sum.update(id);
    sum.update(head);
    sum.update(body);
    sum.finalize()
}

/// The valid frame that starts at `offset`, if there is one.
pub fn at(id: &LogId, bytes: &[u8], offset: usize) -> Option<Frame> {
    let rest = bytes.get(offset..)?;
    if rest.len() < FRAME || &rest[..4] != FRAME_MAGIC {
        return None;
    }
    let length = u32::from_be_bytes(rest[4..8].try_into().ok()?) as usize;
    let body = rest[FRAME..].get(..length)?;
    let sum = u32::from_be_bytes(rest[24..28].try_into().ok()?);
    (checksum(id, &rest[..24], body) == sum).then(|| Frame {
        position: word(rest, 8),
        synced: word(rest, 16),
        offset,
        length: FRAME + length,
    })
}

/// Any valid frame at or after `offset`, found by searching every byte.
pub fn search<'a>(
    id: &'a LogId,
    bytes: &'a [u8],
    offset: usize,
) -> impl Iterator<Item = Frame> + 'a {
    (offset..bytes.len()).filter_map(|at_byte| at(id, bytes, at_byte))
}

/// The records of a frame that `at` accepted.
pub fn records(frame: &[u8]) -> Option<Vec<Record>> {
    let (count, mut rest) = frame.get(FRAME..)?.split_first_chunk()?;
    if *count == [0; 4] {
        return None;
    }
    let mut item = || {
        let (length, body) = rest.split_first_chunk()?;
        let (item, after) = body.split_at_checked(u32::from_be_bytes(*length) as usize)?;
        rest = after;
        Some(item.to_vec())
    };
    let mut out = vec![];
    for _ in 0..u32::from_be_bytes(*count) {
        let stream = item()?;
        out.push(Record {
            stream,
            data: item()?,
        });
    }
    rest.is_empty().then_some(out)
}

fn word(bytes: &[u8], at: usize) -> u64 {
    u64::from_be_bytes(bytes[at..at + 8].try_into().unwrap())
}
