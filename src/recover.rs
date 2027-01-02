//! Opening a log after any kind of stop.
//!
//! What a file shows is not proof that it is on the disk: after a failed sync,
//! or a stop before one, the system can show bytes it will later lose. So this
//! copies every record that nothing proves durable to a new file, and syncs it,
//! before anyone sees them. It never changes an existing file.
//!
//! A file gets its real name only once it is complete and synced. From its
//! first position on, it replaces whatever older files hold.
use crate::*;

/// One file as found.
struct Found<F> {
    header: Header,
    file: F,
    size: u64,
    frames: Vec<Frame>,
    /// Which streams each frame holds, as (index in `frames`, stream).
    streams: Vec<(usize, Vec<u8>)>,
}

impl<F> Found<F> {
    fn last(&self) -> u64 {
        self.header.first - 1 + self.frames.len() as u64
    }

    /// Split off the frames from `position` on.
    fn split(&mut self, position: u64) -> (Vec<Frame>, Vec<(usize, Vec<u8>)>) {
        let keep = usize::try_from(position - self.header.first).unwrap_or(usize::MAX);
        let keep = keep.min(self.frames.len());
        let at = self.streams.partition_point(|(frame, _)| *frame < keep);
        let mut streams = self.streams.split_off(at);
        streams.iter_mut().for_each(|(frame, _)| *frame -= keep);
        (self.frames.split_off(keep), streams)
    }
}

pub(crate) type Index = HashMap<Vec<u8>, BTreeMap<u64, Place>>;

/// Admission limits for rebuilding the index. Count even superseded files
/// and duplicate keys, before allocating them. Independent of append limits.
#[derive(Clone, Copy, Debug)]
pub struct Recovery {
    pub require_watermark: bool,
    pub max_segments: usize,
    pub max_records: usize,
    pub max_key_bytes: usize,
}

impl Default for Recovery {
    fn default() -> Self {
        Self {
            require_watermark: false,
            max_segments: usize::MAX,
            max_records: usize::MAX,
            max_key_bytes: usize::MAX,
        }
    }
}

impl Recovery {
    pub fn guarded() -> Self {
        Self {
            require_watermark: true,
            ..Self::default()
        }
    }
}

impl<D: Disk> Log<D> {
    /// Open an existing log. Every batch ever reported durable is there, or
    /// this fails. Later batches may be there too, each one whole.
    /// On failure the disk is returned.
    pub fn open(disk: D, id: LogId, limits: Limits) -> std::result::Result<Self, (D, Error)> {
        Self::open_with(disk, id, limits, Recovery::default())
    }

    /// A present watermark is always enforced. Require it explicitly when
    /// opening an installation known to have been created with create_guarded.
    pub fn open_with(
        disk: D,
        id: LogId,
        limits: Limits,
        options: Recovery,
    ) -> std::result::Result<Self, (D, Error)> {
        match recover(&disk, &id, options) {
            Ok((segments, index, guarded)) => {
                Ok(Self::with(disk, id, limits, segments, index, guarded))
            }
            Err(error) => Err((disk, error)),
        }
    }
}

type Recovered<F> = (Vec<Segment<F>>, Index, bool);

fn recover<D: Disk>(disk: &D, id: &LogId, mut budget: Recovery) -> Result<Recovered<D::File>> {
    let names = disk.list()?;
    let mark = if names.iter().any(|s| s == watermark::NAME) {
        Some(watermark::read(disk, id)?)
    } else if budget.require_watermark {
        return Err(Error::Missing);
    } else {
        None
    };
    let mut headers = Vec::new();
    for header in names.iter().filter_map(|n| Header::from_name(n)) {
        if headers.len() == budget.max_segments {
            return Err(Error::Limit);
        }
        headers.push(header);
    }
    headers.sort_by_key(|h| h.generation);
    let newest = headers.last().ok_or(Error::Missing)?.generation;
    let generation = newest.checked_add(1).ok_or(Error::Limit)?;
    for pair in headers.windows(2) {
        if pair[0].generation == pair[1].generation || pair[0].first > pair[1].first {
            return Err(Error::CorruptHistory {
                position: pair[1].first,
            });
        }
    }
    let mut found: Vec<Found<D::File>> = vec![];
    let mut replaced = vec![];
    for header in headers {
        let file = load(disk, id, header, &mut budget)?;
        // The newer file has everything from its first position on.
        while let Some(older) = found.pop_if(|older| older.header.first >= header.first) {
            replaced.push(older.header.name());
        }
        if let Some(older) = found.last_mut() {
            older.split(header.first);
            // It was only created once everything before it was synced.
            if older.last() + 1 != header.first {
                return Err(Error::CorruptHistory {
                    position: older.last() + 1,
                });
            }
        }
        found.push(file);
    }
    let newest_file = found.last_mut().expect("there is a header");
    let last = newest_file.last();
    // Check the floor before cleanup or publishing any replacement.
    if mark.is_some_and(|through| last < through) {
        return Err(Error::CorruptHistory { position: last + 1 });
    }
    let end = newest_file.frames.last().map_or(HEADER, Frame::end);
    // Later frames may prove that the damaged one had been synced.
    if Window::new(disk, &newest_file.file, newest_file.size).proves_gap(id, end, last)? {
        return Err(Error::CorruptHistory { position: last + 1 });
    }

    // A frame records what was durable when it was written, and so does a
    // file. The rest is doubtful, even if it can be read.
    let synced = newest_file.frames.iter().map(|f| f.synced).max();
    let proven = synced.unwrap_or(0).max(newest_file.header.first - 1);
    let (mut frames, streams) = newest_file.split(proven + 1);
    remove_temps(disk, &names)?;
    let copy = new_segment(disk, id, generation, proven + 1, |out| {
        let mut input = Window::new(disk, &newest_file.file, newest_file.size);
        // Coalesce small frames. Otherwise a long unsynced tail needs two
        // writes per record on every restart.
        let mut pending = Vec::new();
        let mut dest = HEADER;
        for f in &mut frames {
            let start = dest + pending.len();
            let seen = input.verify(id, f.offset, |chunk| {
                if pending.len() + chunk.len() > WINDOW && !pending.is_empty() {
                    disk.write(out, dest as u64, &pending)?;
                    dest += pending.len();
                    pending.clear();
                }
                if chunk.len() == WINDOW {
                    disk.write(out, dest as u64, chunk)?;
                    dest += chunk.len();
                } else {
                    pending.extend_from_slice(chunk);
                }
                Ok(())
            })?;
            // A read error or a change between passes leaves only a temp file.
            if seen != Some(*f) {
                return Err(Error::CorruptHistory {
                    position: f.position,
                });
            }
            f.offset = start;
        }
        if !pending.is_empty() {
            disk.write(out, dest as u64, &pending)?;
            dest += pending.len();
        }
        Ok((dest - HEADER) as u64)
    })?;
    if let Some(through) = mark {
        if names.iter().any(|s| s == watermark::TEMP) {
            disk.remove(watermark::TEMP)?;
        }
        // open makes even complete but previously uncertain frames durable.
        // new_segment synced the data and namespace before this publication.
        if last > through {
            watermark::publish(disk, id, last)?;
        }
    }
    // Only now is nothing needed from the files it replaces. If power loss
    // brings one back, the newer file still replaces it.
    let empty = found.pop_if(|f| f.frames.is_empty());
    replaced.extend(empty.map(|f| f.header.name()));
    for name in &replaced {
        disk.remove(name)?;
    }
    found.push(Found {
        header: copy.header,
        file: copy.file,
        size: copy.size,
        frames,
        streams,
    });

    let mut index = Index::new();
    let mut segments = vec![];
    for file in found {
        let last = file.last();
        for (at, stream) in file.streams {
            let f = file.frames[at];
            let place = Place {
                generation: file.header.generation,
                offset: f.offset as u64,
                length: f.length,
            };
            index.entry(stream).or_default().insert(f.position, place);
        }
        segments.push(Segment {
            header: file.header,
            file: file.file,
            size: file.size,
            last,
        });
    }
    Ok((segments, index, mark.is_some()))
}

/// Read one file and its consecutive valid frames.
fn load<D: Disk>(
    disk: &D,
    id: &LogId,
    name: Header,
    budget: &mut Recovery,
) -> Result<Found<D::File>> {
    let file = disk.open(&name.name())?;
    let size = disk.size(&file)?;
    isize::try_from(size).map_err(|_| Error::Limit)?;
    let mut input = Window::new(disk, &file, size);
    let damaged = |position| Error::CorruptHistory { position };
    if size < HEADER as u64 {
        return Err(damaged(name.first));
    }
    match Header::decode(input.get(0, HEADER)?) {
        Some((owner, _)) if owner != *id => return Err(Error::WrongLog),
        Some((_, header)) if header == name && header.generation > 0 && header.first > 0 => {}
        _ => return Err(damaged(name.first)),
    }
    let (mut frames, mut streams) = (vec![], vec![]);
    let mut offset = HEADER;
    while let Some(f) = input.verify(id, offset, |_| Ok(()))? {
        // A checksum-valid frame at the wrong position, or one claiming
        // its own sync, cannot be an interrupted append.
        let expected = name.first + frames.len() as u64;
        if f.position != expected || f.position == u64::MAX || f.synced >= f.position {
            return Err(damaged(expected));
        }
        input.streams(f, budget, |stream| streams.push((frames.len(), stream)))?;
        offset = f.end();
        frames.push(f);
    }
    let found = Found {
        header: name,
        file,
        size,
        frames,
        streams,
    };
    Ok(found)
}

/// Limit the payload buffer even on a corrupt length or a large segment.
/// The stream keys and frame locations are retained in the index.
const WINDOW: usize = 64 * 1024;
struct Window<'a, D: Disk> {
    disk: &'a D,
    file: &'a D::File,
    size: usize,
    start: usize,
    bytes: Vec<u8>,
}

impl<'a, D: Disk> Window<'a, D> {
    fn new(disk: &'a D, file: &'a D::File, size: u64) -> Self {
        Self {
            disk,
            file,
            size: size as usize,
            start: 0,
            bytes: vec![],
        }
    }

    /// The caller has checked the range against the enclosing frame or file.
    fn get(&mut self, at: usize, len: usize) -> Result<&[u8]> {
        debug_assert!(len <= WINDOW && at + len <= self.size);
        if at < self.start || at + len > self.start + self.bytes.len() {
            self.bytes = self
                .disk
                .read(self.file, at as u64, WINDOW.min(self.size - at))?;
            self.start = at;
        }
        let offset = at - self.start;
        self.bytes
            .get(offset..offset + len)
            .ok_or_else(|| Error::Io(io::ErrorKind::UnexpectedEof.into()))
    }

    /// Visit the raw bytes while verifying. A visitor can only write to an
    /// unpublished file. A missing or torn frame is distinct from a disk error.
    fn verify(
        &mut self,
        id: &LogId,
        at: usize,
        mut visit: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<Option<Frame>> {
        let available = self.size - at;
        if available < frame::FRAME {
            return Ok(None);
        }
        let head = self.get(at, frame::FRAME)?;
        let Some(f) = frame::prefix(head, at).filter(|f| f.length <= available) else {
            return Ok(None);
        };
        let mut sum = crc32fast::Hasher::new();
        sum.update(id);
        sum.update(&head[..24]);
        visit(head)?;
        let mut pos = at + frame::FRAME;
        while pos < f.end() {
            let chunk = self.get(pos, WINDOW.min(f.end() - pos))?;
            sum.update(chunk);
            visit(chunk)?;
            pos += chunk.len();
        }
        Ok((sum.finalize() == f.checksum).then_some(f))
    }

    /// Keep three bytes of overlap so a frame marker split across reads is
    /// visible. A false marker must not hide a later proof inside its extent.
    fn proves_gap(&mut self, id: &LogId, mut pos: usize, last: u64) -> Result<bool> {
        // Check candidates in a separate window so each false marker
        // does not force the search to re-read the rest of its block.
        let mut probe = Window::new(self.disk, self.file, self.size as u64);
        let magic = frame::FRAME_MAGIC;
        while self.size - pos >= frame::FRAME {
            let chunk = self.get(pos, WINDOW.min(self.size - pos))?;
            for (delta, word) in chunk.windows(magic.len()).enumerate() {
                if word == magic
                    && probe
                        .verify(id, pos + delta, |_| Ok(()))?
                        .is_some_and(|f| f.synced > last)
                {
                    return Ok(true);
                }
            }
            pos += chunk.len() - (magic.len() - 1);
        }
        Ok(false)
    }

    /// Parse a checked frame without copying its values into the index.
    fn streams(
        &mut self,
        f: Frame,
        budget: &mut Recovery,
        mut add: impl FnMut(Vec<u8>),
    ) -> Result<()> {
        let damaged = || Error::CorruptHistory {
            position: f.position,
        };
        let mut pos = f.offset + frame::FRAME;
        let number = |input: &mut Self, pos: &mut usize| -> Result<usize> {
            if f.end() - *pos < 4 {
                return Err(damaged());
            }
            let word = input.get(*pos, 4)?;
            *pos += 4;
            Ok(u32::from_be_bytes(word.try_into().unwrap()) as usize)
        };
        let count = number(self, &mut pos)?;
        if count == 0 {
            return Err(damaged());
        }
        budget.max_records = budget.max_records.checked_sub(count).ok_or(Error::Limit)?;
        for _ in 0..count {
            let len = number(self, &mut pos)?;
            if len > f.end() - pos {
                return Err(damaged());
            }
            budget.max_key_bytes = budget.max_key_bytes.checked_sub(len).ok_or(Error::Limit)?;
            let mut stream = Vec::new();
            stream.try_reserve_exact(len).map_err(|_| Error::Limit)?;
            let end = pos + len;
            while pos < end {
                let part = self.get(pos, WINDOW.min(end - pos))?;
                stream.extend_from_slice(part);
                pos += part.len();
            }
            let data = number(self, &mut pos)?;
            if data > f.end() - pos {
                return Err(damaged());
            }
            pos += data;
            add(stream);
        }
        if pos != f.end() {
            return Err(damaged());
        }
        Ok(())
    }
}
