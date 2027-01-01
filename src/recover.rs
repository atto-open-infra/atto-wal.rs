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

impl<D: Disk> Log<D> {
    /// Open an existing log. Every batch ever reported durable is there, or
    /// this fails. Later batches may be there too, each one whole.
    /// On failure the disk is returned.
    pub fn open(disk: D, id: LogId, limits: Limits) -> std::result::Result<Self, (D, Error)> {
        match recover(&disk, &id) {
            Ok((segments, index)) => Ok(Self::with(disk, id, limits, segments, index)),
            Err(error) => Err((disk, error)),
        }
    }
}

fn recover<D: Disk>(disk: &D, id: &LogId) -> Result<(Vec<Segment<D::File>>, Index)> {
    let names = disk.list()?;
    let mut headers: Vec<_> = names.iter().filter_map(|n| Header::from_name(n)).collect();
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
    let mut tail = vec![];
    for header in headers {
        let (file, bytes) = load(disk, id, header)?;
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
        tail = bytes;
    }
    let newest_file = found.last_mut().expect("there is a header");
    let last = newest_file.last();
    let end = newest_file.frames.last().map_or(HEADER, Frame::end);
    // Later frames may prove that the damaged one had been synced.
    if frame::search(id, &tail, end).any(|f| f.synced > last) {
        return Err(Error::CorruptHistory { position: last + 1 });
    }

    // A frame records what was durable when it was written, and so does a
    // file. The rest is doubtful, even if it can be read.
    let synced = newest_file.frames.iter().map(|f| f.synced).max();
    let proven = synced.unwrap_or(0).max(newest_file.header.first - 1);
    let (mut frames, streams) = newest_file.split(proven + 1);
    let mut bytes = vec![];
    for f in &mut frames {
        let from = f.offset;
        f.offset = HEADER + bytes.len();
        bytes.extend(&tail[from..from + f.length]);
    }
    remove_temps(disk, &names)?;
    let copy = new_segment(disk, id, generation, proven + 1, &bytes)?;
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
    Ok((segments, index))
}

/// Read one file and its consecutive valid frames.
fn load<D: Disk>(disk: &D, id: &LogId, name: Header) -> Result<(Found<D::File>, Vec<u8>)> {
    let file = disk.open(&name.name())?;
    let size = disk.size(&file)?;
    let length = isize::try_from(size).map_err(|_| Error::Limit)?;
    let bytes = disk.read(&file, 0, length as usize)?;
    let damaged = |position| Error::CorruptHistory { position };
    match Header::decode(&bytes) {
        Some((owner, _)) if owner != *id => return Err(Error::WrongLog),
        Some((_, header)) if header == name && header.generation > 0 && header.first > 0 => {}
        _ => return Err(damaged(name.first)),
    }
    let (mut frames, mut streams) = (vec![], vec![]);
    let mut offset = HEADER;
    while let Some(f) = frame::at(id, &bytes, offset) {
        // A checksum-valid frame at the wrong position, or one claiming
        // its own sync, cannot be an interrupted append.
        let expected = name.first + frames.len() as u64;
        if f.position != expected || f.position == u64::MAX || f.synced >= f.position {
            return Err(damaged(expected));
        }
        let records = frame::records(&bytes[offset..f.end()]);
        for record in records.ok_or(damaged(f.position))? {
            streams.push((frames.len(), record.stream));
        }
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
    Ok((found, bytes))
}
