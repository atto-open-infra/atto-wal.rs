//! Optional durability evidence, kept separately from the segment being checked.
//! File data must already be synced. Never overwrite the old marker in place.
use crate::*;

pub(crate) const NAME: &str = "ATTO.SYNC";
pub(crate) const TEMP: &str = "ATTO.SYNC.new";
const MAGIC: &[u8; 8] = b"ATTOSYN1";
const SIZE: usize = 8 + 16 + 8 + 4;

pub(crate) fn publish<D: Disk>(disk: &D, id: &LogId, through: u64) -> io::Result<()> {
    let mut bytes = Vec::with_capacity(SIZE);
    bytes.extend(MAGIC);
    bytes.extend(id);
    bytes.extend(through.to_be_bytes());
    bytes.extend(crc32fast::hash(&bytes).to_be_bytes());
    let file = disk.create(TEMP)?;
    disk.write(&file, 0, &bytes)?;
    disk.sync(&file)?;
    disk.rename(TEMP, NAME)?;
    disk.sync_names()
}

pub(crate) fn read<D: Disk>(disk: &D, id: &LogId) -> Result<u64> {
    let file = disk.open(NAME)?;
    let invalid = || Error::CorruptHistory { position: 0 };
    if disk.size(&file)? != SIZE as u64 {
        return Err(invalid());
    }
    let b = disk.read(&file, 0, SIZE)?;
    if b.len() != SIZE || &b[..8] != MAGIC || crc32fast::hash(&b[..32]).to_be_bytes() != b[32..] {
        return Err(invalid());
    }
    if b[8..24] != *id {
        return Err(Error::WrongLog);
    }
    Ok(u64::from_be_bytes(b[24..32].try_into().unwrap()))
}
