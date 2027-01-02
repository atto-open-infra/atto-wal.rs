//! The file operations the log needs. Tests replace them to crash or fail at
//! any one of them.
use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

pub trait Disk {
    type File;
    fn list(&self) -> io::Result<Vec<String>>;
    /// The name must be new.
    fn create(&self, name: &str) -> io::Result<Self::File>;
    fn open(&self, name: &str) -> io::Result<Self::File>;
    fn remove(&self, name: &str) -> io::Result<()>;
    /// Guarded logs require atomic replacement of an existing ATTO.SYNC.
    /// Until sync_names succeeds, either complete version may survive.
    fn rename(&self, from: &str, to: &str) -> io::Result<()>;
    /// Make created, renamed and removed names survive power loss.
    fn sync_names(&self) -> io::Result<()>;
    fn size(&self, file: &Self::File) -> io::Result<u64>;
    /// All `length` bytes, or an error.
    fn read(&self, file: &Self::File, offset: u64, length: usize) -> io::Result<Vec<u8>>;
    fn write(&self, file: &Self::File, offset: u64, bytes: &[u8]) -> io::Result<()>;
    /// Make the file's bytes and length survive power loss.
    fn sync(&self, file: &Self::File) -> io::Result<()>;
}

/// One directory, used by one process at a time.
pub struct Directory {
    path: PathBuf,
    names: File,
    _lock: File,
}

impl Directory {
    /// The directory must exist. Fails if another log has it open.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(path.join("LOCK"))?;
        lock.try_lock()?;
        Ok(Self {
            names: File::open(&path)?,
            path,
            _lock: lock,
        })
    }
}

impl Disk for Directory {
    type File = File;

    fn list(&self) -> io::Result<Vec<String>> {
        let mut names = vec![];
        for entry in fs::read_dir(&self.path)? {
            names.extend(entry?.file_name().into_string().ok());
        }
        Ok(names)
    }
    fn create(&self, name: &str) -> io::Result<File> {
        OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(self.path.join(name))
    }
    fn open(&self, name: &str) -> io::Result<File> {
        OpenOptions::new()
            .read(true)
            .write(true)
            .open(self.path.join(name))
    }
    fn remove(&self, name: &str) -> io::Result<()> {
        fs::remove_file(self.path.join(name))
    }
    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        fs::rename(self.path.join(from), self.path.join(to))
    }
    fn sync_names(&self) -> io::Result<()> {
        self.names.sync_all()
    }
    fn size(&self, file: &File) -> io::Result<u64> {
        Ok(file.metadata()?.len())
    }
    fn read(&self, file: &File, offset: u64, length: usize) -> io::Result<Vec<u8>> {
        let mut out = vec![0; length];
        file.read_exact_at(&mut out, offset)?;
        Ok(out)
    }
    fn write(&self, file: &File, offset: u64, bytes: &[u8]) -> io::Result<()> {
        file.write_all_at(bytes, offset)
    }
    fn sync(&self, file: &File) -> io::Result<()> {
        // On Apple systems the standard library uses the full flush here.
        file.sync_all()
    }
}
