use std::fs::{File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use syscall::error::{EIO, Error, Result};

use crate::BLOCK_SIZE;
use crate::disk::Disk;

/// Used on Linux unconditionally. Used on RedoxOS when the disk doesn't support uring.
pub struct DiskFile {
    path: PathBuf,
    pub file: File,
}

impl Clone for DiskFile {
    fn clone(&self) -> Self {
        Self {
            file: std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&self.path)
                .expect("Failed to clone DiskFile"),
            path: self.path.clone(),
        }
    }
}

trait ResultExt {
    type T;
    fn or_eio(self) -> Result<Self::T>;
}
impl<T> ResultExt for Result<T> {
    type T = T;
    fn or_eio(self) -> Result<Self::T> {
        match self {
            Ok(t) => Ok(t),
            Err(err) => {
                eprintln!("RedoxFS: IO ERROR: {err}");
                Err(Error::new(EIO))
            }
        }
    }
}
impl<T> ResultExt for std::io::Result<T> {
    type T = T;
    fn or_eio(self) -> Result<Self::T> {
        match self {
            Ok(t) => Ok(t),
            Err(err) => {
                eprintln!("RedoxFS: IO ERROR: {err}");
                Err(Error::new(EIO))
            }
        }
    }
}

impl DiskFile {
    pub fn open(path: &Path) -> Result<DiskFile> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .or_eio()?;
        Ok(DiskFile {
            file,
            path: path.to_path_buf(),
        })
    }

    pub fn create(path: &Path, size: u64) -> Result<DiskFile> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .open(path)
            .or_eio()?;
        file.set_len(size).or_eio()?;
        Ok(DiskFile {
            file,
            path: path.to_path_buf(),
        })
    }

    pub fn from_file(file: File, path: &Path) -> Self {
        Self {
            path: path.to_path_buf(),
            file,
        }
    }
}

#[async_trait::async_trait(?Send)]
impl Disk for DiskFile {
    async unsafe fn read_at(&mut self, block: u64, buffer: &mut [u8]) -> Result<usize> {
        self.file.read_at(buffer, block * BLOCK_SIZE).or_eio()
    }

    async unsafe fn write_at(&mut self, block: u64, buffer: &[u8]) -> Result<usize> {
        self.file.write_at(buffer, block * BLOCK_SIZE).or_eio()
    }

    fn size(&mut self) -> Result<u64> {
        self.file.seek(SeekFrom::End(0)).or_eio()
    }
}
