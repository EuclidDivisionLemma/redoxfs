use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
use syscall::error::{EIO, Error, Result};

use crate::disk::Disk;
use crate::{BLOCK_SIZE, DiskFile};

macro_rules! try_disk {
    ($expr:expr) => {
        match $expr {
            Ok(val) => val,
            Err(err) => {
                eprintln!("Disk I/O Error: {}", err);
                return Err(Error::new(EIO));
            }
        }
    };
}

pub struct DiskSparse {
    pub file: DiskFile,
    pub max_size: u64,
}

impl DiskSparse {
    pub fn create(path: &Path, max_size: u64) -> Result<DiskSparse> {
        let file = DiskFile::create(path, max_size)?;
        Ok(DiskSparse { file, max_size })
    }
}

#[async_trait::async_trait(?Send)]
impl Disk for DiskSparse {
    async unsafe fn read_at(&self, block: u64, buffer: &mut [u8]) -> Result<usize> {
        let mut file = self.file.file.write().await;
        try_disk!(file.seek(SeekFrom::Start(block * BLOCK_SIZE)));
        let count = try_disk!(file.read(buffer));
        Ok(count)
    }

    async unsafe fn write_at(&self, block: u64, buffer: &[u8]) -> Result<usize> {
        let mut file = self.file.file.write().await;
        try_disk!(file.seek(SeekFrom::Start(block * BLOCK_SIZE)));
        let count = try_disk!(file.write(buffer));
        Ok(count)
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.max_size)
    }
}
