use core::cell::RefCell;

use syscall::error::{EIO, Error, Result};

use crate::BLOCK_SIZE;
use crate::disk::Disk;

pub struct DiskMemory {
    data: RefCell<Vec<u8>>,
}

impl DiskMemory {
    pub fn new(size: u64) -> DiskMemory {
        DiskMemory {
            data: RefCell::new(vec![0; size as usize]),
        }
    }
}

#[async_trait::async_trait(?Send)]
impl Disk for DiskMemory {
    async unsafe fn read_at(&self, block: u64, buffer: &mut [u8]) -> Result<usize> {
        let offset = (block * BLOCK_SIZE) as usize;
        let end = offset + buffer.len();
        if end > self.data.borrow().len() {
            return Err(Error::new(EIO));
        }
        buffer.copy_from_slice(&self.data.borrow()[offset..end]);
        Ok(buffer.len())
    }

    async unsafe fn write_at(&self, block: u64, buffer: &[u8]) -> Result<usize> {
        let offset = (block * BLOCK_SIZE) as usize;
        let end = offset + buffer.len();
        if end > self.data.borrow().len() {
            return Err(Error::new(EIO));
        }
        self.data.borrow_mut()[offset..end].copy_from_slice(buffer);
        Ok(buffer.len())
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.data.borrow().len() as u64)
    }
}
