use aes::Aes128;
use alloc::{collections::VecDeque, sync::Arc, vec};
use concurrent_queue::ConcurrentQueue;
use dashmap::DashMap;
use runtime::{RequestStatus, Shard};
use syscall::error::{EKEYREJECTED, ENOENT, ENOKEY, Error, Result};
use xts_mode::Xts128;

#[cfg(feature = "std")]
use crate::{AllocEntry, AllocList, BlockData, BlockTrait, Key, KeySlot, Node, Salt, TreeList};
use crate::{
    Allocator, BLOCK_SIZE, BlockAddr, BlockLevel, BlockMeta, Disk, HEADER_RING, Header,
    RECORD_SIZE, Transaction,
};

pub static GLOBAL_REQUEST_QUEUE: ConcurrentQueue<MasterThreadRequest> =
    ConcurrentQueue::unbounded();

fn compress_cache() -> Vec<u8> {
    vec![0; lz4_flex::block::get_maximum_output_size(RECORD_SIZE as usize)]
}

/// A file system
pub struct FileSystem<D: Disk> {
    //TODO: make private
    pub disk: D,
    //TODO: make private
    block: u64,
    //TODO: make private
    pub header: Header,
    pub(crate) allocator: Allocator,
    pub(crate) compress_cache: Vec<u8>,
    // todo: use a lock-free concurrent map
    pub node_usages: Arc<DashMap<u32, u64>>,
    disk_size: u64,
}

impl<D: Disk> FileSystem<D> {
    /// Open a file system on a disk
    pub async fn open(
        mut disk: D,
        password_opt: Option<&[u8]>,
        block_opt: Option<u64>,
        cleanup: bool,
    ) -> Result<Self> {
        for ring_block in block_opt.map_or(0..65536, |x| x..x + 1) {
            let mut header = Header::default();
            unsafe {
                disk.read_at(ring_block, &mut header).await?;
            }
            unsafe {
                crate::header::set_committed_header(0, header).await;
            }
            // Skip invalid headers
            if !header.valid() {
                continue;
            }

            let block = ring_block - (header.generation() % HEADER_RING);
            for i in 0..HEADER_RING {
                let mut other_header = Header::default();
                unsafe { disk.read_at(block + i, &mut other_header).await? };

                // Skip invalid headers
                if !other_header.valid() {
                    continue;
                }

                // If this is a newer header, use it
                if other_header.generation() > header.generation() {
                    header = other_header;
                }
            }

            let cipher_opt = match password_opt {
                Some(password) => {
                    if !header.encrypted() {
                        // Header not encrypted but password provided
                        return Err(Error::new(EKEYREJECTED));
                    }
                    match header.cipher(password) {
                        Some(cipher) => Some(cipher),
                        None => {
                            // Header encrypted with a different password
                            return Err(Error::new(ENOKEY));
                        }
                    }
                }
                None => {
                    if header.encrypted() {
                        // Header encrypted but no password provided
                        return Err(Error::new(ENOKEY));
                    }
                    None
                }
            };
            let _ = cipher_opt.and_then(|e| {
                encryption::init(e);
                Option::<Xts128<Aes128>>::None
            });
            let size = disk.size().unwrap().div_ceil(BLOCK_SIZE);

            let mut fs = FileSystem {
                disk,
                block,
                header,
                allocator: Allocator::default(),
                compress_cache: compress_cache(),
                node_usages: Arc::new(DashMap::new()),
                disk_size: size,
            };

            unsafe { fs.reset_allocator().await? };

            if cleanup {
                fs.cleanup().await?
            }

            return Ok(fs);
        }

        Err(Error::new(ENOENT))
    }

    /// Create a file system on a disk
    #[cfg(feature = "std")]
    pub async fn create(
        disk: D,
        password_opt: Option<&[u8]>,
        ctime: u64,
        ctime_nsec: u32,
    ) -> Result<Self> {
        Self::create_reserved(disk, password_opt, &[], ctime, ctime_nsec).await
    }

    /// SAFETY: Should be only called once
    pub unsafe fn clone(&mut self) -> Self {
        Self {
            disk: self.disk.clone(),
            block: self.block,
            header: self.header,
            allocator: self.allocator.clone(),
            compress_cache: self.compress_cache.clone(),
            node_usages: self.node_usages.clone(),
            disk_size: self.disk_size.clone(),
        }
    }

    /// Create a file system on a disk, with reserved data at the beginning
    /// Reserved data will be zero padded up to the nearest block
    /// We need to pass ctime and ctime_nsec in order to initialize the unix timestamps
    #[cfg(feature = "std")]
    pub async fn create_reserved(
        mut disk: D,
        password_opt: Option<&[u8]>,
        reserved: &[u8],
        ctime: u64,
        ctime_nsec: u32,
    ) -> Result<Self> {
        let disk_size = disk.size()?;
        let disk_blocks = disk_size / BLOCK_SIZE;
        let block_offset = (reserved.len() as u64).div_ceil(BLOCK_SIZE);
        if disk_blocks < (block_offset + HEADER_RING + 4) {
            return Err(Error::new(syscall::error::ENOSPC));
        }
        let fs_blocks = disk_blocks - block_offset;

        // Fill reserved data, pad with zeroes
        for block in 0..block_offset as usize {
            let mut data = [0; BLOCK_SIZE as usize];

            let mut i = 0;
            while i < data.len() && block * BLOCK_SIZE as usize + i < reserved.len() {
                data[i] = reserved[block * BLOCK_SIZE as usize + i];
                i += 1;
            }

            unsafe {
                disk.write_at(block as u64, &data).await?;
            }
        }

        let mut header = Header::new(fs_blocks * BLOCK_SIZE);

        let cipher_opt = match password_opt {
            Some(password) => {
                //TODO: handle errors
                header.key_slots[0] = KeySlot::new(
                    password,
                    Salt::new().unwrap(),
                    (Key::new().unwrap(), Key::new().unwrap()),
                )
                .unwrap();
                Some(header.key_slots[0].cipher(password).unwrap())
            }
            None => None,
        };
        let _ = cipher_opt.and_then(|e| {
            encryption::init(e);
            Option::<Xts128<Aes128>>::None
        });

        let size = disk.size().unwrap().div_ceil(BLOCK_SIZE);

        let mut fs = FileSystem {
            disk,
            block: block_offset,
            header,
            allocator: Allocator::default(),
            compress_cache: compress_cache(),
            node_usages: Arc::new(DashMap::new()),
            disk_size: size,
        };

        // Write header generation zero
        let count = unsafe { fs.disk.write_at(fs.block, &fs.header).await? };
        if count != core::mem::size_of_val(&fs.header) {
            // Wrote wrong number of bytes
            #[cfg(feature = "log")]
            log::error!("CREATE: WRONG NUMBER OF BYTES");
            return Err(Error::new(syscall::error::EIO));
        }

        // Set tree and alloc pointers and write header generation one
        fs.tx(async |tx| unsafe {
            let tree = BlockData::new(
                BlockAddr::new(HEADER_RING + 1, BlockMeta::default()),
                TreeList::empty(BlockLevel::default()).unwrap(),
            );

            let mut alloc = BlockData::new(
                BlockAddr::new(HEADER_RING + 2, BlockMeta::default()),
                AllocList::empty(BlockLevel::default()).unwrap(),
            );

            let alloc_free = fs_blocks - (HEADER_RING + 4);
            alloc.data_mut().entries[0] = AllocEntry::new(HEADER_RING + 4, alloc_free as i64);

            tx.header.tree = tx.write_block(tree)?;
            tx.header.alloc = tx.write_block(alloc)?;
            tx.header_changed = true;

            Ok(())
        })
        .await?;

        unsafe {
            fs.reset_allocator().await?;
        }

        fs.tx(async |tx| unsafe {
            let mut root = BlockData::new(
                BlockAddr::new(HEADER_RING + 3, BlockMeta::default()),
                Node::new(Node::MODE_DIR | 0o755, 0, 0, ctime, ctime_nsec),
            );
            root.data_mut().set_links(1);
            let root_ptr = tx.write_block(root)?;
            assert_eq!(tx.insert_tree(root_ptr).await?.id(), 1);
            Ok(())
        })
        .await?;

        fs.cleanup().await?;

        Ok(fs)
    }

    /// Release unused nodes and squash allocation log, happens on mount (with cleanup) and unmount
    pub async fn cleanup(&mut self) -> Result<()> {
        let mut tx = Transaction::new(self);
        tx.release_unused_nodes().await?;
        tx.commit(true).await
    }

    /// start a filesystem transaction, required for making any changes
    pub async fn tx<F: AsyncFnOnce(&mut Transaction<D>) -> Result<T>, T>(
        &mut self,
        f: F,
    ) -> Result<T> {
        let mut tx = Transaction::new(self);
        let t = f(&mut tx).await?;
        tx.commit(false).await?;
        Ok(t)
    }

    pub fn allocator(&self) -> &Allocator {
        &self.allocator
    }

    /// Unsafe as it can corrupt the filesystem
    pub unsafe fn allocator_mut(&mut self) -> &mut Allocator {
        &mut self.allocator
    }

    /// Reset allocator to state stored on disk
    ///
    /// # Safety
    /// Unsafe, it must only be called when opening the filesystem
    async unsafe fn reset_allocator(&mut self) -> Result<()> {
        self.allocator = Allocator::default();

        // To avoid having to update all prior alloc blocks, there is only a previous pointer
        // This means we need to roll back all allocations. Currently we do this by reading the
        // alloc log into a buffer to reverse it.
        let mut allocs = VecDeque::new();
        self.tx(async |tx| {
            let mut alloc_ptr = tx.header.alloc;
            while !alloc_ptr.is_null() {
                let alloc = tx.read_block(alloc_ptr).await?;
                alloc_ptr = alloc.data().prev;
                allocs.push_front(alloc);
            }
            Ok(())
        })
        .await?;

        for alloc in allocs {
            for entry in alloc.data().entries.iter() {
                let index = entry.index();
                let count = entry.count();
                if count < 0 {
                    for i in 0..-count {
                        //TODO: replace assert with error?
                        let addr =
                            unsafe { BlockAddr::new(index + i as u64, BlockMeta::default()) };
                        assert_eq!(self.allocator.allocate_exact(addr), Some(addr));
                    }
                } else {
                    for i in 0..count {
                        let addr =
                            unsafe { BlockAddr::new(index + i as u64, BlockMeta::default()) };
                        self.allocator.deallocate(addr);
                    }
                }
            }
        }

        unsafe {
            crate::allocator::set_committed_allocator_state(0, self.allocator.clone()).await;
        }
        Ok(())
    }

    pub fn reserved_blocks(&self) -> u64 {
        self.block
    }

    // pub async unsafe fn read_at(&mut self, block_addr: u64, buf: &mut [u8]) -> Result<()> {
    //     assert!(buf.len() != 0);
    //     if !THREADS_READY.load(core::sync::atomic::Ordering::SeqCst) {
    //         let num_written = unsafe { self.disk.read_at(block_addr, buf).await? };
    //         if num_written != buf.len() {
    //             return Err(Error::new(EIO));
    //         } else {
    //             return Ok(());
    //         }
    //     }
    //     if block_addr < self.reserved_blocks() + HEADER_RING + 4 {
    //         assert!(
    //             block_addr.add(buf.len().div_ceil(BLOCK_SIZE as usize) as u64)
    //                 < self.reserved_blocks() + HEADER_RING + 4
    //         );
    //     }
    //     assert!(block_addr >= self.reserved_blocks() + HEADER_RING + 4);
    //     let boundary = (block_addr + 1).next_multiple_of(4);
    //     if block_addr + (buf.len() as u64).div_ceil(BLOCK_SIZE) <= boundary {
    //         let owned_array = OwnedArray::from_mut_slice(buf);
    //         let target_thread_id = target_thread_id(block_addr);
    //         if target_thread_id == THREAD_ID.get() {
    //             let result = unsafe { self.disk.read_at(block_addr, buf).await? };
    //             if result != buf.len() {
    //                 return Err(Error::new(EIO));
    //             }
    //             return Ok(());
    //         }
    //         let counter = Arc::new(AtomicIsize::new(0));
    //         self.request_queues[target_thread_id]
    //             .push(ShardRequest {
    //                 requestor: THREAD_ID.get(),
    //                 counter: counter.clone(),
    //                 request: ShardRequestKind::Read(block_addr, owned_array),
    //             })
    //             .map_err(|_| ())
    //             .unwrap();
    //         while counter.load(core::sync::atomic::Ordering::Relaxed) == 0 {
    //             yield_now().await;
    //         }
    //         let value = counter.load(core::sync::atomic::Ordering::Relaxed);
    //         if value < 0 {
    //             return Err(Error::new(EIO));
    //         }
    //         return Ok(());
    //     }
    //     let start_block = block_addr;
    //     let end_block = block_addr.add((buf.len() as u64).div_ceil(BLOCK_SIZE));
    //     let mut curr = start_block;
    //     let counter = Arc::new(AtomicIsize::new(0));
    //     let mut num_splits = 0;
    //     let mut owned_array = OwnedArray::new(buf.len());
    //     while curr < end_block {
    //         let num_bytes = core::cmp::min(
    //             ((curr + 1).next_multiple_of(4) - curr) * BLOCK_SIZE,
    //             (start_block * BLOCK_SIZE).add(buf.len() as u64) - (curr * BLOCK_SIZE),
    //         );
    //         let target_thread_id = target_thread_id(curr);

    //         self.request_queues[target_thread_id]
    //             .push(ShardRequest {
    //                 requestor: THREAD_ID.get(),
    //                 counter: counter.clone(),
    //                 request: ShardRequestKind::Read(curr, unsafe {
    //                     owned_array.get_part_mut(
    //                         ((curr - start_block) * BLOCK_SIZE) as usize,
    //                         num_bytes as usize,
    //                     )
    //                 }),
    //             })
    //             .map_err(|_| ())
    //             .unwrap();
    //         num_splits += 1;
    //         curr += num_bytes.div_ceil(BLOCK_SIZE);
    //         yield_now().await;
    //     }

    //     while {
    //         let val = counter.load(core::sync::atomic::Ordering::Relaxed);
    //         val != num_splits as isize && val >= 0
    //     } {
    //         yield_now().await;
    //     }
    //     let val = counter.load(core::sync::atomic::Ordering::Relaxed);
    //     if val < 0 {
    //         core::mem::forget(owned_array);
    //         return Err(Error::new(EIO));
    //     }
    //     core::mem::forget(owned_array);
    //     Ok(())
    // }

    // pub async unsafe fn write_at(&mut self, block_addr: u64, buf: &[u8]) -> Result<()> {
    //     if !THREADS_READY.load(core::sync::atomic::Ordering::SeqCst) {
    //         let num_bytes = unsafe { self.disk.write_at(block_addr, buf).await? };
    //         if num_bytes != buf.len() {
    //             return Err(Error::new(EIO));
    //         }
    //         return Ok(());
    //     }
    //     assert!(block_addr >= self.reserved_blocks() + HEADER_RING + 4);

    //     let owned_array = OwnedArray::<false>::from_slice(buf);
    //     let num_bytes = buf.len();
    //     let boundary = (block_addr + 1).next_multiple_of(4);
    //     if block_addr + (num_bytes as u64).div_ceil(BLOCK_SIZE) <= boundary {
    //         let target_thread_id = target_thread_id(block_addr);
    //         let counter = Arc::new(AtomicIsize::new(0));
    //         self.request_queues[target_thread_id]
    //             .push(ShardRequest {
    //                 requestor: THREAD_ID.get(),
    //                 counter: counter.clone(),
    //                 request: ShardRequestKind::Write(block_addr, owned_array),
    //             })
    //             .map_err(|_| ())
    //             .unwrap();
    //         while counter.load(core::sync::atomic::Ordering::Relaxed) == 0 {
    //             yield_now().await;
    //         }
    //         let value = counter.load(core::sync::atomic::Ordering::Relaxed);
    //         if value < 0 {
    //             return Err(Error::new(EIO));
    //         }
    //         return Ok(());
    //     }
    //     let start_block = block_addr;
    //     let end_block = block_addr.add((num_bytes as u64).div_ceil(BLOCK_SIZE));
    //     let mut curr = start_block;

    //     let counter = Arc::new(AtomicIsize::new(0));
    //     let mut num_splits = 0;
    //     let owned_array = OwnedArray::<false>::new(num_bytes);
    //     while curr < end_block {
    //         let num_bytes = core::cmp::min(
    //             ((curr + 1).next_multiple_of(4) - curr) * BLOCK_SIZE,
    //             (start_block * BLOCK_SIZE).add(num_bytes as u64) - (curr * BLOCK_SIZE),
    //         );
    //         let target_thread_id = target_thread_id(curr);
    //         self.request_queues[target_thread_id]
    //             .push(ShardRequest {
    //                 requestor: THREAD_ID.get(),
    //                 counter: counter.clone(),
    //                 request: ShardRequestKind::Write(
    //                     curr,
    //                     owned_array.get_part(
    //                         ((curr - start_block) * BLOCK_SIZE) as usize,
    //                         num_bytes as usize,
    //                     ),
    //                 ),
    //             })
    //             .map_err(|_| ())
    //             .unwrap();
    //         num_splits += 1;
    //         curr += num_bytes.div_ceil(BLOCK_SIZE);
    //         yield_now().await;
    //     }

    //     while {
    //         let val = counter.load(core::sync::atomic::Ordering::Relaxed);
    //         val != num_splits as isize && val >= 0
    //     } {
    //         yield_now().await;
    //     }
    //     let val = counter.load(core::sync::atomic::Ordering::Relaxed);
    //     if val < 0 {
    //         core::mem::forget(owned_array);
    //         return Err(Error::new(EIO));
    //     }
    //     assert!(val == num_splits as isize);
    //     core::mem::forget(owned_array);
    //     Ok(())
    // }

    pub async fn write_header(&mut self, generation: u64, header: Header) -> Result<()> {
        let gen_block = generation % HEADER_RING;
        unsafe {
            self.disk
                .write_at(self.reserved_blocks() + gen_block, &header)
                .await?;
        }
        return Ok(());
    }
}

pub struct ShardedFileSystemIter<D: Disk> {
    current: usize,
    fs: FileSystem<D>,
    num_shards: usize,
}

impl<D: Disk> Iterator for ShardedFileSystemIter<D> {
    type Item = FileSystem<D>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.current == self.num_shards {
            return None;
        }

        self.current += 1;

        Some(FileSystem::<D> {
            disk: self.fs.disk.clone(),
            block: self.fs.block,
            header: self.fs.header,
            allocator: Allocator::default(),
            compress_cache: Vec::new(),
            node_usages: self.fs.node_usages.clone(),
            disk_size: self.fs.disk_size,
        })
    }
}

impl<D: Disk + Send> Shard for FileSystem<D> {
    fn shards(self, num_shards: usize) -> impl Iterator<Item = Self> {
        ShardedFileSystemIter {
            current: 0,
            fs: self,
            num_shards,
        }
    }
}

pub mod encryption {
    use aes::Aes128;
    use xts_mode::Xts128;

    use crate::{BLOCK_SIZE, BlockAddr};

    static ENCRYPTION_KEY: std::sync::OnceLock<Xts128<Aes128>> = std::sync::OnceLock::new();

    pub fn init(key: Xts128<Aes128>) {
        ENCRYPTION_KEY
            .set(key)
            .map_err(|_| ())
            .expect("Key must initialised once");
    }

    pub fn redoxfs_encrypt(data: &mut [u8], addr: BlockAddr) -> bool {
        if let Some(cipher) = ENCRYPTION_KEY.get() {
            cipher.encrypt_area(
                data,
                BLOCK_SIZE as usize,
                addr.index().into(),
                xts_mode::get_tweak_default,
            );
            true
        } else {
            false
        }
    }

    pub fn redoxfs_decrypt(data: &mut [u8], addr: BlockAddr) -> bool {
        if let Some(cipher) = ENCRYPTION_KEY.get() {
            cipher.decrypt_area(
                data,
                BLOCK_SIZE as usize,
                addr.index().into(),
                xts_mode::get_tweak_default,
            );
            true
        } else {
            false
        }
    }

    pub fn get_opt() -> Option<&'static Xts128<Aes128>> {
        ENCRYPTION_KEY.get()
    }
}

pub enum MasterThreadRequest {
    AllocateBlocks {
        meta: BlockMeta,
        status: Arc<RequestStatus<BlockAddr>>,
    },
    // todo: add more for syncing allocator and header
}

unsafe impl Send for MasterThreadRequest {}

pub enum WriteCacheElementType {
    Write(Vec<u8>),
    CoW {
        old_addr: BlockAddr,
        tree_level: u8,
        index: usize,
        data: Vec<u8>,
    },
}

impl WriteCacheElementType {
    pub fn data(&self) -> &[u8] {
        match self {
            WriteCacheElementType::Write(data) => data,
            WriteCacheElementType::CoW {
                old_addr: _,
                tree_level: _,
                index: _,
                data,
            } => data,
        }
    }
}
