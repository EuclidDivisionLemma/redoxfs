use aes::Aes128;
use alloc::{collections::VecDeque, sync::Arc, vec};
use runtime::{Shard, hw::Bitset};
use syscall::error::{EKEYREJECTED, ENOENT, ENOKEY, Error, Result};
use xts_mode::Xts128;

#[cfg(feature = "std")]
use crate::{AllocEntry, AllocList, BlockData, BlockTrait, Key, KeySlot, Node, Salt, TreeList};
use crate::{
    Allocator, BLOCK_SIZE, BlockAddr, BlockLevel, BlockMeta, Disk, HEADER_RING, Header,
    RECORD_SIZE, Transaction, tree::TreeDataPosition,
};

fn compress_cache() -> Vec<u8> {
    vec![0; lz4_flex::block::get_maximum_output_size(RECORD_SIZE as usize)]
}

/// A file system
pub struct FileSystem<D: Disk> {
    //TODO: make private
    pub disk: Arc<async_lock::Mutex<D>>,
    //TODO: make private
    block: u64,
    //TODO: make private
    pub header: Arc<async_lock::RwLock<Header>>,
    pub(crate) allocator: Arc<async_lock::Mutex<Allocator>>,
    pub(crate) compress_cache: Vec<u8>,
    // todo: use a lock-free concurrent map
    pub node_usages: Arc<scc::HashMap<u32, u64>>,
    disk_size: u64,
    pub(crate) dir_protect: Arc<scc::HashSet<(usize, usize, usize, usize)>>,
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
                disk: Arc::new(async_lock::Mutex::new(disk)),
                block,
                header: Arc::new(async_lock::RwLock::new(header)),
                allocator: Arc::new(async_lock::Mutex::new(Allocator::default())),
                compress_cache: compress_cache(),
                node_usages: Arc::new(scc::HashMap::new()),
                disk_size: size,
                dir_protect: Arc::new(scc::HashSet::new()),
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

    pub fn clone(&mut self) -> Self {
        Self {
            disk: self.disk.clone(),
            block: self.block,
            header: self.header.clone(),
            allocator: self.allocator.clone(),
            compress_cache: self.compress_cache.clone(),
            node_usages: self.node_usages.clone(),
            disk_size: self.disk_size.clone(),
            dir_protect: self.dir_protect.clone(),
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
            disk: Arc::new(async_lock::Mutex::new(disk)),
            block: block_offset,
            header: Arc::new(async_lock::RwLock::new(header)),
            allocator: Arc::new(async_lock::Mutex::new(Allocator::default())),
            compress_cache: compress_cache(),
            node_usages: Arc::new(scc::HashMap::new()),
            disk_size: size,
            dir_protect: Arc::new(scc::HashSet::new()),
        };

        // Write header generation zero
        let count = unsafe {
            fs.disk
                .lock()
                .await
                .write_at(fs.block, &fs.header.read().await)
                .await?
        };
        if count != size_of::<Header>() {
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
        let mut tx = Transaction::new(self).await;
        tx.release_unused_nodes().await?;
        tx.commit(true).await
    }

    /// start a filesystem transaction, required for making any changes
    pub async fn tx<F: AsyncFnOnce(&mut Transaction<D>) -> Result<T>, T>(
        &mut self,
        f: F,
    ) -> Result<T> {
        let mut tx = Transaction::new(self).await;
        let res = (async || -> Result<T> {
            let t = f(&mut tx).await?;
            tx.commit(false).await?;
            Ok(t)
        })()
        .await;
        tx.end_transaction().await;

        Ok(res?)
    }

    /// Unsafe as it can corrupt the filesystem
    pub async fn allocator(&self) -> async_lock::MutexGuard<'_, Allocator> {
        self.allocator.lock().await
    }

    /// Reset allocator to state stored on disk
    ///
    /// # Safety
    /// Unsafe, it must only be called when opening the filesystem
    async unsafe fn reset_allocator(&mut self) -> Result<()> {
        *self.allocator.lock().await = Allocator::default();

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

        let mut allocator = self.allocator.lock().await;
        for alloc in allocs {
            for entry in alloc.data().entries.iter() {
                let index = entry.index();
                let count = entry.count();
                if count < 0 {
                    for i in 0..-count {
                        //TODO: replace assert with error?
                        let addr =
                            unsafe { BlockAddr::new(index + i as u64, BlockMeta::default()) };
                        assert_eq!(allocator.allocate_exact(addr), Some(addr));
                    }
                } else {
                    for i in 0..count {
                        let addr =
                            unsafe { BlockAddr::new(index + i as u64, BlockMeta::default()) };
                        allocator.deallocate_inner(addr, true);
                    }
                }
            }
        }

        Ok(())
    }

    pub fn reserved_blocks(&self) -> u64 {
        self.block
    }

    pub async fn write_header(&mut self, generation: u64, header: Header) -> Result<()> {
        let gen_block = generation % HEADER_RING;
        unsafe {
            self.disk
                .lock()
                .await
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
            header: self.fs.header.clone(),
            allocator: self.fs.allocator.clone(),
            compress_cache: Vec::new(),
            node_usages: self.fs.node_usages.clone(),
            disk_size: self.fs.disk_size,
            dir_protect: self.fs.dir_protect.clone(),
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

#[derive(Debug)]
pub enum WriteCacheElementType {
    Write(Vec<u8>),
    CoW {
        position: TreeDataPosition,
        tree_level: u8,
        indices: Bitset,
        data: Vec<u8>,
    },
}

impl WriteCacheElementType {
    pub fn data(&self) -> &[u8] {
        match self {
            WriteCacheElementType::Write(data) => data,
            WriteCacheElementType::CoW {
                position: _,
                tree_level: _,
                indices: _,
                data,
            } => data,
        }
    }
}
