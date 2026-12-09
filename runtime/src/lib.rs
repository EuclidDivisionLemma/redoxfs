//! The RedoxFS Runtime Library
//!
//! Original Author: [EuclidDivisionLemma](https://gitlab.redox-os.org/EuclidDivisionLemma/)
//!
//! Created: 26 November 2026

#![feature(fn_traits)]
#![feature(unsafe_cell_access)]

pub mod hw;
mod runner;

use std::{
    cell::Cell,
    ops::{Deref, DerefMut},
    slice,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicU64, AtomicUsize},
    },
};

use futures_lite::future::yield_now;
pub use runner::{Receiver, Runtime, Sender};

use syscall::error::Result;

use crate::hw::Bitset;

pub(crate) fn sched_setaffinity(cpuset: &Bitset) -> Result<()> {
    #[cfg(target_os = "redox")]
    {
        let mut redox_cpuset = syscall::CpuSet::empty();
        cpuset.entries().for_each(|e| redox_cpuset.set(e).unwrap());
        libredox::call::sched_set_affinity(unsafe { libredox::pthread_self() }, &redox_cpuset)
            .map_err(|e| syscall::Error::new(e.errno()))
    }
    #[cfg(target_os = "linux")]
    {
        let mut linux_cpuset = nix::sched::CpuSet::new();
        cpuset.entries().for_each(|e| linux_cpuset.set(e).unwrap());
        nix::sched::sched_setaffinity(nix::unistd::Pid::from_raw(0), &linux_cpuset)
            .map_err(|e| syscall::error::Error::new(e as i32))
    }
}

pub trait Shard: Send {
    fn shards(self, num_shards: usize) -> impl Iterator<Item = Self>;
}

pub struct Sharded<T: Shard> {
    inner: T,
}

impl<T: Shard> Sharded<T> {
    pub fn new(inner: T) -> Self {
        Self { inner }
    }
    pub fn get(&self) -> &T {
        &self.inner
    }

    pub fn get_mut(&mut self) -> &mut T {
        &mut self.inner
    }
}

impl<T: Shard> Deref for Sharded<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        self.get()
    }
}

impl<T: Shard> DerefMut for Sharded<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.get_mut()
    }
}

thread_local! {
    static SHARD_REQUEST_ID: AtomicU64 = AtomicU64::new(0);
}

pub enum ShardRequestKind {
    Read(u64, u64),
    Write(u64, u64),
}

pub struct ShardRequest<U> {
    /// The thread that initiated the request.
    pub status: Arc<RequestStatus<U>>,
    pub request: ShardRequestKind,
}

pub struct ThreadInfo {
    pub num_shards: usize,
    pub start: u64,
    pub end: u64,
}

thread_local! {
    pub static THREAD_ID: Cell<usize> = Cell::new(usize::MAX);
}

pub static NUM_SHARDS: OnceLock<usize> = OnceLock::new();

pub static THREADS_READY: AtomicBool = AtomicBool::new(false);

pub struct OwnedArray<const MUTABLE: bool> {
    carved: bool,
    start: *mut u8,
    length: usize,
    capacity: usize,
}

unsafe impl<const MUTABLE: bool> Send for OwnedArray<MUTABLE> {}

impl<const MUTABLE: bool> OwnedArray<MUTABLE> {
    pub fn new(size: usize) -> Self {
        let mut v = Vec::new();
        v.resize(size, 0);
        let (start, length, capacity) = v.into_raw_parts();
        OwnedArray {
            carved: false,
            start,
            length,
            capacity,
        }
    }
    pub unsafe fn to_vec(self) -> Vec<u8> {
        unsafe { Vec::from_raw_parts(self.start, self.length, self.capacity) }
    }

    pub fn from_slice(slice: &[u8]) -> OwnedArray<MUTABLE> {
        OwnedArray {
            carved: true,
            start: slice.as_ptr() as *mut u8,
            length: slice.len(),
            capacity: slice.len(),
        }
    }

    pub fn get_part(&self, start: usize, len: usize) -> OwnedArray<false> {
        unsafe {
            let start = self.start.add(start);
            assert!(start.add(len).addr() < self.start.add(self.length).addr());
            OwnedArray {
                carved: true,
                start,
                length: len,
                capacity: len,
            }
        }
    }
}

impl OwnedArray<true> {
    pub unsafe fn get_part_mut(&mut self, start: usize, len: usize) -> OwnedArray<true> {
        unsafe {
            let start = self.start.add(start);
            assert!(start.add(len).addr() < self.start.add(self.length).addr());
            OwnedArray {
                carved: true,
                start,
                length: len,
                capacity: len,
            }
        }
    }

    pub fn from_mut_slice(slice: &mut [u8]) -> OwnedArray<true> {
        OwnedArray {
            carved: true,
            start: slice.as_mut_ptr(),
            length: slice.len(),
            capacity: slice.len(),
        }
    }
}

impl<const MUTABLE: bool> AsRef<[u8]> for OwnedArray<MUTABLE> {
    fn as_ref(&self) -> &[u8] {
        unsafe { slice::from_raw_parts(self.start, self.length) }
    }
}

impl AsMut<[u8]> for OwnedArray<true> {
    fn as_mut(&mut self) -> &mut [u8] {
        unsafe { slice::from_raw_parts_mut(self.start, self.length) }
    }
}

pub struct RequestStatus<T> {
    status: AtomicUsize,
    result: Cell<Option<Result<T>>>,
}

impl<T: Copy> RequestStatus<T> {
    pub const WAITING: usize = 0;
    pub const FINISHED: usize = 1;

    pub fn new() -> Self {
        Self {
            status: AtomicUsize::new(Self::WAITING),
            result: Cell::new(None),
        }
    }

    pub fn get(&self) -> usize {
        self.status.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn finish(&self, result: Result<T>) {
        assert!(THREAD_ID.get() == usize::MAX);
        // the first assert guarantees that we are the exclusive mutator
        // since only 2 threads are allowed to access it
        self.result.set(Some(result));
        self.status
            .store(Self::FINISHED, std::sync::atomic::Ordering::Relaxed);
    }

    pub async fn result(&self) -> Result<T> {
        assert!(THREAD_ID.get() != usize::MAX);
        while self.get() == Self::WAITING {
            yield_now().await;
        }
        assert!(self.get() == Self::FINISHED);

        self.result.get().unwrap()
    }
}

pub const BLOCK_SIZE: usize = 4096;

pub struct TreeData {
    new_id: u64,
    old_id: u64,
    data: [u8; BLOCK_SIZE],
}

impl Default for TreeData {
    fn default() -> Self {
        Self {
            new_id: Default::default(),
            old_id: Default::default(),
            data: [0u8; BLOCK_SIZE],
        }
    }
}

#[derive(Default)]
pub struct CowShot {
    l0: TreeData,
    l1: TreeData,
    l2: TreeData,
    l3: TreeData,
}

impl CowShot {
    pub fn compare_and_replace(&self, level: u8, other: &mut [u8], other_id: u64) {
        let tree_data = match level {
            0 => &self.l0,
            1 => &self.l1,
            2 => &self.l2,
            3 => &self.l3,
            _ => unreachable!(),
        };

        if tree_data.old_id == other_id {
            other.copy_from_slice(tree_data.data.as_slice());
        }
    }

    pub fn set_data(&mut self, level: u8, data: &mut [u8], ids: (u64, u64)) {
        let tree_data = match level {
            0 => &mut self.l0,
            1 => &mut self.l1,
            2 => &mut self.l2,
            3 => &mut self.l3,
            _ => unreachable!(),
        };
        tree_data.data.copy_from_slice(data);
        tree_data.old_id = ids.0;
        tree_data.new_id = ids.1;
    }
}

pub static CURRENTLY_COMMITTING_TRANSACTION: AtomicU64 = AtomicU64::new(0);
static mut PREVIOUS_COWSHOT: Option<CowShot> = None;

pub async fn with_previous_cowshot<T>(
    txid: u64,
    mut f: impl AsyncFnMut(Option<&CowShot>) -> T,
) -> T {
    check_access(txid);

    #[allow(static_mut_refs)]
    f(unsafe { PREVIOUS_COWSHOT.as_ref() }).await
}

/// __SAFETY__: This must not be called inside the closure passed to [`with_previous_cowshot`]
pub unsafe fn update_cowshot(txid: u64, cowshot: CowShot) {
    check_access(txid);

    #[allow(static_mut_refs)]
    unsafe {
        PREVIOUS_COWSHOT = Some(cowshot);
    }
}

pub fn check_access(txid: u64) {
    if CURRENTLY_COMMITTING_TRANSACTION.load(std::sync::atomic::Ordering::Acquire) != txid {
        unreachable!("Non-committing transactions aren't allowed to access committed data");
    }
}
