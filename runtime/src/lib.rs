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
    cell::{Cell, OnceCell, UnsafeCell},
    ops::{Deref, DerefMut},
    slice,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicIsize, AtomicU64, AtomicUsize},
    },
};

use concurrent_queue::ConcurrentQueue;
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

pub struct ShardRequest {
    /// The thread that initiated the request.
    pub requestor: usize,
    pub counter: Arc<AtomicIsize>,
    pub request: ShardRequestKind,
}

pub enum ShardRequestKind {
    Read(u64, OwnedArray<true>),   // block-addr, buf to read into
    Write(u64, OwnedArray<false>), // block addr, data to write
}

pub type ShardRequestQueue = Arc<ConcurrentQueue<ShardRequest>>;

pub struct ThreadInfo {
    pub num_shards: usize,
    pub start: u64,
    pub end: u64,
}

thread_local! {
    pub static PRIVATE_SHARD_REQUEST_QUEUE: OnceCell<ShardRequestQueue> = OnceCell::new();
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

impl<const MUTABLE: bool> Drop for OwnedArray<MUTABLE> {
    fn drop(&mut self) {
        assert!(!self.carved, "Attempt to drop carved slice");
        let _ = unsafe { Vec::from_raw_parts(self.start, self.length, self.capacity) };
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

pub struct MasterThreadRequestStatus<T> {
    status: AtomicUsize,
    result: UnsafeCell<Option<Result<T>>>,
}

impl<T: Copy> MasterThreadRequestStatus<T> {
    pub const WAITING: usize = 0;
    pub const FINISHED: usize = 1;

    pub fn new() -> Self {
        Self {
            status: AtomicUsize::new(Self::WAITING),
            result: UnsafeCell::new(None),
        }
    }

    pub fn get(&self) -> usize {
        self.status.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn finish(&self, result: Result<T>) {
        assert!(THREAD_ID.get() == usize::MAX);
        // the first assert guarantees that we are the exclusive mutator
        // since only 2 threads are allowed to access it
        assert!(unsafe { self.result.as_mut_unchecked().replace(result).is_none() });
        self.status
            .store(Self::FINISHED, std::sync::atomic::Ordering::Relaxed);
    }

    pub async fn result(&self) -> Result<T> {
        assert!(THREAD_ID.get() != usize::MAX);
        while self.get() == Self::WAITING {
            yield_now().await;
        }
        assert!(self.get() == Self::FINISHED);
        // the first assert guarantees that we are the exclusive accessor
        // since only 2 threads are allowed to access it
        unsafe { self.result.as_ref_unchecked().unwrap() }
    }
}
