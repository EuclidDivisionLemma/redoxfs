//! The RedoxFS Runtime Library
//!
//! Original Author: [EuclidDivisionLemma](https://gitlab.redox-os.org/EuclidDivisionLemma/)
//!
//! Created: 26 November 2026

#![feature(fn_traits)]

pub mod hw;
mod runner;

use std::{
    cell::{Cell, OnceCell},
    ops::{Deref, DerefMut},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64},
    },
};

use concurrent_queue::ConcurrentQueue;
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
    requestor: usize,
    /// A per-thread unique number that identifies this request.
    id: u64,
    pub request: ShardRequestKind,
}

impl ShardRequest {
    pub fn prepare(requestor: usize, request: ShardRequestKind) -> Self {
        Self {
            requestor,
            id: SHARD_REQUEST_ID.with(|e| e.fetch_add(1, std::sync::atomic::Ordering::Relaxed)),
            request,
        }
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn thread_id(&self) -> usize {
        self.requestor
    }
}

pub enum ShardRequestKind {
    Read(u64, usize),    // block-addr, num bytes
    Write(u64, Vec<u8>), // block addr, data to write
}

pub struct ShardResponse {
    /// The thread for which this response is intended. This is same as the `requestor` field of the
    /// corresponding request.
    pub recipient: usize,
    /// A per-thread unique number that identifies the request corresponding to this reponse.
    pub id: u64,
    pub response: ShardResponseKind,
}

pub enum ShardResponseKind {
    Read(Result<Vec<u8>>),
    Write(Result<usize>), // num blocks
}

pub type ShardRequestQueue = Arc<ConcurrentQueue<ShardRequest>>;
pub type ShardResponseQueue = Arc<ConcurrentQueue<ShardResponse>>;

pub struct ThreadInfo {
    pub num_shards: usize,
    pub start: u64,
    pub end: u64,
}

thread_local! {
    pub static PRIVATE_SHARD_REQUEST_QUEUE: OnceCell<ShardRequestQueue> = OnceCell::new();
    pub static PRIVATE_SHARD_RESPONSE_QUEUE: OnceCell<ShardResponseQueue> = OnceCell::new();
    pub static WAIT_TO_POP: AtomicBool = AtomicBool::new(false);
    pub static THREAD_ID: Cell<usize> = Cell::new(0);
}

pub static GLOBAL_SHARD_REQUEST_QUEUE: ConcurrentQueue<ShardRequest> = ConcurrentQueue::unbounded();
pub static GLOBAL_SHARD_RESPONSE_QUEUE: ConcurrentQueue<ShardResponse> =
    ConcurrentQueue::unbounded();

pub static THREADS_READY: AtomicBool = AtomicBool::new(false);
