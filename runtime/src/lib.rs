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
    cell::{Cell, LazyCell},
    num::NonZeroU64,
    ops::{Deref, DerefMut},
    slice,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicU64, AtomicUsize},
    },
};

use futures_lite::future::yield_now;
use patricia_tree::{GenericPatriciaSet, PatriciaMap, PatriciaSet};
pub use runner::{Receiver, Runtime, Sender};

use smol_str::SmolStr;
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

#[derive(Debug, PartialEq, Clone, Copy)]
pub enum TreeDataPosition {
    L3,
    L2(usize),
    L1(usize, usize),
    L0(usize, usize, usize),
}

impl TreeDataPosition {
    pub fn level(&self) -> u8 {
        match self {
            TreeDataPosition::L3 => 3,
            TreeDataPosition::L2(_) => 2,
            TreeDataPosition::L1(_, _) => 1,
            TreeDataPosition::L0(_, _, _) => 0,
        }
    }

    pub fn indices(&self) -> (Option<usize>, Option<usize>, Option<usize>) {
        match *self {
            TreeDataPosition::L3 => (None, None, None),
            TreeDataPosition::L2(i3) => (Some(i3), None, None),
            TreeDataPosition::L1(i3, i2) => (Some(i3), Some(i2), None),
            TreeDataPosition::L0(i3, i2, i1) => (Some(i3), Some(i2), Some(i1)),
        }
    }

    pub fn is_parent(&self, possible_child: Self) -> bool {
        match *self {
            TreeDataPosition::L3 => possible_child.level() == 2,
            TreeDataPosition::L2(i3) => {
                possible_child.level() == 1
                    && possible_child.indices().0.expect("Level 2 must have i3") == i3
            }
            TreeDataPosition::L1(i3, i2) => {
                if possible_child.level() != 0 {
                    return false;
                }
                let (child_i3, child_i2) = (
                    possible_child.indices().0.expect("Level 1 must have i3"),
                    possible_child.indices().1.expect("Level 1 must have i3"),
                );
                i3 == child_i3 && i2 == child_i2
            }
            TreeDataPosition::L0(_, _, _) => unimplemented!("cannot check parentage"),
        }
    }
}

#[derive(Debug)]
pub struct TreeData {
    indices: Option<TreeDataPosition>,
    data: [u8; BLOCK_SIZE],
}

impl Default for TreeData {
    fn default() -> Self {
        Self {
            indices: None,
            data: [0u8; BLOCK_SIZE],
        }
    }
}

#[derive(Default, Debug)]
pub struct CowShot {
    l0: Vec<TreeData>,
    l1: Vec<TreeData>,
    l2: Vec<TreeData>,
    l3: Vec<TreeData>,
}

impl CowShot {
    pub fn compare_and_replace(
        &mut self,
        level: u8,
        other: &mut [u8],
        other_indices: TreeDataPosition,
    ) -> bool {
        assert!(level == other_indices.level());
        let tree_nodes = match level {
            0 => &self.l0,
            1 => &self.l1,
            2 => &self.l2,
            3 => &self.l3,
            _ => unreachable!(),
        };
        // there can only be one tree node at level 3 which is the root node
        if level == 3 {
            assert!(tree_nodes.len() == 1);
        }

        for tree_node in tree_nodes {
            let Some(indices) = tree_node.indices else {
                unreachable!("Tree data indices must be initialised")
            };

            if indices == other_indices {
                other.copy_from_slice(tree_node.data.as_slice());
                return true;
            }
        }

        false
    }

    pub fn set_data(&mut self, level: u8, data: &[u8], indices: TreeDataPosition) {
        assert!(level == indices.level());

        let tree_nodes = match level {
            0 => &mut self.l0,
            1 => &mut self.l1,
            2 => &mut self.l2,
            3 => &mut self.l3,
            _ => unreachable!(),
        };
        let node = tree_nodes.push_mut(TreeData {
            indices: Some(indices),
            data: [0u8; BLOCK_SIZE],
        });

        node.data.copy_from_slice(data);
    }
}

pub static SINGLE_THREADED: AtomicBool = AtomicBool::new(false);
pub static ONGOING_TRANSACTIONS: AtomicU64 = AtomicU64::new(0);
