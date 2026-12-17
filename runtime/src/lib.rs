//! The RedoxFS Runtime Library
//!
//! Original Author: [EuclidDivisionLemma](https://gitlab.redox-os.org/EuclidDivisionLemma/)
//!
//! Created: 26 November 2026

#![feature(fn_traits)]

pub mod hw;
mod runner;

use std::{
    cell::Cell,
    ops::{Deref, DerefMut},
    sync::{
        OnceLock,
        atomic::{AtomicBool, AtomicU64},
    },
};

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
