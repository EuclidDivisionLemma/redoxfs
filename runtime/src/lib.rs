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

pub struct ThreadInfo {
    pub num_workers: usize,
    pub start: u64,
    pub end: u64,
}

thread_local! {
    pub static THREAD_ID: Cell<usize> = Cell::new(usize::MAX);
}

/// The number of worker threads. This is the number of threads that handle scheme requests.
pub static NUM_WORKERS: OnceLock<usize> = OnceLock::new();

/// This static is set to `true` once all the worker threads have started running.
pub static THREADS_READY: AtomicBool = AtomicBool::new(false);

/// This must set to `true` if and only if there's a single thread handling a single request
/// at a time, moving to others only after the former finishes. Crucially, this means that even when
/// using only a single worker thread, multiple async tasks must not be spawned.
pub static NO_PREEMPTION: OnceLock<bool> = OnceLock::new();

/// When a new transaction is created, this counter is incremented. After a transaction commits,
/// this is decremented. This is used to wait for all ongoing transactions to complete.
pub static ONGOING_TRANSACTIONS: AtomicU64 = AtomicU64::new(0);
