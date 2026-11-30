//! The RedoxFS Runtime Library
//!
//! Original Author: [EuclidDivisionLemma](https://gitlab.redox-os.org/EuclidDivisionLemma/)
//!
//! Created: 26 November 2026

#![feature(fn_traits)]

mod hw;
mod runner;

pub use runner::Runtime;
use syscall::error::Result;

use crate::hw::Bitset;

pub fn sched_setaffinity(cpuset: &Bitset) -> Result<()> {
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
