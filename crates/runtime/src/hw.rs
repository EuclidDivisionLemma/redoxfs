#[allow(unused_imports)]
pub use os::*;
use std::{collections::HashMap, fmt::Debug};

pub struct Bitset(Vec<u8>);

#[derive(Debug)]
pub struct HwInfo {
    cpuset: Bitset,
    numa_set: Option<Bitset>,
    cpu_numa_map: Option<HashMap<usize, usize>>,
}

impl Debug for Bitset {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let inner = self.0.as_slice();
        f.debug_tuple("Bitset")
            .field_with(|f| {
                for i in inner {
                    write!(f, "{:#b} ", i)?;
                }
                Ok(())
            })
            .finish()
    }
}

impl Bitset {
    pub fn num_bits(&self) -> usize {
        self.0.len() * 8
    }

    /// Panics if `i` is out of bounds. So always check with `Self::num_bits`.
    pub fn get(&self, i: usize) -> bool {
        let (a, b) = (i / 8, i % 8);
        self.0[a] & (1 << b) != 0
    }

    pub fn entries(&self) -> impl Iterator<Item = usize> {
        (0..self.num_bits()).filter(|e| self.get(*e))
    }
}

#[cfg(target_os = "linux")]
mod os {
    use core::slice;
    use std::{
        collections::HashMap,
        os::raw::{c_int, c_ulong, c_void},
        ptr,
    };

    use errno::errno;
    use syscall::{EOPNOTSUPP, ERANGE, Error, Result};

    use crate::hw::HwInfo;

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    pub const MAX_NODES: usize = 128;

    #[cfg(all(not(target_arch = "x86"), not(target_arch = "x86_64")))]
    pub const MAX_NODES: usize = 2048;

    unsafe extern "C" {
        fn numa_available() -> c_int;
        fn numa_allocate_cpumask() -> *mut Bitmask;
        fn numa_node_to_cpus(node: c_int, bitmask: *mut Bitmask) -> c_int;
        // fn numa_free_cpumask(mask: *mut Bitmask);
        static numa_all_nodes_ptr: *const Bitmask;
        static numa_all_cpus_ptr: *const Bitmask;
    }

    #[repr(C)]
    struct Bitmask {
        size: c_ulong,
        maskp: *const c_ulong,
    }

    impl Bitmask {
        pub fn as_bitset(&self) -> super::Bitset {
            let mask =
                unsafe { slice::from_raw_parts(self.maskp as *const u8, self.size as usize / 8) };
            super::Bitset(mask.to_vec())
        }
    }

    fn cpuset() -> super::Bitset {
        if unsafe { numa_available() } == -1 {
            return super::Bitset(
                std::thread::available_parallelism()
                    .unwrap()
                    .get()
                    .to_ne_bytes()
                    .to_vec(),
            );
        }

        let mask = unsafe { &*numa_all_cpus_ptr };
        mask.as_bitset()
    }

    fn numa_set() -> Result<super::Bitset> {
        if unsafe { numa_available() } == -1 {
            return Err(Error::new(EOPNOTSUPP));
        }

        let mask = unsafe { &*numa_all_nodes_ptr };
        Ok(mask.as_bitset())
    }

    fn node_cpu_map(numa_set: &super::Bitset) -> Result<HashMap<usize, usize>> {
        if unsafe { numa_available() } == -1 {
            return Err(Error::new(EOPNOTSUPP));
        }
        let cpuset = unsafe { &mut *numa_allocate_cpumask() };
        let mut hashmap = HashMap::new();

        for node_id in numa_set.entries() {
            if unsafe { numa_node_to_cpus(node_id as c_int, cpuset) } == -1 {
                assert!(errno().0 != ERANGE);
                return Err(Error::new(errno().0));
            }

            for cpu_id in cpuset.as_bitset().entries() {
                hashmap.insert(cpu_id, node_id);
            }

            *cpuset = unsafe { core::mem::zeroed() };
        }

        // todo
        // unsafe {
        //     numa_free_cpumask(ptr::from_mut(cpuset));
        // }

        Ok(hashmap)
    }

    pub fn init() -> HwInfo {
        HwInfo {
            cpuset: cpuset(),
            numa_set: numa_set().ok(),
            cpu_numa_map: numa_set().map(|e| node_cpu_map(&e).unwrap()).ok(),
        }
    }
}

#[cfg(target_os = "redox")]
mod os {
    use std::{fs::File, io::Read};

    pub fn init() {
        todo!()
    }
}
