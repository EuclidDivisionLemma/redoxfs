#[allow(unused_imports)]
pub use os::*;
use std::{collections::HashMap, fmt::Debug};

#[derive(Debug, Clone)]
pub struct Bitset(Vec<u8>);

unsafe impl Send for Bitset {}

#[derive(Debug)]
pub struct HwInfo {
    cpuset: Bitset,
    numa_set: Bitset,
    cpu_numa_map: HashMap<usize, usize>,
}

impl HwInfo {
    pub fn cpuset(&self) -> &Bitset {
        &self.cpuset
    }

    pub fn nodeset(&self) -> &Bitset {
        &self.numa_set
    }

    pub fn map(&self) -> &HashMap<usize, usize> {
        &self.cpu_numa_map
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

    #[allow(unused)]
    pub fn set(&mut self, i: usize) {
        let (a, b) = (i / 8, i % 8);
        self.0[a] |= 1 << b;
    }

    #[allow(unused)]
    pub fn clear(&mut self, i: usize) {
        let (a, b) = (i / 8, i % 8);
        self.0[a] &= !(1 << b);
    }

    pub fn empty(num_bits: usize) -> Self {
        let mut bitset = Self(Vec::new());
        bitset.0.resize(num_bits.div_ceil(8), 0);
        bitset
    }
}

#[cfg(target_os = "linux")]
mod os {
    use std::collections::HashMap;

    use crate::hw::HwInfo;

    fn cpuset() -> super::Bitset {
        let aff = nix::sched::sched_getaffinity(nix::unistd::getpid()).unwrap();
        let num_cpus = std::thread::available_parallelism().unwrap().get();
        let mut cpuset = super::Bitset(Vec::new());
        cpuset.0.resize(num_cpus.div_ceil(8), 0);

        (0..num_cpus)
            .filter(|e| aff.is_set(*e).unwrap())
            .for_each(|e| cpuset.set(e));

        cpuset
    }

    fn numa_set() -> super::Bitset {
        let mut bitset = super::Bitset(Vec::new());

        let f = || -> std::io::Result<super::Bitset> {
            for entry in std::fs::read_dir("/sys/devices/system/node")? {
                let name = entry?.file_name();
                let name = name.to_str().unwrap();

                if name.starts_with("node") {
                    let node_id = name.strip_prefix("node").unwrap().parse::<usize>().unwrap();
                    let index = node_id / 8;
                    if index + 1 >= bitset.0.len() {
                        bitset.0.resize(index + 1, 0);
                    }
                    bitset.set(node_id);
                }
            }

            Ok(bitset)
        };

        f().unwrap_or(super::Bitset(vec![1]))
    }

    fn node_cpu_map(numa_set: &mut super::Bitset, cpuset: &super::Bitset) -> HashMap<usize, usize> {
        let mut f = || -> std::io::Result<_> {
            let mut hashmap = HashMap::new();

            if numa_set.entries().count() == 1 {
                cpuset.entries().for_each(|e| {
                    hashmap.insert(e, 0);
                });
                return Ok(hashmap);
            }

            for entry in std::fs::read_dir("/sys/devices/system/node")? {
                let entry = entry?;
                let node_name = entry.file_name();
                let node_name = node_name.to_str().expect("node_name UTF-8 error");
                if node_name.starts_with("node") {
                    for f in std::fs::read_dir(entry.path())? {
                        let cpu_name = f?.file_name();
                        let cpu_name = cpu_name.to_str().expect("cpu name utf-8 error");
                        if cpu_name.starts_with("cpu") {
                            let Ok(cpu_id) = cpu_name
                                .strip_prefix("cpu")
                                .expect("cpu must be followed by a number")
                                .parse()
                            else {
                                continue;
                            };
                            let Ok(node_id) = node_name
                                .strip_prefix("node")
                                .expect("node must be followed by a number")
                                .parse()
                            else {
                                continue;
                            };
                            if cpuset.get(cpu_id) {
                                hashmap.insert(cpu_id, node_id);
                            } else {
                                numa_set.clear(node_id);
                            }
                        }
                    }
                }
            }

            Ok(hashmap)
        };

        f().unwrap()
    }

    pub fn init() -> HwInfo {
        let cpuset = cpuset();
        let mut numa_set = numa_set();
        let cpu_numa_map = node_cpu_map(&mut numa_set, &cpuset);
        HwInfo {
            cpuset,
            numa_set,
            cpu_numa_map,
        }
    }
}

#[cfg(target_os = "redox")]
mod os {

    use std::{collections::HashMap, fs::File, io::Read, slice};

    use syscall::CpuSet;

    use crate::hw::HwInfo;

    pub fn init() -> HwInfo {
        // todo: `libredox::call::sched_get_affinity` returns `Err(EOPNOTSUPP)`
        // find out why
        let thread_fd = libredox::call::current_thread_fd_unstable();

        let sched_affinity =
            libredox::Fd::new(libredox::call::dup(thread_fd, b"sched-affinity").unwrap());
        let mut cpuset = CpuSet::empty();
        sched_affinity
            .read(unsafe {
                slice::from_raw_parts_mut(
                    core::ptr::from_mut(&mut cpuset) as *mut u8,
                    size_of::<CpuSet>(),
                )
            })
            .unwrap();
        let cpuset = super::Bitset(bytemuck::cast_slice(cpuset.raw()).to_vec());
        let mut nodeset = CpuSet::empty();
        let mut hashmap = HashMap::new();

        let mut info = String::new();
        if let Ok(mut f) = File::open("/scheme/sys/numa")
            && let Ok(_) = f.read_to_string(&mut info)
        {
            let mut info = info.lines();
            let first_line = info.next().unwrap();
            if first_line == "The system has no support for NUMA" {
                for i in cpuset.entries() {
                    hashmap.insert(i, 0);
                }

                return HwInfo {
                    cpuset,
                    numa_set: super::Bitset(vec![1]),
                    cpu_numa_map: hashmap,
                };
            }
            let num_nodes = first_line[12..].parse::<usize>().unwrap();

            for node_id in 0..num_nodes {
                let _ = info.next().unwrap();
                info.next().unwrap()[7..]
                    .split(" ")
                    .filter_map(|e| e.parse::<usize>().ok())
                    .filter(|e| cpuset.get(*e))
                    .for_each(|e| {
                        assert!(hashmap.insert(e, node_id).is_none());
                    });
                let _ = info.next().unwrap();
                nodeset.set(node_id).unwrap();
            }

            return HwInfo {
                cpuset,
                numa_set: super::Bitset(bytemuck::cast_slice(nodeset.raw()).to_vec()),
                cpu_numa_map: hashmap,
            };
        }

        HwInfo {
            cpuset,
            numa_set: super::Bitset(vec![1]),
            cpu_numa_map: hashmap,
        }
    }
}
