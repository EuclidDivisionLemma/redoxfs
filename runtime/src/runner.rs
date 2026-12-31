use std::sync::{Arc, Condvar};

use concurrent_queue::ConcurrentQueue;

use crate::{
    NUM_WORKERS,
    hw::{Bitset, HwInfo},
};

pub struct ThreadPool {
    cpuset: Bitset,
    threads: Vec<(usize, usize, Option<std::thread::JoinHandle<()>>)>, // (thread_id, cpuid, join handle)
}

impl ThreadPool {
    pub fn spawn_on_each<T: Send + 'static>(
        &mut self,
        f: fn(T, usize, Arc<Condvar>),
        worker_data: &mut Vec<Option<T>>,
        thread_id: &mut usize,
        condvar: &Arc<Condvar>,
    ) {
        for cpu_id in self.cpuset.entries() {
            let current = *thread_id;
            if current >= *NUM_WORKERS.get().unwrap() {
                return;
            }
            *thread_id += 1;
            let data = worker_data[current].take().unwrap();
            let this_condvar = condvar.clone();
            self.threads.push((
                current,
                cpu_id,
                Some(
                    std::thread::Builder::new()
                        .stack_size(4194304) // set 4 MiB stack size (3 MiB works, while 2MiB crashes)
                        .spawn(move || {
                            // todo: pinning (i.e setting affinity) causes boot to hang:
                            //
                            // let mut bitset = Bitset::empty(num_cpus);
                            // bitset.set(cpu_id);
                            // sched_setaffinity(&bitset).unwrap();
                            f(data, current, this_condvar)
                        })
                        .expect(
                            &format!(
                                "Failed to spawn worker thread {} on CPU {}",
                                current, cpu_id,
                            )
                            .to_string(),
                        ),
                ),
            ));
        }
    }
}

pub struct Runtime<T> {
    hw_info: HwInfo,
    thread_pool: Vec<(usize, ThreadPool)>, // (numa node id, threadpool)
    worker_data: Vec<Option<T>>,
    pub condvar: Arc<Condvar>,
}

#[derive(Debug, Clone)]
pub struct Sender<T>(Arc<ConcurrentQueue<T>>);

#[derive(Debug, Clone)]
pub struct Receiver<T>(Arc<ConcurrentQueue<T>>);

impl<T> Sender<T> {
    pub fn send(&self, v: T) {
        self.0.push(v).map_err(|_| ()).unwrap();
    }

    pub fn closed(&self) -> bool {
        self.0.is_closed()
    }

    pub fn close(self) {
        if self.0.is_closed() {
            unreachable!()
        }

        self.0.close();
    }

    pub fn empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl<T> Receiver<T> {
    pub fn recv(&self) -> T {
        self.0.pop().map_err(|_| ()).unwrap()
    }

    pub fn closed(&self) -> bool {
        self.0.is_closed()
    }

    pub fn empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl<T: Send + 'static> Runtime<T> {
    pub fn new(hw_info: HwInfo) -> Self {
        let mut thread_pool = Vec::new();
        let first_cpu = hw_info.cpuset().entries().next().unwrap();

        for node_id in hw_info.nodeset().entries() {
            let cpus = hw_info
                .map()
                .iter()
                .filter(|(c, v)| **v == node_id && **c != first_cpu)
                .map(|(k, _)| k);
            let num_cpus = cpus.clone().count();
            let mut cpuset = Bitset::empty(num_cpus);
            cpus.for_each(|e| cpuset.set(*e));

            thread_pool.push((
                node_id,
                ThreadPool {
                    cpuset,
                    threads: Vec::new(),
                },
            ));
        }

        Runtime {
            hw_info,
            thread_pool,
            worker_data: Vec::new(),
            condvar: Arc::new(Condvar::new()),
        }
    }

    pub fn set_worker_data(&mut self, worker_data: Vec<T>) {
        self.worker_data = worker_data.into_iter().map(|e| Some(e)).collect();
    }

    /// Starts worker threads and pins each of them to a single CPU. The thread then starts with the
    /// passed function.
    pub fn start_threads(&mut self, f: fn(T, usize, Arc<Condvar>)) {
        let mut thread_id = 0;
        self.thread_pool.iter_mut().for_each(|(_, thread_pool)| {
            thread_pool.spawn_on_each(f, &mut self.worker_data, &mut thread_id, &self.condvar);
        });
    }

    pub fn hw_info(&self) -> &HwInfo {
        &self.hw_info
    }

    pub fn end_threads(&mut self) {
        self.thread_pool.iter_mut().for_each(|(_, e)| {
            e.threads.iter_mut().for_each(|(_, _, e)| {
                let jh = e.take().unwrap();
                jh.join().unwrap()
            })
        });
    }
}
