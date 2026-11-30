use core::alloc;
use std::{
    ops::{Add, AddAssign},
    sync::{Arc, atomic::AtomicUsize},
};

use async_task::{Runnable, Task};
use concurrent_queue::ConcurrentQueue;
#[cfg(target_os = "redox")]
use syscall::CpuSet;
use syscall::Result;

use crate::hw::{self, Bitset, HwInfo};

pub struct LocalRuntime<T> {
    receiver: Receiver<Runnable>,
    local_data: Option<T>,
}

impl<T> LocalRuntime<T> {
    fn run(&self) {
        loop {
            if self.receiver.closed() && self.receiver.empty() {
                break;
            }

            let runnable = self.receiver.recv();
            runnable.run();
        }
    }
}

pub struct ThreadPool {
    num_cpus: usize,
    cpuset: Bitset,
    threads: Vec<(usize, std::thread::JoinHandle<()>)>, // (cpuid, join handle)
    queue: Sender<Runnable>,
}

impl ThreadPool {
    pub fn optionally_progenate<T: 'static>(&mut self, f: fn(LocalRuntime<T>)) {
        if self.threads.len() <= self.queue.0.len() || self.threads.len() + 1 > self.num_cpus {
            return;
        }

        let Some(cpu_id) = self.cpuset.entries().last() else {
            return;
        };

        self.cpuset.clear(cpu_id);
        let receiver = Receiver(self.queue.0.clone());

        self.threads.push((
            cpu_id,
            std::thread::spawn(move || {
                f.call_once((LocalRuntime {
                    receiver,
                    local_data: Option::<T>::None,
                },));
            }),
        ));
    }
}

pub struct Runtime<T: 'static> {
    hw_info: HwInfo,
    thread_pool: Vec<(usize, ThreadPool)>, // (numa node id, threadpool)
    next: usize,
    entry: fn(LocalRuntime<T>),
}

#[derive(Debug, Clone)]
pub struct Sender<T>(Arc<ConcurrentQueue<T>>);

#[derive(Debug)]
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

impl<T> Runtime<T> {
    pub fn new(f: fn(LocalRuntime<T>)) -> Self {
        let hw_info = hw::init();
        let mut thread_pool = Vec::new();

        for node_id in hw_info.nodeset().entries() {
            let cpus = hw_info
                .map()
                .iter()
                .filter(|(_, v)| **v == node_id)
                .map(|(k, _)| k);
            let num_cpus = cpus.clone().count();
            let mut cpuset = Bitset::empty(num_cpus);
            cpus.for_each(|e| cpuset.set(*e));

            thread_pool.push((
                node_id,
                ThreadPool {
                    num_cpus,
                    cpuset,
                    threads: Vec::new(),
                    queue: Sender(Arc::new(ConcurrentQueue::unbounded())),
                },
            ));
        }

        Runtime {
            hw_info,
            thread_pool,
            next: 0,
            entry: f,
        }
    }

    pub fn spawn<S: Send + 'static>(
        &mut self,
        f: impl Future<Output = S> + Send + 'static,
    ) -> Task<S> {
        self.next = self.next.wrapping_add(1);
        let current_len = self.thread_pool.len();
        let threadpool = &mut self.thread_pool[self.next % current_len].1;
        threadpool.optionally_progenate(self.entry.clone());
        let sender = Sender(threadpool.queue.0.clone());

        let (runnable, task) = async_task::spawn(f, move |r| sender.send(r));
        runnable.run();
        task
    }

    pub fn block_on<S>(&self, f: impl Future<Output = S> + Send + 'static) -> S {
        pollster::block_on(f)
    }
}
