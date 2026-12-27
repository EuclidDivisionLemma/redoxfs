use alloc::sync::Arc;
use concurrent_queue::ConcurrentQueue;
use core::sync::atomic::AtomicBool;
use futures_lite::future::yield_now;
use redox_scheme::{
    Request, RequestKind, Response, SignalBehavior, Socket,
    scheme::{SchemeAsync, SchemeState},
};
use runtime::{
    NUM_SHARDS, ONGOING_TRANSACTIONS, Runtime, SINGLE_THREADED, Shard, Sharded, THREAD_ID,
    THREADS_READY,
};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::{io, sync::Condvar};
use syscall::{EAGAIN, Result};

use crate::{Allocator, Disk, FileSystem, IS_UMT, allocator::get_unuseable_count};

use self::scheme::FileScheme;

pub mod resource;
pub mod scheme;

pub static ALL_THREADS_SHUTDOWN: AtomicBool = AtomicBool::new(false);

pub static SCHEME_REQUEST_QUEUE: ConcurrentQueue<Request> = ConcurrentQueue::unbounded();
pub static SCHEME_RESPONSE_QUEUE: ConcurrentQueue<Response> = ConcurrentQueue::unbounded();

static REQUEST_AVAILABLE: std::sync::Mutex<bool> = std::sync::Mutex::new(false);

fn thread_main<D: Disk + Send + 'static>(
    mut scheme: FileScheme<D>,
    thread_id: usize,
    condvar: Arc<Condvar>,
) {
    THREAD_ID.with(|e| e.set(thread_id));
    log::trace!("Thread {} starting", THREAD_ID.get());

    // normally this isn't okay. but since none of the current scheme calls make use of `SchemeState`,
    // it should be fine.
    let mut scheme_state = SchemeState::new();
    let handle_tasks = async {
        loop {
            let request = match SCHEME_REQUEST_QUEUE.pop() {
                Ok(v) => v,
                Err(concurrent_queue::PopError::Closed) => break,
                Err(concurrent_queue::PopError::Empty) => {
                    let mut request_available = REQUEST_AVAILABLE.lock().expect("Poison");
                    while !*request_available {
                        request_available =
                            condvar.wait(request_available).expect("Failed to wait");
                    }
                    *request_available = false;
                    continue;
                }
            };
            log::trace!("Thread {} found: {:?}", THREAD_ID.get(), request);
            let response = match request.kind() {
                RequestKind::Call(call) => call.handle_async(&mut scheme, &mut scheme_state).await,
                RequestKind::SendFd(send_fd_request) => {
                    let result = scheme.on_sendfd(&send_fd_request).await;
                    Response::new(result, send_fd_request)
                }
                RequestKind::OnClose { id } => {
                    scheme.on_close(id).await;
                    scheme_state.on_close(id);
                    yield_now().await;
                    continue;
                }
                RequestKind::OnDetach { id, pid } => {
                    let Ok(inode) = <FileScheme<D> as SchemeAsync>::inode(&mut scheme, id).await
                    else {
                        log::warn!("RequestKind::OnDetach with invalid `id`");
                        continue;
                    };
                    scheme_state.on_detach(id, inode, pid);
                    continue;
                }
                _ => {
                    yield_now().await;
                    continue;
                }
            };

            match SCHEME_RESPONSE_QUEUE.push(response) {
                Ok(_) => (),
                Err(concurrent_queue::PushError::Closed(_)) => {
                    unreachable!("Did not expect queue to close")
                }
                Err(concurrent_queue::PushError::Full(_)) => {
                    unreachable!("Unbounded queue can't run out of space");
                }
            }
            log::trace!("Thread {} wrote reponse", THREAD_ID.get());
            yield_now().await;
        }
    };

    let executor = smol::LocalExecutor::new();

    futures_lite::future::block_on(executor.run(handle_tasks));
}

async fn handle<D: Disk + Send + 'static>(
    mut shutdown: impl FnMut(),
    socket: &Socket,
    allocator: Arc<async_lock::Mutex<Allocator>>,
    condvar: Arc<Condvar>,
) -> Result<()> {
    let mut shutdown = async || -> Result<()> {
        while IS_UMT.load(Ordering::Relaxed) == 0 {
            yield_now().await;
        }
        shutdown();
        ALL_THREADS_SHUTDOWN.store(true, Ordering::Relaxed);
        Ok(())
    };

    let put_requests = async || -> Result<()> {
        let mut requests = Vec::with_capacity(*NUM_SHARDS.get().unwrap());

        while IS_UMT.load(Ordering::Relaxed) == 0 {
            if get_unuseable_count() >= 250000 {
                while ONGOING_TRANSACTIONS.load(Ordering::Relaxed) != 0 {
                    yield_now().await;
                }
                let mut allocator = allocator.lock().await;
                allocator.recyle();
            }

            match socket.read_requests(&mut requests, SignalBehavior::Restart) {
                Ok(_) => (),
                Err(e) if e.errno == EAGAIN => {
                    yield_now().await;
                    continue;
                }
                Err(e) => Err(e).unwrap(),
            }
            for request in core::mem::replace(
                &mut requests,
                Vec::with_capacity(*NUM_SHARDS.get().unwrap()),
            ) {
                let mut available = REQUEST_AVAILABLE.lock().expect("Poison");
                SCHEME_REQUEST_QUEUE.push(request).map_err(|_| ()).unwrap();
                *available = true;
                condvar.notify_one();
            }
            yield_now().await;
        }
        // wait for workers to consume pending requests
        while !SCHEME_REQUEST_QUEUE.is_empty() {
            yield_now().await
        }
        assert!(SCHEME_REQUEST_QUEUE.close());
        Ok(())
    };

    let pull_responses = async || -> Result<()> {
        loop {
            match SCHEME_RESPONSE_QUEUE.pop() {
                Ok(v) => assert!({ socket.write_response(v, SignalBehavior::Restart)? }),
                Err(concurrent_queue::PopError::Closed) => unreachable!(),
                Err(concurrent_queue::PopError::Empty) => {
                    if ALL_THREADS_SHUTDOWN.load(Ordering::Relaxed) {
                        break;
                    }
                }
            }
            yield_now().await;
        }
        assert!(SCHEME_RESPONSE_QUEUE.close());
        Ok(())
    };

    let executor = smol::LocalExecutor::new();

    let jh0 = executor.spawn(put_requests());
    let jh1 = executor.spawn(shutdown());
    let jh2 = executor.spawn(pull_responses());

    let f = async || -> Result<()> {
        jh1.await?;
        jh0.await?;
        jh2.await?;
        Ok(())
    };
    executor.run(f()).await?;
    Ok(())
}

//FIXME: mut callback is not mut
#[allow(unused_mut)]

pub fn mount<D, P, T, F>(
    mut filesystem: FileSystem<D>,
    mountpoint: P,
    mut callback: F,
) -> io::Result<T>
where
    D: Disk + Send + 'static,
    P: AsRef<Path>,
    F: FnOnce(&Path) -> T,
{
    THREAD_ID.set(usize::MAX);
    let hw_info = runtime::hw::init();

    if hw_info.cpuset().entries().count() < 2 {
        log::error!("RedoxFS needs at least 2 CPUs to work");
        std::process::exit(-1);
    }
    // leave one cpu for this thread and another CPU for all other processes
    let num_shards = hw_info.cpuset().entries().count() - 1;

    if num_shards == 1 {
        SINGLE_THREADED.store(true, Ordering::Relaxed);
    }
    NUM_SHARDS.set(num_shards).unwrap();

    let mut runtime = Runtime::<FileScheme<D>>::new(hw_info);

    let mountpoint = mountpoint.as_ref();
    let socket = Arc::new(Socket::nonblock()?);

    let scheme_name = format!("{}", mountpoint.display());
    let mounted_path = format!("/scheme/{}", mountpoint.display());

    let master_fs = Sharded::new(filesystem.clone());
    let allocator = master_fs.allocator.clone();

    let mut shards = filesystem.shards(num_shards).map(|e| Sharded::new(e));

    let mut scheme = FileScheme::new(scheme_name, mounted_path.clone(), master_fs, socket.clone())?;
    let shards = shards.map(|e| scheme.new_additional(e)).collect::<Vec<_>>();
    runtime.set_shards(shards);

    redox_scheme::scheme::register_async_scheme(
        &socket,
        &format!("{}", mountpoint.display()),
        &mut scheme,
    )?;
    let res = callback(Path::new(&mounted_path));
    runtime.start_threads(thread_main);
    THREADS_READY.store(true, Ordering::SeqCst);
    let condvar = runtime.condvar.clone();
    futures_lite::future::block_on(handle::<D>(
        || runtime.end_threads(),
        &socket,
        allocator,
        condvar,
    ))?;

    // Cleanup on unmount
    futures_lite::future::block_on(scheme.fs.cleanup())?;

    Ok(res)
}
