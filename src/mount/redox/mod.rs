use alloc::sync::Arc;
use concurrent_queue::ConcurrentQueue;
use core::{cell::RefCell, sync::atomic::AtomicBool};
use dashmap::DashMap;
use futures_lite::future::yield_now;
use redox_scheme::{
    Request, RequestKind, Response, SignalBehavior, Socket,
    scheme::{SchemeAsync, SchemeState, SchemeSync},
};
use runtime::{
    NUM_SHARDS, PRIVATE_SHARD_REQUEST_QUEUE, Runtime, Shard, ShardRequestKind, ShardRequestQueue,
    Sharded, THREAD_ID, THREADS_READY,
};
use std::io;
use std::path::Path;
use std::sync::atomic::Ordering;
use syscall::{EAGAIN, EIO, ENOSPC, Error, Result};

use crate::{
    Disk, FileSystem, IS_UMT,
    filesystem::{GLOBAL_REQUEST_QUEUE, MasterThreadRequest},
};

use self::scheme::FileScheme;

pub mod resource;
pub mod scheme;

pub static ALL_THREADS_SHUTDOWN: AtomicBool = AtomicBool::new(false);

pub static SCHEME_REQUEST_QUEUE: ConcurrentQueue<Request> = ConcurrentQueue::unbounded();
pub static SCHEME_RESPONSE_QUEUE: ConcurrentQueue<Response> = ConcurrentQueue::unbounded();

fn thread_main<D: Disk + Send + 'static>(
    scheme: FileScheme<D>,
    thread_id: usize,
    shard_requests: ShardRequestQueue,
) {
    PRIVATE_SHARD_REQUEST_QUEUE.with(|e| e.set(shard_requests).unwrap());
    THREAD_ID.with(|e| e.set(thread_id));

    // normally this isn't okay. but since none of the current scheme calls make use of `SchemeState`,
    // it should be fine.
    let mut scheme_state = SchemeState::new();
    let scheme = RefCell::new(scheme);

    let handle_tasks = async {
        loop {
            let request = match SCHEME_REQUEST_QUEUE.pop() {
                Ok(v) => v,
                Err(concurrent_queue::PopError::Closed) => break,
                Err(concurrent_queue::PopError::Empty) => {
                    yield_now().await;
                    continue;
                }
            };
            let response = match request.kind() {
                RequestKind::Call(call) => {
                    call.handle_async(&mut *scheme.borrow_mut(), &mut scheme_state)
                        .await
                }
                RequestKind::SendFd(send_fd_request) => {
                    let result = scheme.borrow_mut().on_sendfd(&send_fd_request);
                    Response::new(result, send_fd_request)
                }
                RequestKind::OnClose { id } => {
                    scheme.borrow_mut().on_close(id);
                    scheme_state.on_close(id);
                    yield_now().await;
                    continue;
                }
                RequestKind::OnDetach { id, pid } => {
                    let Ok(inode) =
                        <FileScheme<D> as SchemeAsync>::inode(&mut *scheme.borrow_mut(), id).await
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
            yield_now().await;
        }
    };

    let handle_shard_requests = async || {
        while IS_UMT.load(Ordering::Relaxed) == 0 {
            let mut req = PRIVATE_SHARD_REQUEST_QUEUE.with(|e| e.get().unwrap().pop());
            match &mut req {
                Ok(v) => {
                    if v.counter.load(Ordering::Relaxed) < 0 {
                        continue;
                    }

                    match &mut v.request {
                        ShardRequestKind::Read(block, buf) => {
                            match unsafe {
                                scheme
                                    .borrow_mut()
                                    .fs
                                    .disk
                                    .read_at(*block, buf.as_mut())
                                    .await
                            } {
                                Ok(num_bytes) => {
                                    if num_bytes == buf.as_ref().len() {
                                        v.counter.fetch_add(1, Ordering::Relaxed);
                                        continue;
                                    } else {
                                        v.counter.store(-EIO as isize, Ordering::Relaxed);
                                    }
                                }
                                Err(e) => v.counter.store(-e.errno as isize, Ordering::Relaxed),
                            };
                        }
                        ShardRequestKind::Write(block_addr, buf) => {
                            let result = unsafe {
                                scheme
                                    .borrow_mut()
                                    .fs
                                    .disk
                                    .write_at(*block_addr, buf.as_ref())
                                    .await
                            };
                            match result {
                                Ok(num_bytes) => {
                                    if num_bytes == buf.as_ref().len() {
                                        v.counter.fetch_add(1, Ordering::Relaxed);
                                    } else {
                                        v.counter.store(-EIO as isize, Ordering::Relaxed);
                                    }
                                }
                                Err(e) => v.counter.store(-e.errno as isize, Ordering::Relaxed),
                            }
                        }
                    };
                }
                Err(concurrent_queue::PopError::Closed) => unreachable!("Unexpected queue close"),
                Err(concurrent_queue::PopError::Empty) => yield_now().await,
            }
        }
    };

    let executor = smol::LocalExecutor::new();
    let jh = executor.spawn(handle_shard_requests());

    futures_lite::future::block_on(executor.run(handle_tasks));
    futures_lite::future::block_on(jh);
}

async fn handle<D: Disk + Send + 'static>(
    mut shutdown: impl FnMut(),
    socket: &Socket,
    scheme: &mut FileScheme<'_, D>,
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
        while IS_UMT.load(Ordering::Relaxed) == 0 {
            match socket.next_request(SignalBehavior::Restart) {
                Ok(Some(req)) => {
                    SCHEME_REQUEST_QUEUE.push(req).unwrap();
                }
                Ok(None) => unreachable!(),
                Err(e) if e.errno == EAGAIN => (),
                Err(e) => Err(e)?,
            };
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

    let mut handle_requests = async || -> Result<()> {
        loop {
            match GLOBAL_REQUEST_QUEUE.pop() {
                Ok(req) => handle_req(req, scheme.fs.get_mut()).await,
                Err(concurrent_queue::PopError::Closed) => unreachable!(),
                Err(concurrent_queue::PopError::Empty) => {
                    if ALL_THREADS_SHUTDOWN.load(Ordering::Relaxed) {
                        break;
                    } else {
                        yield_now().await;
                    }
                }
            }
            yield_now().await;
        }
        Ok(())
    };

    let executor = smol::LocalExecutor::new();

    let jh0 = executor.spawn(put_requests());
    let jh1 = executor.spawn(shutdown());
    let jh2 = executor.spawn(pull_responses());
    let jh3 = executor.spawn(handle_requests());

    let f = async || -> Result<()> {
        jh1.await?;
        jh0.await?;
        jh2.await?;
        jh3.await?;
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

    if hw_info.cpuset().entries().count() < 3 {
        log::error!("RedoxFS needs at least 3 CPUs to work");
        std::process::exit(-1);
    }
    let num_shards = hw_info.cpuset().entries().count() - 1;
    NUM_SHARDS.set(num_shards).unwrap();
    unsafe {
        filesystem.set_request_queues();
    }
    let mut runtime = Runtime::<FileScheme<D>>::new(filesystem.request_queues(), hw_info);

    let mountpoint = mountpoint.as_ref();
    let socket = Socket::nonblock()?;

    let scheme_name = format!("{}", mountpoint.display());
    let mounted_path = format!("/scheme/{}", mountpoint.display());

    let master_fs = Sharded::new(filesystem.clone());

    let mut shards = filesystem.shards(num_shards).map(|e| Sharded::new(e));

    let mut scheme = FileScheme::new(scheme_name, mounted_path.clone(), master_fs)?;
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
    futures_lite::future::block_on(handle::<D>(|| runtime.end_threads(), &socket, &mut scheme))?;

    // Cleanup on unmount
    futures_lite::future::block_on(scheme.fs.cleanup())?;

    Ok(res)
}

async fn handle_req<D: Disk>(req: MasterThreadRequest, fs: &mut FileSystem<D>) {
    match req {
        MasterThreadRequest::UpdateHeader(header, generation, status) => {
            status.finish(fs.write_header(generation, header).await);
        }
        MasterThreadRequest::AllocateBlocks { meta, status } => {
            status.finish(unsafe { fs.allocator_mut().allocate(meta).ok_or(Error::new(ENOSPC)) })
        }
        MasterThreadRequest::DeallocateBlocks(block_addr, status) => status.finish(unsafe {
            fs.allocator_mut().deallocate(block_addr);
            Ok(())
        }),
        MasterThreadRequest::SyncAlloc(force_squash, status) => {
            status.finish(fs.tx(async |tx| tx.sync(force_squash).await).await);
        }
    }
}

async fn h() {
    let f1 = async || {
        for i in 0..100 {
            yield_now().await;
            println!("f1");
        }
    };
    let f2 = async || {
        for i in 0..100 {
            yield_now().await;
            println!("f2");
        }
    };
    let f3 = async || {
        for i in 0..100 {
            yield_now().await;
            println!("f3");
        }
    };
    let ex = smol::LocalExecutor::new();
    let t0 = ex.spawn(f1());
    let t1 = ex.spawn(f3());
    let t2 = ex.spawn(f2());
    ex.run(async {
        t0.await;
        t1.await;
        t2.await;
    })
    .await;
}
