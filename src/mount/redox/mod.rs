use alloc::sync::Arc;
use concurrent_queue::ConcurrentQueue;
use core::{cell::RefCell, ops::Add, sync::atomic::AtomicBool};
use futures_lite::future::yield_now;
use redox_scheme::{
    Request, RequestKind, Response, SignalBehavior, Socket,
    scheme::{SchemeAsync, SchemeState, SchemeSync},
};
use runtime::{
    GLOBAL_SHARD_REQUEST_QUEUE, GLOBAL_SHARD_RESPONSE_QUEUE, PRIVATE_SHARD_REQUEST_QUEUE,
    PRIVATE_SHARD_RESPONSE_QUEUE, Runtime, Shard, ShardRequest, ShardRequestKind,
    ShardRequestQueue, ShardResponse, ShardResponseKind, ShardResponseQueue, Sharded, THREAD_ID,
    THREADS_READY,
};
use std::io;
use std::path::Path;
use std::sync::atomic::Ordering;
use syscall::{EIO, Error, Result};

use crate::{BLOCK_SIZE, Disk, FileSystem, IS_UMT, filesystem::target_thread_id};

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
    shard_responses: ShardResponseQueue,
) {
    PRIVATE_SHARD_RESPONSE_QUEUE.with(|e| e.set(shard_responses).unwrap());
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
        }
    };

    let handle_shard_requests = async || {
        while IS_UMT.load(Ordering::Relaxed) == 0 {
            let req = PRIVATE_SHARD_REQUEST_QUEUE.with(|e| e.get().unwrap().pop());
            match &req {
                Ok(v) => match &v.request {
                    ShardRequestKind::Read(block, num_bytes) => {
                        let mut buf = Vec::with_capacity(*num_bytes as usize);
                        let result = match unsafe {
                            scheme
                                .borrow_mut()
                                .fs
                                .disk
                                .read_at(*block, buf.as_mut_slice())
                                .await
                        } {
                            Ok(v) => {
                                if v == *num_bytes {
                                    Ok(buf)
                                } else {
                                    Err(Error::new(EIO))
                                }
                            }
                            Err(e) => Err(e),
                        };
                        let response = ShardResponse {
                            recipient: v.thread_id(),
                            id: v.id(),
                            response: ShardResponseKind::Read(result),
                        };
                        GLOBAL_SHARD_RESPONSE_QUEUE
                            .push(response)
                            .map_err(|_| ())
                            .unwrap();
                    }
                    ShardRequestKind::Write(block_addr, buf) => {
                        let result = unsafe {
                            scheme
                                .borrow_mut()
                                .fs
                                .disk
                                .write_at(*block_addr, buf.as_slice())
                                .await
                        };
                        let response = ShardResponse {
                            recipient: v.thread_id(),
                            id: v.id(),
                            response: ShardResponseKind::Write(result),
                        };
                        GLOBAL_SHARD_RESPONSE_QUEUE
                            .push(response)
                            .map_err(|_| ())
                            .unwrap();
                    }
                },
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

async fn handle<D: Disk + 'static>(
    mut shutdown: impl FnMut(),
    socket: &Socket,
    _state: &mut SchemeState,
    shard_requests: Vec<ShardRequestQueue>,
    shard_responses: Vec<ShardResponseQueue>,
) -> Result<()> {
    let mut shutdown = async || -> Result<()> {
        while IS_UMT.load(Ordering::Relaxed) != 0 {
            yield_now().await;
        }
        shutdown();
        ALL_THREADS_SHUTDOWN.store(true, Ordering::Relaxed);
        Ok(())
    };

    let put_requests = async || -> Result<()> {
        while IS_UMT.load(Ordering::Relaxed) == 0 {
            match socket.next_request(SignalBehavior::Restart)? {
                None => break,
                Some(req) => {
                    SCHEME_REQUEST_QUEUE.push(req).unwrap();
                }
            };
        }
        // wait for workers to consume pending requests
        while !SCHEME_REQUEST_QUEUE.is_empty() {
            yield_now().await
        }
        assert!(SCHEME_REQUEST_QUEUE.close());
        Ok(())
    };

    let get_responses = async || -> Result<()> {
        while IS_UMT.load(Ordering::Relaxed) == 0 {
            match SCHEME_RESPONSE_QUEUE.pop() {
                Ok(response) => {
                    if !socket.write_response(response, SignalBehavior::Restart)? {
                        break;
                    }
                }
                Err(concurrent_queue::PopError::Empty) => yield_now().await,
                Err(concurrent_queue::PopError::Closed) => {
                    unreachable!("Did not expect queue to close")
                }
            }
        }

        // consume remaining respones
        loop {
            match SCHEME_RESPONSE_QUEUE.pop() {
                Ok(response) => {
                    assert!(
                        socket.write_response(response, SignalBehavior::Restart)?,
                        "Failed to write response"
                    );
                }
                Err(concurrent_queue::PopError::Empty) => {
                    if ALL_THREADS_SHUTDOWN.load(Ordering::Relaxed) {
                        break;
                    } else {
                        yield_now().await
                    }
                }
                Err(concurrent_queue::PopError::Closed) => {
                    unreachable!("Did not expect queue to close")
                }
            }
        }
        // close the queue only after all threads have ended by checking `ALL_THREADS_SHUTDOWN`
        assert!(SCHEME_RESPONSE_QUEUE.close());
        Ok(())
    };

    let serve_shard_requests = async || -> Result<()> {
        while IS_UMT.load(Ordering::Relaxed) == 0 {
            match GLOBAL_SHARD_REQUEST_QUEUE.pop() {
                Ok(req) => serve_shard_request(req, &shard_requests).await,
                Err(concurrent_queue::PopError::Closed) => unreachable!("Unexpected queue close"),
                Err(concurrent_queue::PopError::Empty) => yield_now().await,
            }
        }

        // consume pending requests
        loop {
            match GLOBAL_SHARD_REQUEST_QUEUE.pop() {
                Ok(_request) => {}
                Err(concurrent_queue::PopError::Closed) => unreachable!("Unexpected queue close"),
                Err(concurrent_queue::PopError::Empty) => {
                    if ALL_THREADS_SHUTDOWN.load(Ordering::Relaxed) {
                        break;
                    } else {
                        yield_now().await
                    }
                }
            }
        }
        assert!(GLOBAL_SHARD_REQUEST_QUEUE.close());
        Ok(())
    };

    let serve_shard_responses = async || -> Result<()> {
        while IS_UMT.load(Ordering::Acquire) == 0 {
            match GLOBAL_SHARD_RESPONSE_QUEUE.pop() {
                Ok(resp) => serve_shard_response(resp, &shard_responses),
                Err(concurrent_queue::PopError::Closed) => unreachable!("unexpected queue close"),
                Err(concurrent_queue::PopError::Empty) => yield_now().await,
            }
        }

        loop {
            match GLOBAL_SHARD_RESPONSE_QUEUE.pop() {
                Ok(resp) => serve_shard_response(resp, &shard_responses),
                Err(concurrent_queue::PopError::Closed) => unreachable!("unexpected queue close"),
                Err(concurrent_queue::PopError::Empty) => {
                    if ALL_THREADS_SHUTDOWN.load(Ordering::Acquire) {
                        break;
                    } else {
                        yield_now().await
                    }
                }
            }
        }
        assert!(GLOBAL_SHARD_RESPONSE_QUEUE.close());
        Ok(())
    };

    let executor = smol::LocalExecutor::new();

    let jh0 = executor.spawn(get_responses());
    let jh1 = executor.spawn(put_requests());
    let jh2 = executor.spawn(serve_shard_requests());
    let jh3 = executor.spawn(shutdown());
    let jh4 = executor.spawn(serve_shard_responses());

    jh0.await?;
    jh1.await?;
    jh2.await?;
    jh3.await?;
    jh4.await?;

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
    let hw_info = runtime::hw::init();

    if hw_info.cpuset().entries().count() < 3 {
        log::error!("RedoxFS needs at least 3 CPUs to work");
        std::process::exit(-1);
    }

    let shard_responses = Vec::from_fn(hw_info.cpuset().entries().count(), |_i| {
        Arc::new(ConcurrentQueue::unbounded())
    });
    let shard_requests = Vec::from_fn(hw_info.cpuset().entries().count(), |_i| {
        Arc::new(ConcurrentQueue::unbounded())
    });

    let mut runtime =
        Runtime::<FileScheme<D>>::new(shard_requests.clone(), shard_responses.clone(), hw_info);

    let mountpoint = mountpoint.as_ref();
    let socket = Socket::create()?;

    let scheme_name = format!("{}", mountpoint.display());
    let mounted_path = format!("/scheme/{}", mountpoint.display());

    let mut state = SchemeState::new();

    let master_fs = Sharded::new(filesystem.clone());

    let mut shards = filesystem
        .shards(runtime.hw_info().cpuset().entries().count() - 1)
        .map(|e| Sharded::new(e));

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

    futures_lite::future::block_on(handle::<D>(
        || runtime.end_threads(),
        &socket,
        &mut state,
        shard_requests,
        shard_responses,
    ))?;

    // Cleanup on unmount
    futures_lite::future::block_on(scheme.fs.cleanup())?;

    Ok(res)
}

async fn serve_shard_request(req: ShardRequest, queue: &Vec<ShardRequestQueue>) {
    let num_shards = queue.len();
    match &req.request {
        ShardRequestKind::Read(block_addr, num_bytes) => {
            let num_bytes = *num_bytes as u64;
            let boundary = block_addr.next_multiple_of(4);
            if *block_addr + num_bytes.div_ceil(BLOCK_SIZE) <= boundary {
                let target_thread_id = target_thread_id(*block_addr, num_shards);
                queue[target_thread_id].push(req).map_err(|_| ()).unwrap();
                return;
            }
            let start_block = block_addr;
            let end_block = block_addr.add(num_bytes.div_ceil(BLOCK_SIZE));
            let mut curr = *start_block;

            while curr < end_block {
                let num_bytes = core::cmp::min(
                    (curr.next_multiple_of(4) - curr) * BLOCK_SIZE,
                    start_block.add(num_bytes) - (curr * BLOCK_SIZE),
                );
                let target_thread_id = target_thread_id(curr, num_shards);
                queue[target_thread_id]
                    .push(ShardRequest::prepare(
                        req.thread_id(),
                        ShardRequestKind::Read(curr, num_bytes as usize),
                    ))
                    .map_err(|_| ())
                    .unwrap();
                curr += num_bytes.div_ceil(BLOCK_SIZE);
                yield_now().await;
            }
        }
        ShardRequestKind::Write(block_addr, buf) => {
            let num_bytes = buf.len() as u64;
            let boundary = block_addr.next_multiple_of(4);
            if *block_addr + num_bytes.div_ceil(BLOCK_SIZE) <= boundary {
                let target_thread_id = target_thread_id(*block_addr, num_shards);
                queue[target_thread_id].push(req).map_err(|_| ()).unwrap();
                return;
            }
            let start_block = block_addr;
            let end_block = block_addr.add(num_bytes.div_ceil(BLOCK_SIZE));
            let mut curr = *start_block;
            let mut curr_offset = 0;

            while curr < end_block {
                let num_bytes = core::cmp::min(
                    (curr.next_multiple_of(4) - curr) * BLOCK_SIZE,
                    start_block.add(num_bytes) - (curr * BLOCK_SIZE),
                );
                let target_thread_id = target_thread_id(curr, num_shards);
                queue[target_thread_id]
                    .push(ShardRequest::prepare(
                        req.thread_id(),
                        ShardRequestKind::Write(
                            curr,
                            buf[curr_offset as usize..(curr_offset + num_bytes) as usize].to_vec(),
                        ),
                    ))
                    .map_err(|_| ())
                    .unwrap();
                curr += num_bytes.div_ceil(BLOCK_SIZE);
                curr_offset += num_bytes;
                yield_now().await;
            }
        }
    }
}

fn serve_shard_response(resp: ShardResponse, queue: &Vec<ShardResponseQueue>) {}
