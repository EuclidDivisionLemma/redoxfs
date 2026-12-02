use alloc::sync::Arc;
use concurrent_queue::ConcurrentQueue;
use core::{cell::OnceCell, sync::atomic::AtomicBool};
use futures_lite::future::yield_now;
use redox_scheme::{
    Request, RequestKind, Response, SignalBehavior, Socket,
    scheme::{SchemeAsync, SchemeState, SchemeSync},
};
use runtime::{LocalRuntime, Runtime, Shard, ShardRequestQueue, ShardResponseQueue, Sharded};
use std::io;
use std::path::Path;
use std::sync::atomic::Ordering;
use syscall::Result;

use crate::{Disk, FileSystem, IS_UMT};

use self::scheme::FileScheme;

pub mod resource;
pub mod scheme;

pub static ALL_THREADS_SHUTDOWN: AtomicBool = AtomicBool::new(false);

thread_local! {
    pub static SHARD_RESPONSE_QUEUE: OnceCell<ShardResponseQueue> = OnceCell::new();
}

type SchemeRequestQueue = Arc<ConcurrentQueue<Request>>;
type SchemeResponseQueue = Arc<ConcurrentQueue<Response>>;

fn thread_main<D: Disk + Send + 'static>(
    mut localrt: LocalRuntime<FileScheme<D>>,
    _thread_id: usize,
) {
    SHARD_RESPONSE_QUEUE.with(|e| e.set(localrt.shard_responses.clone()).unwrap());
    let mut scheme_state = SchemeState::new();
    let requests = localrt.local_data.request_queue.clone();
    let responses = localrt.local_data.response_queue.clone();
    let scheme = &mut localrt.local_data;

    let handle_tasks = async {
        loop {
            let request = match requests.pop() {
                Ok(v) => v,
                Err(concurrent_queue::PopError::Closed) => break,
                Err(concurrent_queue::PopError::Empty) => {
                    yield_now().await;
                    continue;
                }
            };
            let response = match request.kind() {
                RequestKind::Call(call) => call.handle_async(scheme, &mut scheme_state).await,
                RequestKind::SendFd(send_fd_request) => {
                    let result = scheme.on_sendfd(&send_fd_request);
                    Response::new(result, send_fd_request)
                }
                RequestKind::OnClose { id } => {
                    scheme.on_close(id);
                    scheme_state.on_close(id);
                    yield_now().await;
                    continue;
                }
                RequestKind::OnDetach { id, pid } => {
                    let Ok(inode) = <FileScheme<D> as SchemeAsync>::inode(scheme, id).await else {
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

            match responses.push(response) {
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
    let executor = smol::LocalExecutor::new();
    futures_lite::future::block_on(executor.run(handle_tasks));
}

async fn handle<D: Disk + 'static>(
    mut shutdown: impl FnMut(),
    socket: &Socket,
    _state: &mut SchemeState,
    requests: SchemeRequestQueue,
    responses: SchemeResponseQueue,
    shard_requests: ShardRequestQueue,
    _shard_responses: Vec<ShardResponseQueue>,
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
                    requests.push(req).unwrap();
                }
            };
        }
        // wait for workers to consume pending requests
        while !requests.is_empty() {
            yield_now().await
        }
        assert!(requests.close());
        Ok(())
    };

    let get_responses = async || -> Result<()> {
        while IS_UMT.load(Ordering::Relaxed) == 0 {
            match responses.pop() {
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
            match responses.pop() {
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
        assert!(responses.close());
        Ok(())
    };

    let serve_shard_requests = async || -> Result<()> {
        while IS_UMT.load(Ordering::Relaxed) == 0 {
            match shard_requests.pop() {
                Ok(_request) => {}
                Err(concurrent_queue::PopError::Closed) => unreachable!("Unexpected queue close"),
                Err(concurrent_queue::PopError::Empty) => yield_now().await,
            }
        }

        // consume pending requests
        loop {
            match shard_requests.pop() {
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
        assert!(shard_requests.close());
        Ok(())
    };

    let executor = smol::LocalExecutor::new();

    let jh0 = executor.spawn(get_responses());
    let jh1 = executor.spawn(put_requests());
    let jh2 = executor.spawn(serve_shard_requests());
    let jh3 = executor.spawn(shutdown());

    jh0.await?;
    jh1.await?;
    jh2.await?;
    jh3.await?;

    Ok(())
}

//FIXME: mut callback is not mut
#[allow(unused_mut)]

pub fn mount<D, P, T, F>(filesystem: FileSystem<D>, mountpoint: P, mut callback: F) -> io::Result<T>
where
    D: Disk + Send + 'static,
    P: AsRef<Path>,
    F: FnOnce(&Path) -> T,
{
    let hw_info = runtime::hw::init();
    let shard_responses = Vec::from_fn(hw_info.cpuset().entries().count(), |_i| {
        Arc::new(ConcurrentQueue::unbounded())
    });
    let mut runtime = Runtime::<FileScheme<D>>::new(shard_responses.clone(), hw_info);
    let requests = Arc::new(ConcurrentQueue::unbounded());
    let responses: SchemeResponseQueue = Arc::new(ConcurrentQueue::unbounded());
    let shard_requests = Arc::new(ConcurrentQueue::unbounded());

    let mountpoint = mountpoint.as_ref();
    let socket = Socket::create()?;

    let scheme_name = format!("{}", mountpoint.display());
    let mounted_path = format!("/scheme/{}", mountpoint.display());

    let mut state = SchemeState::new();
    let mut shards = filesystem
        .shards(runtime.hw_info().cpuset().entries().count() as u64)
        .map(|e| Sharded::new(e));

    let mut scheme = FileScheme::new(
        scheme_name,
        mounted_path.clone(),
        shards.next().expect("expected atleast one shard"),
        requests.clone(),
        responses.clone(),
    )?;
    let shards = shards
        .map(|e| scheme.new_additional(e, (requests.clone(), responses.clone())))
        .collect::<Vec<_>>();
    runtime.set_shards(shards);

    redox_scheme::scheme::register_async_scheme(
        &socket,
        &format!("{}", mountpoint.display()),
        &mut scheme,
    )?;

    runtime.start_threads(thread_main);

    futures_lite::future::block_on(handle::<D>(
        || runtime.end_threads(),
        &socket,
        &mut state,
        requests,
        responses,
        shard_requests,
        shard_responses,
    ))?;

    let res = callback(Path::new(&mounted_path));

    // Cleanup on unmount
    futures_lite::future::block_on(scheme.fs.cleanup())?;

    Ok(res)
}
