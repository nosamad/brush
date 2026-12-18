//! Tasks on wasm.
//!
//! Tasks run on tokio's single-threaded runtime. With the `wasm-coop-threads`
//! feature, work that may block runs on a cooperative thread of its own, the
//! way native blocking tasks run on a thread from tokio's blocking pool. That
//! needs a cooperative-threading libc, such as wasi-sdk's
//! `experimental-coop-threads` sysroot, and a runtime that enables component
//! model threading. The default wasip1 sysroot has no thread support, so there
//! the feature is ignored and the sequential behavior remains.

use futures::FutureExt as _;

use crate::{error, tasks::TaskHandle};

/// Starts running a future concurrently with the caller.
///
/// # Arguments
///
/// * `future` - The future to run.
pub(crate) fn spawn<F>(future: F) -> TaskHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    TaskHandle::from_future(
        tokio::spawn(future)
            .map(|r| r.map_err(|err| error::ErrorKind::TaskError(Box::new(err)).into())),
    )
}

/// Starts running a future that may block the thread it runs on (e.g., with
/// synchronous I/O). With no other threads to run it on, it would hold up
/// whatever the caller does next, so the returned future yields the task's
/// handle only once the task has finished. This is also the behavior on wasip1
/// with the `wasm-coop-threads` feature enabled, because its sysroot cannot
/// spawn threads.
///
/// # Arguments
///
/// * `future` - The future to run.
#[cfg(any(not(feature = "wasm-coop-threads"), target_env = "p1"))]
pub(crate) fn spawn_blocking<F>(future: F) -> impl Future<Output = TaskHandle<F::Output>>
where
    F: Future + Send + 'static,
    F::Output: Send + Sync + 'static,
{
    spawn(future).map(|result| TaskHandle::from_future(std::future::ready(result)))
}

/// Starts running a future that may block the thread it runs on on a
/// cooperative thread, so it doesn't hold up the caller. The returned future
/// yields the task's handle right away, like the native implementation.
///
/// # Arguments
///
/// * `future` - The future to run.
#[cfg(all(feature = "wasm-coop-threads", not(target_env = "p1")))]
pub(crate) fn spawn_blocking<F>(future: F) -> impl Future<Output = TaskHandle<F::Output>>
where
    F: Future + Send + 'static,
    F::Output: Send + Sync + 'static,
{
    let (sender, receiver) = futures::channel::oneshot::channel();
    let started = std::thread::Builder::new().spawn(move || {
        let result = match tokio::runtime::Builder::new_current_thread().build() {
            Ok(runtime) => runtime.block_on(future),
            Err(err) => {
                let _ = sender.send(Err(err.into()));
                return;
            }
        };
        let _ = sender.send(Ok(result));
    });
    let handle = match started {
        Ok(_thread) => TaskHandle::from_future(async move {
            match receiver.await {
                Ok(result) => result,
                Err(err) => Err(error::ErrorKind::TaskError(Box::new(err)).into()),
            }
        }),
        Err(err) => TaskHandle::from_future(std::future::ready(Err(err.into()))),
    };
    std::future::ready(handle)
}

#[cfg(all(test, feature = "wasm-coop-threads", not(target_env = "p1")))]
mod tests {
    use std::time::Duration;

    use super::*;

    /// How long a test task waits for the test to signal it.
    const TIMEOUT: Duration = Duration::from_secs(10);

    /// Runs `future` on a single-threaded runtime.
    fn run<F: Future>(future: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a runtime")
            .block_on(future)
    }

    #[test]
    fn spawn_blocking_yields_the_tasks_output() {
        let result = run(async { spawn_blocking(async { 42 }).await.await });
        assert_eq!(result.expect("task output"), 42);
    }

    /// A task that blocks its thread mustn't keep the caller from going on: the
    /// task here blocks until the caller signals it.
    #[test]
    fn spawn_blocking_does_not_hold_up_the_caller() {
        run(async {
            let (sender, receiver) = std::sync::mpsc::channel();
            let task = spawn_blocking(async move { receiver.recv_timeout(TIMEOUT).is_ok() }).await;

            // If the task held up the caller, it has given up by now and dropped
            // the receiver, so the signal fails and so does the assertion below.
            let _ = sender.send(());
            assert!(task.await.expect("task output"));
        });
    }
}
