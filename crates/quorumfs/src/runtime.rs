use std::sync::Mutex;

use tokio::runtime::Handle;

use crate::Error;

/// Where quorumfs runs its tasks: Foca, Raft, cache replication and the transport.
///
/// An app's own load can stall a shared executor, and a missed heartbeat becomes an election.
/// So by default quorumfs starts its own multi-thread runtime on dedicated threads. The
/// public API hands work to it over channels, so it can be called from any runtime.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Runtime {
    /// A runtime of quorumfs's own, with this many worker threads.
    Dedicated {
        /// Worker threads; at least 1.
        threads: usize,
    },
    /// The app's runtime. Only for apps that can guarantee it is never blocked.
    Shared(Handle),
}

impl Default for Runtime {
    fn default() -> Self {
        Runtime::Dedicated { threads: 2 }
    }
}

/// The runtime a cluster's tasks run on; owns it if dedicated.
#[derive(Debug)]
pub(crate) struct RuntimeHost {
    pub(crate) handle: Handle,
    owned: Mutex<Option<tokio::runtime::Runtime>>,
}

impl RuntimeHost {
    pub(crate) fn new(runtime: &Runtime) -> Result<Self, Error> {
        match runtime {
            Runtime::Dedicated { threads } => {
                if *threads == 0 {
                    return Err(Error::Config(
                        "a dedicated runtime needs at least 1 thread".into(),
                    ));
                }
                let rt = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(*threads)
                    .thread_name("quorumfs")
                    .enable_all()
                    .build()?;
                Ok(Self {
                    handle: rt.handle().clone(),
                    owned: Mutex::new(Some(rt)),
                })
            }
            Runtime::Shared(handle) => Ok(Self {
                handle: handle.clone(),
                owned: Mutex::new(None),
            }),
        }
    }
}

impl Drop for RuntimeHost {
    fn drop(&mut self) {
        // Dropping a runtime blocks, which panics inside async code; this doesn't.
        if let Some(rt) = self.owned.get_mut().ok().and_then(Option::take) {
            rt.shutdown_background();
        }
    }
}
