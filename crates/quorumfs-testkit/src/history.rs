use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::Instant;

/// One recorded operation.
#[derive(Clone, Debug, PartialEq)]
pub struct Entry<Op, Ret> {
    /// Which client process issued it.
    pub process: u64,
    /// What was asked.
    pub op: Op,
    /// When it was invoked, since the history began.
    pub invoked: Duration,
    /// When it returned and what, or `None` if its outcome is unknown (still running, or the
    /// client gave up).
    pub completed: Option<(Duration, Ret)>,
}

/// A log of client operations, with invocation and completion times, for checking
/// invariants (lease token order, linearizability) after a simulation run.
///
/// Times are tokio time, so they are simulated time under a paused runtime. Cheap to clone;
/// clones share the log.
pub struct History<Op, Ret> {
    start: Instant,
    entries: Arc<Mutex<Vec<Entry<Op, Ret>>>>,
}

impl<Op, Ret> Clone for History<Op, Ret> {
    fn clone(&self) -> Self {
        Self {
            start: self.start,
            entries: self.entries.clone(),
        }
    }
}

impl<Op, Ret> Default for History<Op, Ret> {
    fn default() -> Self {
        Self::new()
    }
}

/// An operation that has been invoked and not yet completed.
#[must_use = "complete the call, or drop it to leave its outcome unknown"]
pub struct Call<Op, Ret> {
    history: History<Op, Ret>,
    index: usize,
}

impl<Op, Ret> Call<Op, Ret> {
    /// Record the result.
    pub fn complete(self, ret: Ret) {
        let at = self.history.start.elapsed();
        self.history.entries.lock().expect("history lock")[self.index].completed = Some((at, ret));
    }
}

impl<Op, Ret> History<Op, Ret> {
    /// An empty history, starting now.
    pub fn new() -> Self {
        Self {
            start: Instant::now(),
            entries: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Record that `process` invoked `op`.
    pub fn invoke(&self, process: u64, op: Op) -> Call<Op, Ret> {
        let mut entries = self.entries.lock().expect("history lock");
        entries.push(Entry {
            process,
            op,
            invoked: self.start.elapsed(),
            completed: None,
        });
        Call {
            history: self.clone(),
            index: entries.len() - 1,
        }
    }

    /// Record something that happened at one instant, such as an observed event.
    pub fn record(&self, process: u64, op: Op, ret: Ret) {
        let now = self.start.elapsed();
        self.entries.lock().expect("history lock").push(Entry {
            process,
            op,
            invoked: now,
            completed: Some((now, ret)),
        });
    }

    /// Every entry so far, in invocation order.
    pub fn entries(&self) -> Vec<Entry<Op, Ret>>
    where
        Op: Clone,
        Ret: Clone,
    {
        self.entries.lock().expect("history lock").clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn records_invocations_and_completions() {
        let history: History<&str, u32> = History::new();
        let call = history.invoke(1, "put");
        tokio::time::sleep(Duration::from_millis(30)).await;
        let lost = history.invoke(2, "get");
        call.complete(7);
        drop(lost);
        history.record(3, "event", 9);

        let entries = history.entries();
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0].invoked, Duration::ZERO);
        assert_eq!(entries[0].completed, Some((Duration::from_millis(30), 7)));
        assert_eq!(entries[1].completed, None);
        assert_eq!(entries[2].process, 3);
    }
}
