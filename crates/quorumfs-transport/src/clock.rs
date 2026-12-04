use std::future::Future;
use std::pin::Pin;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// A node's view of time.
///
/// Everything in quorumfs that reads the time or sets a timer goes through a `Clock`, so the
/// testkit can give each simulated node its own drift, wall-clock steps and pauses.
pub trait Clock: Send + Sync + 'static {
    /// Wall-clock time, in milliseconds since the Unix epoch. May step backwards.
    fn wall_ms(&self) -> u64;

    /// Monotonic time since the clock was created, at this node's clock rate.
    fn now(&self) -> Duration;

    /// Convert a duration measured on this node's clock into the runtime's timer duration.
    /// A clock that runs fast fires its timers early.
    fn to_runtime(&self, local: Duration) -> Duration {
        local
    }

    /// Completes when the process is running. Only simulated clocks pause; for them, a
    /// paused node's tasks wait here.
    fn until_running(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(std::future::ready(()))
    }
}

/// The operating system's clocks.
#[derive(Debug)]
pub struct SystemClock {
    start: Instant,
}

impl SystemClock {
    /// A clock whose monotonic time starts now.
    pub fn new() -> Self {
        Self {
            start: Instant::now(),
        }
    }
}

impl Default for SystemClock {
    fn default() -> Self {
        Self::new()
    }
}

impl Clock for SystemClock {
    fn wall_ms(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0)
    }

    fn now(&self) -> Duration {
        self.start.elapsed()
    }
}
