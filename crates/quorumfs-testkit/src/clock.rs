use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;
use std::time::Duration;

use quorumfs_transport::Clock;
use tokio::sync::watch;
use tokio::time::Instant;

/// Wall-clock time at which every simulated clock starts: 2027-01-15T08:00:00Z.
pub const SIM_EPOCH_MS: u64 = 1_800_000_000_000;

struct Rate {
    /// Runtime instant and local reading when the rate last changed.
    anchor: Instant,
    local_at_anchor: Duration,
    /// Local seconds per runtime second.
    rate: f64,
    /// Added to the wall clock, in ms. Steps change it.
    wall_offset_ms: i64,
}

/// A controllable clock for one simulated host, driven by tokio's (paused) time.
///
/// - Drift: the clock runs at `1 + drift` times real speed, so its timers fire early or late.
/// - Steps: the wall clock can jump, backwards too, as NTP corrections do.
/// - Pauses: while paused, tasks waiting in [`Clock::until_running`] stop, as a stopped
///   process (`SIGSTOP`, a VM stall) would.
pub struct SimClock {
    state: Mutex<Rate>,
    running: watch::Sender<bool>,
}

impl SimClock {
    /// A running clock with no drift, reading [`SIM_EPOCH_MS`] now.
    pub fn new() -> Self {
        Self {
            state: Mutex::new(Rate {
                anchor: Instant::now(),
                local_at_anchor: Duration::ZERO,
                rate: 1.0,
                wall_offset_ms: 0,
            }),
            running: watch::Sender::new(true),
        }
    }

    /// Run at `1 + drift` times real speed from now on; `drift` is a fraction, such as
    /// `0.01` for 1% fast.
    pub fn set_drift(&self, drift: f64) {
        assert!(drift > -1.0, "a clock can't run backwards");
        let mut s = self.state.lock().expect("clock lock");
        let now = Instant::now();
        let elapsed = now.duration_since(s.anchor).mul_f64(s.rate);
        s.local_at_anchor += elapsed;
        s.anchor = now;
        s.rate = 1.0 + drift;
    }

    /// Step the wall clock by `delta_ms`; negative steps go backwards. Monotonic time is
    /// unaffected.
    pub fn step_wall(&self, delta_ms: i64) {
        self.state.lock().expect("clock lock").wall_offset_ms += delta_ms;
    }

    /// Stop the process: tasks waiting in [`Clock::until_running`] wait until
    /// [`SimClock::resume`]. Time keeps passing.
    pub fn pause(&self) {
        self.running.send_replace(false);
    }

    /// Let a paused process run again.
    pub fn resume(&self) {
        self.running.send_replace(true);
    }

    /// Whether the process is paused.
    pub fn is_paused(&self) -> bool {
        !*self.running.borrow()
    }
}

impl Default for SimClock {
    fn default() -> Self {
        Self::new()
    }
}

impl Clock for SimClock {
    fn wall_ms(&self) -> u64 {
        let offset = self.state.lock().expect("clock lock").wall_offset_ms;
        let ms = SIM_EPOCH_MS as i64 + self.now().as_millis() as i64 + offset;
        ms.max(0) as u64
    }

    fn now(&self) -> Duration {
        let s = self.state.lock().expect("clock lock");
        s.local_at_anchor + Instant::now().duration_since(s.anchor).mul_f64(s.rate)
    }

    fn to_runtime(&self, local: Duration) -> Duration {
        local.div_f64(self.state.lock().expect("clock lock").rate)
    }

    fn until_running(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            let mut running = self.running.subscribe();
            let _ = running.wait_for(|r| *r).await;
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn drift_steps_and_pauses() {
        let clock = SimClock::new();
        assert_eq!(clock.wall_ms(), SIM_EPOCH_MS);
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(clock.now(), Duration::from_secs(10));

        clock.set_drift(0.5);
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(clock.now(), Duration::from_secs(25));
        assert_eq!(
            clock.to_runtime(Duration::from_secs(3)),
            Duration::from_secs(2)
        );

        clock.step_wall(-60_000);
        assert_eq!(clock.wall_ms(), SIM_EPOCH_MS + 25_000 - 60_000);
        assert_eq!(
            clock.now(),
            Duration::from_secs(25),
            "steps leave monotonic time alone"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn resume_releases_waiters() {
        let clock = std::sync::Arc::new(SimClock::new());
        clock.pause();
        let c = clock.clone();
        let waiting = tokio::spawn(async move { c.until_running().await });
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!waiting.is_finished());
        clock.resume();
        waiting.await.unwrap();
    }
}
