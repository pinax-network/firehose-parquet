//! Time for a job: monotonic seconds for its time budget and durations, the
//! UTC wall clock for what it records, and sleeping.
//!
//! A job reads time only through [`Clock`], so that a test decides when a
//! budget is exhausted instead of waiting for it (`FakeClock`, built for
//! this crate's tests and, with the `test-support` feature, for the job
//! crates'). Delta's own clocks (tombstones, VACUUM retention) stay real time.

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures::future::{self, BoxFuture};
use futures::FutureExt as _;

pub trait Clock: Send + Sync {
    /// Seconds since an arbitrary origin, never going back.
    fn monotonic(&self) -> f64;
    /// The UTC wall clock in microseconds since the epoch, truncated.
    fn now_micros(&self) -> i64;
    /// Waits `seconds` (none for a negative or non-finite value).
    fn sleep(&self, seconds: f64) -> BoxFuture<'static, ()>;
}

/// The process's clocks: `Instant`, `SystemTime` and tokio's sleep.
#[derive(Debug)]
pub struct SystemClock {
    origin: Instant,
}

impl SystemClock {
    pub fn new() -> Self {
        Self {
            origin: Instant::now(),
        }
    }
}

impl Default for SystemClock {
    fn default() -> Self {
        Self::new()
    }
}

impl Clock for SystemClock {
    fn monotonic(&self) -> f64 {
        self.origin.elapsed().as_secs_f64()
    }

    fn now_micros(&self) -> i64 {
        match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(since) => i64::try_from(since.as_micros()).unwrap_or(i64::MAX),
            Err(before) => -i64::try_from(before.duration().as_micros()).unwrap_or(i64::MAX),
        }
    }

    fn sleep(&self, seconds: f64) -> BoxFuture<'static, ()> {
        match Duration::try_from_secs_f64(seconds) {
            Ok(duration) if !duration.is_zero() => tokio::time::sleep(duration).boxed(),
            _ => future::ready(()).boxed(),
        }
    }
}

/// 2026-10-08T12:00:00Z, where a [`FakeClock`]'s wall clock starts.
#[cfg(any(test, feature = "test-support"))]
pub const FAKE_START: i64 = 1_791_460_800_000_000;

/// Monotonic seconds and a UTC wall clock that move together, and only when
/// told to. Sleeping records the delay and advances both at once; every wall
/// clock reading first advances one microsecond, so no two observed times are
/// equal.
#[cfg(any(test, feature = "test-support"))]
pub struct FakeClock {
    state: std::sync::Mutex<FakeState>,
}

#[cfg(any(test, feature = "test-support"))]
struct FakeState {
    /// The wall clock at monotonic 0, in microseconds.
    start: i64,
    seconds: f64,
    sleeps: Vec<f64>,
}

#[cfg(any(test, feature = "test-support"))]
impl FakeClock {
    pub fn new() -> Self {
        Self {
            state: std::sync::Mutex::new(FakeState {
                start: FAKE_START,
                seconds: 0.0,
                sleeps: Vec::new(),
            }),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, FakeState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Moves both clocks forward.
    pub fn advance(&self, seconds: f64) {
        self.state().seconds += seconds;
    }

    /// Places the wall clock: it reads `start` plus the monotonic seconds.
    pub fn set_wall(&self, start: i64) {
        self.state().start = start;
    }

    /// Every sleep, in order.
    pub fn sleeps(&self) -> Vec<f64> {
        self.state().sleeps.clone()
    }
}

#[cfg(any(test, feature = "test-support"))]
impl Default for FakeClock {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(any(test, feature = "test-support"))]
impl Clock for FakeClock {
    fn monotonic(&self) -> f64 {
        self.state().seconds
    }

    fn now_micros(&self) -> i64 {
        let mut state = self.state();
        state.seconds += 0.000_001;
        state.start + (state.seconds * 1_000_000.0).round() as i64
    }

    fn sleep(&self, seconds: f64) -> BoxFuture<'static, ()> {
        let mut state = self.state();
        state.sleeps.push(seconds);
        state.seconds += seconds;
        future::ready(()).boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_system_clock_moves_forward() {
        let clock = SystemClock::new();
        let (start, wall) = (clock.monotonic(), clock.now_micros());
        clock.sleep(0.01).await;
        clock.sleep(-1.0).await;
        clock.sleep(f64::NAN).await;
        assert!(clock.monotonic() >= start + 0.01);
        assert!(clock.now_micros() > wall);
        // After 2026-01-01: microseconds, not seconds or nanoseconds.
        assert!((1_767_225_600_000_000..4_102_444_800_000_000).contains(&wall));
    }

    #[test]
    fn the_fake_clock_moves_only_when_told() {
        let clock = FakeClock::new();
        assert_eq!(clock.monotonic(), 0.0);
        assert_eq!(clock.now_micros(), FAKE_START + 1);
        assert_eq!(clock.now_micros(), FAKE_START + 2);
        assert_eq!(clock.sleep(2.0).now_or_never(), Some(()));
        clock.advance(1.0);
        assert_eq!(clock.sleeps(), [2.0]);
        assert_eq!(clock.now_micros(), FAKE_START + 3_000_003);
        clock.set_wall(0);
        assert_eq!(clock.now_micros(), 3_000_004);
    }

    /// A job holds its clock as `Arc<dyn Clock>` and may read it from several
    /// tasks.
    #[test]
    fn clocks_are_shared_between_threads() {
        fn shared<T: Send + Sync + 'static>(_: &T) {}
        shared(&SystemClock::new());
        shared(&FakeClock::new());
        let clock: std::sync::Arc<dyn Clock> = std::sync::Arc::new(FakeClock::new());
        assert_eq!(clock.monotonic(), 0.0);
    }
}
