//! Deterministic monotonic virtual clock.

use core::fmt;
use core::time::Duration;

/// Monotonic logical timestamp used inside deterministic simulations.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct Instant {
  elapsed: Duration,
}

impl Instant {
  /// Epoch timestamp at the start of a simulation.
  pub const ZERO: Self = Self {
    elapsed: Duration::ZERO,
  };

  /// Creates an [`Instant`] from a [`Duration`] since [`Instant::ZERO`].
  pub const fn from_duration(elapsed: Duration) -> Self {
    Self { elapsed }
  }

  /// Creates an [`Instant`] from nanoseconds since [`Instant::ZERO`].
  pub const fn from_nanos(nanos: u64) -> Self {
    Self {
      elapsed: Duration::from_nanos(nanos),
    }
  }

  /// Creates an [`Instant`] from microseconds since [`Instant::ZERO`].
  pub const fn from_micros(micros: u64) -> Self {
    Self {
      elapsed: Duration::from_micros(micros),
    }
  }

  /// Creates an [`Instant`] from milliseconds since [`Instant::ZERO`].
  pub const fn from_millis(millis: u64) -> Self {
    Self {
      elapsed: Duration::from_millis(millis),
    }
  }

  /// Creates an [`Instant`] from seconds since [`Instant::ZERO`].
  pub const fn from_secs(secs: u64) -> Self {
    Self {
      elapsed: Duration::from_secs(secs),
    }
  }

  /// Returns the elapsed [`Duration`] since [`Instant::ZERO`].
  pub const fn as_duration(self) -> Duration {
    self.elapsed
  }

  /// Adds `delta` to this timestamp, returning `None` on overflow.
  pub fn checked_add(self, delta: Duration) -> Option<Self> {
    self
      .elapsed
      .checked_add(delta)
      .map(|elapsed| Self { elapsed })
  }

  /// Adds `delta` to this timestamp, saturating at [`Duration::MAX`].
  pub fn saturating_add(self, delta: Duration) -> Self {
    Self {
      elapsed: self.elapsed.saturating_add(delta),
    }
  }

  /// Returns the duration elapsed from `earlier` to `self`, or `None` if `earlier > self`.
  pub fn checked_duration_since(self, earlier: Self) -> Option<Duration> {
    self.elapsed.checked_sub(earlier.elapsed)
  }

  /// Returns the duration elapsed from `earlier` to `self`, saturating at [`Duration::ZERO`].
  pub fn saturating_duration_since(self, earlier: Self) -> Duration {
    self.elapsed.saturating_sub(earlier.elapsed)
  }
}

impl From<Duration> for Instant {
  fn from(elapsed: Duration) -> Self {
    Self::from_duration(elapsed)
  }
}

impl From<Instant> for Duration {
  fn from(instant: Instant) -> Self {
    instant.as_duration()
  }
}

impl fmt::Display for Instant {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "{}us", self.elapsed.as_micros())
  }
}
