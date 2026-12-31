//! Time as the machine has it: told by the carrier in every call, and only ever compared.

#![deny(
  clippy::arithmetic_side_effects,
  clippy::expect_used,
  clippy::indexing_slicing,
  clippy::panic,
  clippy::todo,
  clippy::unreachable,
  clippy::unwrap_used
)]

use core::time::Duration;

/// A moment on a clock that never goes back.
///
/// The machine has no clock of its own. Whoever carries a connection says in every call what time
/// it is, by any clock that has these two operations. [`Duration`] is one: the time since a moment
/// that the program has chosen, which is the same type with the standard library and without it.
/// With the feature `std`, `std::time::Instant` is another.
pub trait Instant: Copy + Ord {
  /// The moment `dur` later, or `None` when the clock cannot say it.
  ///
  /// The machine takes `None` for *never*.
  fn checked_add_duration(self, dur: Duration) -> Option<Self>;

  /// How long `earlier` lies back, or `None` when it does not lie back.
  fn checked_duration_since(self, earlier: Self) -> Option<Duration>;
}

impl Instant for Duration {
  #[inline]
  fn checked_add_duration(self, dur: Duration) -> Option<Self> {
    self.checked_add(dur)
  }

  #[inline]
  fn checked_duration_since(self, earlier: Self) -> Option<Duration> {
    self.checked_sub(earlier)
  }
}

#[cfg(feature = "std")]
#[cfg_attr(docsrs, doc(cfg(feature = "std")))]
impl Instant for std::time::Instant {
  #[inline]
  fn checked_add_duration(self, dur: Duration) -> Option<Self> {
    self.checked_add(dur)
  }

  #[inline]
  fn checked_duration_since(self, earlier: Self) -> Option<Duration> {
    std::time::Instant::checked_duration_since(&self, earlier)
  }
}
