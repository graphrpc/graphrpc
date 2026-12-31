//! Deterministic memory-refusal handle for testing allocation failure at the *k*-th request.

use core::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Error returned by [`MemoryGate::ask`] when a simulated allocation request is refused.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct MemoryRefused;

impl fmt::Display for MemoryRefused {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("simulated memory request refused")
  }
}

impl core::error::Error for MemoryRefused {}

/// Refusal rule configured on a [`MemoryGate`].
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum MemoryRule {
  /// Never refuse any memory request (still counts every request).
  Unlimited,
  /// Refuse only the 0-indexed `k`-th memory request and allow all others.
  RefuseOnly(usize),
  /// Refuse the 0-indexed `k`-th memory request and every request after it.
  RefuseFrom(usize),
}

#[derive(Debug)]
struct MemoryGateInner {
  rule: MemoryRule,
  asks: AtomicUsize,
  refusals: AtomicUsize,
}

/// Shared handle handed to machine constructors so tests can refuse the *k*-th asking for memory.
///
/// Cloning a [`MemoryGate`] shares the same underlying request counter and refusal rule across
/// the harness and every machine built with it.
#[derive(Clone, Debug)]
pub struct MemoryGate {
  inner: Arc<MemoryGateInner>,
}

impl MemoryGate {
  /// Creates a gate that allows every memory request while counting how many were made.
  pub fn unlimited() -> Self {
    Self::with_rule(MemoryRule::Unlimited)
  }

  /// Creates a gate that refuses only the 0-indexed `k`-th memory request (`0` refuses the first
  /// request) and allows all other requests.
  pub fn refuse_only(k: usize) -> Self {
    Self::with_rule(MemoryRule::RefuseOnly(k))
  }

  /// Creates a gate that refuses the 0-indexed `k`-th memory request and every request after it.
  pub fn refuse_from(k: usize) -> Self {
    Self::with_rule(MemoryRule::RefuseFrom(k))
  }

  /// Creates a gate governed by `rule`.
  pub fn with_rule(rule: MemoryRule) -> Self {
    Self {
      inner: Arc::new(MemoryGateInner {
        rule,
        asks: AtomicUsize::new(0),
        refusals: AtomicUsize::new(0),
      }),
    }
  }

  /// Returns the configured [`MemoryRule`].
  pub fn rule(&self) -> MemoryRule {
    self.inner.rule
  }

  /// Records one memory request and checks whether the configured rule refuses it.
  ///
  /// # Errors
  ///
  /// Returns [`MemoryRefused`] when the current request index matches the configured refusal rule.
  pub fn ask(&self) -> Result<(), MemoryRefused> {
    let idx = self.inner.asks.fetch_add(1, Ordering::Relaxed);
    let refused = match self.inner.rule {
      MemoryRule::Unlimited => false,
      MemoryRule::RefuseOnly(k) => idx == k,
      MemoryRule::RefuseFrom(k) => idx >= k,
    };

    if refused {
      self.inner.refusals.fetch_add(1, Ordering::Relaxed);
      Err(MemoryRefused)
    } else {
      Ok(())
    }
  }

  /// Returns the total number of [`MemoryGate::ask`] calls made so far.
  pub fn asks(&self) -> usize {
    self.inner.asks.load(Ordering::Relaxed)
  }

  /// Returns the total number of requests refused so far.
  pub fn refusals(&self) -> usize {
    self.inner.refusals.load(Ordering::Relaxed)
  }

  /// Resets the recorded ask and refusal counts to zero without changing the refusal rule.
  pub fn reset(&self) {
    self.inner.asks.store(0, Ordering::Relaxed);
    self.inner.refusals.store(0, Ordering::Relaxed);
  }
}

impl Default for MemoryGate {
  fn default() -> Self {
    Self::unlimited()
  }
}
