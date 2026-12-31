//! Deterministic memory-refusal handle for testing allocation failure at the *k*-th request.

use core::cell::Cell;
use core::fmt;
use std::rc::Rc;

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
  RefuseOnly(u64),
  /// Refuse the 0-indexed `k`-th memory request and every request after it.
  RefuseFrom(u64),
}

#[derive(Debug)]
struct MemoryGateInner {
  rule: MemoryRule,
  asks: Cell<u64>,
  refusals: Cell<u64>,
}

/// Shared single-threaded handle handed to machine constructors so tests can refuse the *k*-th
/// asking for memory identically on 32-bit and 64-bit targets.
///
/// Cloning a [`MemoryGate`] shares the same underlying 64-bit request counter and refusal rule
/// across the harness and every machine built with it.
#[derive(Clone, Debug)]
pub struct MemoryGate {
  inner: Rc<MemoryGateInner>,
}

impl MemoryGate {
  /// Creates a gate that allows every memory request while counting how many were made.
  pub fn unlimited() -> Self {
    Self::with_rule(MemoryRule::Unlimited)
  }

  /// Creates a gate that refuses only the 0-indexed `k`-th memory request (`0` refuses the first
  /// request) and allows all other requests.
  pub fn refuse_only(k: u64) -> Self {
    Self::with_rule(MemoryRule::RefuseOnly(k))
  }

  /// Creates a gate that refuses the 0-indexed `k`-th memory request and every request after it.
  pub fn refuse_from(k: u64) -> Self {
    Self::with_rule(MemoryRule::RefuseFrom(k))
  }

  /// Creates a gate governed by `rule`.
  pub fn with_rule(rule: MemoryRule) -> Self {
    Self {
      inner: Rc::new(MemoryGateInner {
        rule,
        asks: Cell::new(0),
        refusals: Cell::new(0),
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
    let idx = self.inner.asks.get();
    self.inner.asks.set(idx.saturating_add(1));
    let refused = match self.inner.rule {
      MemoryRule::Unlimited => false,
      MemoryRule::RefuseOnly(k) => idx == k,
      MemoryRule::RefuseFrom(k) => idx >= k,
    };

    if refused {
      self
        .inner
        .refusals
        .set(self.inner.refusals.get().saturating_add(1));
      Err(MemoryRefused)
    } else {
      Ok(())
    }
  }

  /// Returns the total number of [`MemoryGate::ask`] calls made so far.
  pub fn asks(&self) -> u64 {
    self.inner.asks.get()
  }

  /// Returns the total number of requests refused so far.
  pub fn refusals(&self) -> u64 {
    self.inner.refusals.get()
  }

  /// Resets the recorded ask and refusal counts to zero without changing the refusal rule.
  pub fn reset(&self) {
    self.inner.asks.set(0);
    self.inner.refusals.set(0);
  }
}

impl Default for MemoryGate {
  fn default() -> Self {
    Self::unlimited()
  }
}
