//! What a program can exchange in a connection, and what stands there by default.

#![deny(
  clippy::arithmetic_side_effects,
  clippy::expect_used,
  clippy::indexing_slicing,
  clippy::panic,
  clippy::todo,
  clippy::unreachable,
  clippy::unwrap_used
)]

use core::{marker::PhantomData, time::Duration};

use crate::{Budget, Instant, Memory};

/// The parts of a connection that a program can exchange.
///
/// [`Plain`] has the default ones. A program with needs of its own, such as another clock or a
/// fixed piece of memory for each connection, writes a type with this trait.
pub trait Parts {
  /// The clock.
  type Instant: Instant;

  /// What says how much memory the connection may take.
  type Memory: Memory;

  /// The memory of this connection.
  fn memory(&mut self) -> &mut Self::Memory;
}

/// The default parts: a [`Budget`], and `I` for the clock.
pub struct Plain<I = Duration> {
  memory: Budget,
  clock: PhantomData<fn() -> I>,
}

impl<I> Plain<I> {
  /// The default parts, with memory out of `memory`.
  pub const fn new(memory: Budget) -> Self {
    Self {
      memory,
      clock: PhantomData,
    }
  }
}

impl<I: Instant> Parts for Plain<I> {
  type Instant = I;
  type Memory = Budget;

  fn memory(&mut self) -> &mut Budget {
    &mut self.memory
  }
}
