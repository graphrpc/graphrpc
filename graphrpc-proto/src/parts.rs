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

use crate::{Budget, Fair, Instant, Memory, Turns};

/// The owned octets type of a connection's [`Parts`].
pub type Octets<P> = <<P as Parts>::Memory as Memory>::Octets;

/// The parts of a connection that a program can exchange.
///
/// [`Plain`] has the default ones. A program with needs of its own, such as another clock, a
/// fixed piece of memory for each connection, or another turn scheduler, writes a type with this
/// trait.
pub trait Parts {
  /// The clock.
  type Instant: Instant;

  /// What says how much memory the connection may take.
  type Memory: Memory;

  /// What decides which sender writes the next frame.
  type Turns: Turns;

  /// The memory of this connection.
  fn memory(&mut self) -> &mut Self::Memory;

  /// The turn scheduler of this connection.
  fn turns(&mut self) -> &mut Self::Turns;
}

/// The default parts: a [`Budget`], [`Fair`] turns, and `I` for the clock.
pub struct Plain<I = Duration> {
  memory: Budget,
  turns: Fair,
  clock: PhantomData<fn() -> I>,
}

impl<I> Plain<I> {
  /// The default parts, with memory out of `memory`.
  pub fn new(memory: Budget) -> Self {
    let turns = Fair::new(memory.clone());
    Self {
      memory,
      turns,
      clock: PhantomData,
    }
  }
}

impl<I: Instant> Parts for Plain<I> {
  type Instant = I;
  type Memory = Budget;
  type Turns = Fair;

  fn memory(&mut self) -> &mut Budget {
    &mut self.memory
  }

  fn turns(&mut self) -> &mut Fair {
    &mut self.turns
  }
}
