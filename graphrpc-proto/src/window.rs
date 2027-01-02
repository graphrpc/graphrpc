//! What a receiver counts of the octets that the peer may still send: for the connection, and for
//! each call.

#![deny(
  clippy::arithmetic_side_effects,
  clippy::expect_used,
  clippy::indexing_slicing,
  clippy::panic,
  clippy::todo,
  clippy::unreachable,
  clippy::unwrap_used
)]

use crate::{
  queue::{FRAME_OVERHEAD, NEED_OF_ANY},
  record::Code,
};

/// The room of one direction, of the size that the `HELLO` of this side has said.
///
/// What frames have cost is in one of three places: still held by whoever has their octets, owed to
/// the peer, or granted to it again.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Window {
  /// 0: the direction has ended, and nothing comes back any more.
  size: u32,
  /// So much the peer may send, where it has read every `ROOM`.
  open: u32,
  /// So much has come back since the last grant.
  owed: u32,
  /// So much of `open` the next `ROOM` says.
  granted: u32,
}

impl Window {
  pub(crate) const fn new(size: u32) -> Self {
    Self {
      size,
      open: size,
      owed: 0,
      granted: 0,
    }
  }

  /// A counted frame has come whose body has so many octets. Gives what it costs, which comes
  /// [`back`](Self::back) once.
  ///
  /// # Errors
  ///
  /// `PROTOCOL` when the peer had no room for it. What is granted is none as long as the `ROOM` that
  /// says it has not begun to go.
  pub(crate) fn spend(&mut self, length: u32) -> Result<u32, Code> {
    let cost = length.checked_add(FRAME_OVERHEAD).ok_or(Code::PROTOCOL)?;
    let told = self.open.saturating_sub(self.granted);
    if cost > told {
      return Err(Code::PROTOCOL);
    }
    self.open = self.open.saturating_sub(cost);
    Ok(cost)
  }

  /// What a frame has cost goes back to the peer, in steps of half the size, or a sixteenth once
  /// less than [`NEED_OF_ANY`] is open. Says whether a `ROOM` is due from now on that was not
  /// before.
  pub(crate) fn back(&mut self, cost: u32) -> bool {
    if self.is_closed() {
      return false;
    }
    self.owed = self.owed.saturating_add(cost);
    let step = if self.open < NEED_OF_ANY {
      self.size.div_ceil(16)
    } else {
      self.size.div_ceil(2)
    };
    if self.owed < step {
      return false;
    }
    let was_due = self.is_due();
    let owed = core::mem::take(&mut self.owed);
    self.open = self.open.saturating_add(owed);
    self.granted = self.granted.saturating_add(owed);
    !was_due
  }

  /// A `ROOM` has to go.
  pub(crate) const fn is_due(&self) -> bool {
    self.granted > 0
  }

  /// What that says.
  pub(crate) const fn granted(&self) -> u32 {
    self.granted
  }

  /// Its first octet goes. What is granted from here on is the next one's.
  pub(crate) fn room_begins(&mut self) {
    self.granted = 0;
  }

  /// The direction has ended: no `ROOM` has a use.
  pub(crate) const fn close(&mut self) {
    *self = Self::new(0);
  }

  pub(crate) const fn is_closed(&self) -> bool {
    self.size == 0
  }

  #[cfg(test)]
  pub(crate) const fn open(&self) -> u32 {
    self.open
  }

  /// Whether nothing of it is lost and nothing is there twice, where `held` stays with items.
  #[cfg(any(feature = "simulation", test))]
  pub(crate) fn adds_up(&self, held: u32) -> bool {
    let sum = self
      .open
      .checked_add(self.owed)
      .and_then(|sum| sum.checked_add(held));
    sum == Some(self.size)
      && self.granted <= self.open
      && (self.is_closed() || self.owed < self.size.div_ceil(2))
  }

  #[cfg(any(feature = "simulation", test))]
  pub(crate) fn digest(&self, digest: &mut crate::connection::simulation::Digest) {
    for number in [self.size, self.open, self.owed, self.granted] {
      digest.number(u64::from(number));
    }
  }
}

#[cfg(test)]
mod tests;
