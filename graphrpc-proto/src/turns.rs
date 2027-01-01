//! Who gets the next turn to write a frame.

#![deny(
  clippy::arithmetic_side_effects,
  clippy::expect_used,
  clippy::indexing_slicing,
  clippy::panic,
  clippy::todo,
  clippy::unreachable,
  clippy::unwrap_used
)]

use std::vec::Vec;

use crate::{Budget, Call, Memory, NoMemory, memory::grow_vec};

/// Something that has frames to write in turns.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[non_exhaustive]
pub enum Sender {
  /// A call that has an item to send, and room of its own for a frame of it.
  Call(Call),
}

/// Decides which sender writes the next frame.
///
/// [`Fair`] gives each sender one frame in turn. A program with its own priorities writes a type
/// with this trait.
pub trait Turns {
  /// `sender` now has something to send. It is not said twice without a [`leave`](Self::leave)
  /// between.
  ///
  /// # Errors
  ///
  /// [`NoMemory`] when growing its queue is refused.
  fn enter(&mut self, sender: Sender) -> Result<(), NoMemory>;

  /// `sender` has nothing more to send, or no room of its own for it.
  fn leave(&mut self, sender: Sender);

  /// The next sender that `can` says may write now, or `None` when none can.
  ///
  /// It is asked only when one can, and never while the connection has no room for a frame of any item:
  /// all that can write by themselves then can. Where it names one that cannot, that one is passed over and it is
  /// asked again, at most as often as there are calls. Where it names nobody, no item goes before the
  /// next call of [`output`](crate::Connection::output), which says [`Left::Nothing`](crate::Left)
  /// until then: whoever holds senders back has to see to it that `output` is called again.
  fn next(&mut self, can: &mut dyn FnMut(Sender) -> bool) -> Option<Sender>;

  /// So many octets it has taken out of the connection's [`Memory`] and keeps when nobody has
  /// anything to send. They serve the next senders, so they do not count when the connection asks
  /// whether its memory is [tight](Memory::is_tight).
  fn kept(&self) -> usize {
    0
  }
}

/// No seat.
const NONE: u32 = u32::MAX;

/// Round-robin turns: one frame per sender, in order.
///
/// Entering and leaving cost the same, however many senders there are.
pub struct Fair<M: Memory = Budget> {
  memory: M,
  /// One seat for each place in the table of calls. Who sits is linked in the order of the turns.
  seats: Vec<Seat>,
  asked: usize,
  first: u32,
  last: u32,
}

#[derive(Clone, Copy)]
struct Seat {
  sender: Option<Sender>,
  before: u32,
  behind: u32,
}

impl<M: Memory> Fair<M> {
  /// A fair scheduler whose queue asks `memory` before growing.
  pub const fn new(memory: M) -> Self {
    Self {
      memory,
      seats: Vec::new(),
      asked: 0,
      first: NONE,
      last: NONE,
    }
  }

  fn seat(&mut self, place: u32) -> Option<&mut Seat> {
    self.seats.get_mut(place as usize)
  }

  /// Seats `sender` behind all others.
  fn link(&mut self, place: u32, sender: Sender) {
    let before = self.last;
    if let Some(seat) = self.seat(place) {
      *seat = Seat {
        sender: Some(sender),
        before,
        behind: NONE,
      };
    }
    match self.seat(before) {
      Some(seat) => seat.behind = place,
      None => self.first = place,
    }
    self.last = place;
  }

  /// Empties a seat in which somebody sits.
  fn unlink(&mut self, place: u32) {
    let Some(seat) = self.seat(place) else {
      return;
    };
    let Seat { before, behind, .. } = *seat;
    seat.sender = None;
    match self.seat(before) {
      Some(seat) => seat.behind = behind,
      None => self.first = behind,
    }
    match self.seat(behind) {
      Some(seat) => seat.before = before,
      None => self.last = before,
    }
  }
}

/// The seat of a sender.
const fn place_of(sender: Sender) -> u32 {
  let Sender::Call(call) = sender;
  call.place()
}

impl<M: Memory> Turns for Fair<M> {
  fn enter(&mut self, sender: Sender) -> Result<(), NoMemory> {
    let place = place_of(sender);
    while self.seats.len() <= place as usize {
      let more = grow_vec(&mut self.memory, &mut self.seats, usize::MAX)?;
      self.asked = self.asked.saturating_add(more);
      self.seats.push(Seat {
        sender: None,
        before: NONE,
        behind: NONE,
      });
    }

    match self.seat(place) {
      Some(seat) if seat.sender.is_some() => seat.sender = Some(sender),
      _ => self.link(place, sender),
    }
    Ok(())
  }

  fn leave(&mut self, sender: Sender) {
    let place = place_of(sender);
    if self
      .seat(place)
      .is_some_and(|seat| seat.sender == Some(sender))
    {
      self.unlink(place);
    }
  }

  fn next(&mut self, can: &mut dyn FnMut(Sender) -> bool) -> Option<Sender> {
    let mut place = self.first;
    loop {
      let seat = *self.seat(place)?;
      let sender = seat.sender?;
      if can(sender) {
        self.unlink(place);
        self.link(place, sender);
        return Some(sender);
      }
      place = seat.behind;
    }
  }

  fn kept(&self) -> usize {
    self.asked
  }
}

impl<M: Memory> Drop for Fair<M> {
  fn drop(&mut self) {
    if self.asked > 0 {
      self.memory.back(self.asked);
    }
  }
}
