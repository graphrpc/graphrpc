//! What the peer is owed, and what it may still waste.

use crate::{
  NoMemory, Parts,
  frame::{Number, Ping},
  memory::{Own, Table},
  record::{Code, Failure},
};

use super::marks::{Mark, Marks};

/// So many `PONG`s may wait to be written.
pub(super) const MOST_PONGS: usize = 16;

/// So many refusals may wait to be written.
pub(super) const MOST_REFUSALS: usize = 1_024;

/// So many frames without a use a peer may send at once.
pub(super) const MOST_USELESS: u32 = 1_024;

/// The `PONG`s that have to go, in the order of their `PING`s.
pub(super) struct Pongs {
  row: [[u8; Ping::LEN]; MOST_PONGS],
  first: usize,
  len: usize,
}

impl Pongs {
  pub(super) const fn new() -> Self {
    Self {
      row: [[0; Ping::LEN]; MOST_PONGS],
      first: 0,
      len: 0,
    }
  }

  pub(super) const fn is_empty(&self) -> bool {
    self.len == 0
  }

  pub(super) const fn is_full(&self) -> bool {
    self.len >= MOST_PONGS
  }

  pub(super) fn push(&mut self, payload: [u8; Ping::LEN]) {
    if !self.is_full()
      && let Some(place) = self.row.get_mut(Self::place(self.first, self.len))
    {
      *place = payload;
      self.len = self.len.saturating_add(1);
    }
  }

  pub(super) fn first(&self) -> Option<[u8; Ping::LEN]> {
    if self.is_empty() {
      return None;
    }
    self.row.get(self.first).copied()
  }

  pub(super) const fn take_first(&mut self) {
    if !self.is_empty() {
      self.first = Self::place(self.first, 1);
      self.len = self.len.saturating_sub(1);
    }
  }

  const fn place(first: usize, behind: usize) -> usize {
    first.wrapping_add(behind) % MOST_PONGS
  }

  #[cfg(any(feature = "simulation", test))]
  pub(super) const fn len(&self) -> usize {
    self.len
  }

  #[cfg(any(feature = "simulation", test))]
  pub(super) fn iter(&self) -> impl Iterator<Item = &[u8; Ping::LEN]> {
    (0..self.len).filter_map(|behind| self.row.get(Self::place(self.first, behind)))
  }
}

/// Why a call is refused that never got a place.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Why {
  /// There is no place now. Perhaps the caller may come back after so many milliseconds.
  Busy(Option<u32>),
  /// The head has a word that this machine does not know.
  UnknownWord(u32),
  /// The head carried `left == 0`.
  Time,
}

/// The refusal of a call that never got a place.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Refusal {
  pub(super) call: Number,
  pub(super) why: Why,
}

impl Refusal {
  /// What the caller is told: no handler has been given anything of the call.
  pub(super) const fn failure(&self) -> Failure<'static> {
    let (code, after, word) = match self.why {
      Why::Busy(after) => (Code::BUSY, after, None),
      Why::UnknownWord(word) => (Code::UNKNOWN_WORD, None, Some(word)),
      Why::Time => (Code::TIME, None, None),
    };
    let mut failure = Failure::new(code);
    failure.not_begun = true;
    failure.after = after;
    failure.word = word;
    failure
  }
}

/// The refusals that have to go, in the order of their calls.
pub(super) struct Refusals {
  row: Table<Refusal>,
  /// More memory was refused, and no refusal has gone since.
  is_refused: bool,
}

impl Refusals {
  pub(super) const fn new() -> Self {
    Self {
      row: Table::new(),
      is_refused: false,
    }
  }

  /// Takes the memory for the first step of the row. A server does so before anything can come: so
  /// there is always room for a refusal, and a call can be refused when there is no memory.
  pub(super) fn begin<P: Parts>(&mut self, own: &mut Own<P>) -> Result<(), NoMemory> {
    own.grow(&mut self.row, MOST_REFUSALS)
  }

  /// Whether there is a place for one more, which it makes if it can.
  ///
  /// A row that was refused more memory is full at the length that it has, and nobody is asked again
  /// before one refusal has gone. So what comes of an `OPEN` does not hang on how often it is offered.
  pub(super) fn has_place<P: Parts>(&mut self, own: &mut Own<P>, marks: &mut Marks) -> bool {
    if self.row.len() < self.row.room() {
      return true;
    }
    if self.row.len() >= MOST_REFUSALS {
      marks.set(Mark::RefusalsMost);
      return false;
    }

    self.is_refused = self.is_refused || own.grow(&mut self.row, MOST_REFUSALS).is_err();
    marks.set(if self.is_refused {
      Mark::RefusalsFull
    } else {
      Mark::RefusalsGrew
    });
    !self.is_refused
  }

  /// Adds one where [`has_place`](Self::has_place) has said yes.
  pub(super) fn push(&mut self, refusal: Refusal) {
    self.row.push(refusal);
  }

  pub(super) fn first(&self) -> Option<&Refusal> {
    self.row.first()
  }

  pub(super) fn take_first(&mut self) {
    self.row.take_first();
    self.is_refused = false;
  }

  /// What was asked for the row. It stays when the refusals have gone.
  pub(super) const fn asked(&self) -> usize {
    self.row.asked()
  }

  #[cfg(any(feature = "simulation", test))]
  pub(super) fn len(&self) -> usize {
    self.row.len()
  }

  #[cfg(any(feature = "simulation", test))]
  pub(super) fn room(&self) -> usize {
    self.row.room()
  }

  #[cfg(any(feature = "simulation", test))]
  pub(super) const fn is_refused(&self) -> bool {
    self.is_refused
  }

  #[cfg(any(feature = "simulation", test))]
  pub(super) fn iter(&self) -> impl Iterator<Item = &Refusal> {
    self.row.iter()
  }
}

/// How many frames without a use the peer may still send. Each whole second and each taken `OPEN`
/// gives one back.
///
/// Two things have to hold. A peer that keeps the rules is never cut by it. And what is free is
/// bounded: one `PING` for each silence, and one `PONG` for each `PING` of this side. Whether a frame is
/// one of those is judged when it is read; one more or less in 1,024 breaks neither.
pub(super) struct Patience {
  left: u32,
  /// So many seconds of the connection have been counted.
  seconds: u64,
}

impl Patience {
  pub(super) const fn new() -> Self {
    Self {
      left: MOST_USELESS,
      seconds: 0,
    }
  }

  /// Another one has come, `seconds` behind the beginning. `false`: that was one too many.
  pub(super) fn bears(&mut self, seconds: u64) -> bool {
    let more = seconds.saturating_sub(self.seconds);
    self.seconds = self.seconds.max(seconds);
    self.left = u32::try_from(more)
      .unwrap_or(MOST_USELESS)
      .saturating_add(self.left)
      .min(MOST_USELESS);

    match self.left.checked_sub(1) {
      Some(left) => {
        self.left = left;
        true
      }
      None => false,
    }
  }

  /// Gives one back when an `OPEN` is taken, capped at [`MOST_USELESS`].
  pub(super) const fn give_one(&mut self) {
    let next = self.left.saturating_add(1);
    self.left = if next > MOST_USELESS {
      MOST_USELESS
    } else {
      next
    };
  }

  #[cfg(any(feature = "simulation", test))]
  pub(super) const fn left(&self) -> u32 {
    self.left
  }

  #[cfg(any(feature = "simulation", test))]
  pub(super) const fn seconds(&self) -> u64 {
    self.seconds
  }
}
