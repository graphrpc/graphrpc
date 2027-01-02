//! Incoming items of a call, waiting for the program to take them.

#![deny(
  clippy::arithmetic_side_effects,
  clippy::expect_used,
  clippy::indexing_slicing,
  clippy::panic,
  clippy::todo,
  clippy::unreachable,
  clippy::unwrap_used
)]

use core::fmt;

use crate::{
  Memory, NoMemory, Octets, Parts,
  memory::{Own, Table},
  record::{Code, Failure, GoesAgain},
};

/// A call's failure as told to the client's program by [`Taken::Failed`].
pub struct Failed<P: Parts> {
  code: Code,
  not_begun: bool,
  never_left: bool,
  has_taken: bool,
  body: Option<Octets<P>>,
}

impl<P: Parts> Failed<P> {
  /// A failure from the wire, whose body has already passed [`Failure::read`].
  pub(crate) const fn from_wire(code: Code, not_begun: bool, body: Octets<P>) -> Self {
    Self {
      code,
      not_begun,
      never_left: false,
      has_taken: false,
      body: Some(body),
    }
  }

  /// A failure synthesized by this side's own machine.
  pub(crate) const fn local(code: Code, not_begun: bool, never_left: bool) -> Self {
    Self {
      code,
      not_begun,
      never_left,
      has_taken: false,
      body: None,
    }
  }

  /// Records whether the program had already taken an item of this call.
  pub(crate) const fn with_taken(mut self, has_taken: bool) -> Self {
    self.has_taken = has_taken;
    self
  }

  /// The status code.
  pub const fn code(&self) -> Code {
    self.code
  }

  /// The failure record, borrowed from its stored octets when present.
  pub fn failure(&self) -> Failure<'_> {
    if let Some(body) = &self.body
      && let Ok(parsed) = Failure::read(body.as_ref())
    {
      return parsed;
    }
    let mut failure = Failure::new(self.code);
    failure.not_begun = self.not_begun;
    failure
  }

  /// Whether the answering side confirmed no handler had begun this call.
  pub const fn not_begun(&self) -> bool {
    self.not_begun
  }

  /// Whether not a single octet of this call's `OPEN` was written before the connection ended.
  pub const fn never_left(&self) -> bool {
    self.never_left
  }

  /// Whether this call may be sent again automatically.
  ///
  /// `repeatable`: the method is a query or is marked idempotent.
  pub const fn may_go_again(&self, repeatable: bool) -> bool {
    if self.never_left {
      return true;
    }
    match self.code.goes_again() {
      GoesAgain::Never => false,
      GoesAgain::NotBegun => self.not_begun,
      GoesAgain::ByRule => repeatable && !self.has_taken,
      GoesAgain::NotBegunOrByRule => self.not_begun || (repeatable && !self.has_taken),
    }
  }

  #[cfg(any(feature = "simulation", test))]
  pub(crate) fn body_octets(&self) -> Option<&[u8]> {
    self.body.as_ref().map(AsRef::as_ref)
  }
}

impl<P: Parts> Clone for Failed<P> {
  fn clone(&self) -> Self {
    Self {
      code: self.code,
      not_begun: self.not_begun,
      never_left: self.never_left,
      has_taken: self.has_taken,
      body: self.body.clone(),
    }
  }
}

impl<P: Parts> fmt::Debug for Failed<P>
where
  Octets<P>: fmt::Debug,
{
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Failed")
      .field("code", &self.code)
      .field("not_begun", &self.not_begun)
      .field("never_left", &self.never_left)
      .field("has_taken", &self.has_taken)
      .field("body", &self.body)
      .finish()
  }
}

impl<P: Parts> PartialEq for Failed<P>
where
  Octets<P>: PartialEq,
{
  fn eq(&self, other: &Self) -> bool {
    self.code == other.code
      && self.not_begun == other.not_begun
      && self.never_left == other.never_left
      && self.has_taken == other.has_taken
      && self.body == other.body
  }
}

impl<P: Parts> Eq for Failed<P> where Octets<P>: Eq {}

/// What [`Connection::take`](crate::Connection::take) returns.
#[non_exhaustive]
pub enum Taken<P: Parts> {
  /// The next whole item.
  Item(Octets<P>),
  /// The incoming stream ended cleanly.
  End,
  /// The incoming stream at a server was cut before ending cleanly.
  ///
  /// The code says by what: [`Code::DONE`] when the answer had its end first, the code of its failure,
  /// the code with which the caller gave up, or why the machine ended the call.
  Cut(Code),
  /// The call failed at a client.
  Failed(Failed<P>),
  /// Nothing is ready to take right now.
  Nothing,
}

impl<P: Parts> Clone for Taken<P> {
  fn clone(&self) -> Self {
    match self {
      Self::Item(octets) => Self::Item(octets.clone()),
      Self::End => Self::End,
      Self::Cut(code) => Self::Cut(*code),
      Self::Failed(failed) => Self::Failed(failed.clone()),
      Self::Nothing => Self::Nothing,
    }
  }
}

impl<P: Parts> fmt::Debug for Taken<P>
where
  Octets<P>: fmt::Debug,
{
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Item(octets) => f.debug_tuple("Item").field(octets).finish(),
      Self::End => f.write_str("End"),
      Self::Cut(code) => f.debug_tuple("Cut").field(code).finish(),
      Self::Failed(failed) => f.debug_tuple("Failed").field(failed).finish(),
      Self::Nothing => f.write_str("Nothing"),
    }
  }
}

impl<P: Parts> PartialEq for Taken<P>
where
  Octets<P>: PartialEq,
{
  fn eq(&self, other: &Self) -> bool {
    match (self, other) {
      (Self::Item(a), Self::Item(b)) => a == b,
      (Self::End, Self::End) | (Self::Nothing, Self::Nothing) => true,
      (Self::Cut(a), Self::Cut(b)) => a == b,
      (Self::Failed(a), Self::Failed(b)) => a == b,
      _ => false,
    }
  }
}

impl<P: Parts> Eq for Taken<P> where Octets<P>: Eq {}

/// The end standing behind any whole items in a [`Line`].
pub(crate) enum LineEnd<P: Parts> {
  End,
  Cut(Code),
  Failed(Failed<P>),
}

/// A whole item that stands behind another one.
struct Behind<P: Parts> {
  item: Octets<P>,
  /// So much room of its call stays with it until it is the first.
  held: u32,
}

/// The incoming item line of one call: whole items, perhaps one growing, perhaps an end.
///
/// The item that the program reads next, whole or growing, holds no room of its call: so an item of
/// any length can come. Those behind it hold what their frames have cost.
pub(crate) struct Line<P: Parts> {
  first: Option<Octets<P>>,
  rest: Table<Behind<P>>,
  growing: Option<<P::Memory as Memory>::Growing>,
  /// How many octets the frames of the growing item have of which the head is there.
  growing_len: usize,
  /// How many octets all items have, with the growing one.
  octets: usize,
  /// So much room stays with the growing item, which stands behind a whole one.
  growing_held: u32,
  end: Option<LineEnd<P>>,
  end_taken: bool,
  has_taken_item: bool,
  /// Whether the next arrival transitions the line from nothing to something.
  armed: bool,
}

impl<P: Parts> Line<P> {
  pub(crate) const fn new() -> Self {
    Self {
      first: None,
      rest: Table::new(),
      growing: None,
      growing_len: 0,
      octets: 0,
      growing_held: 0,
      end: None,
      end_taken: false,
      has_taken_item: false,
      armed: true,
    }
  }

  /// How many octets this line keeps in memory.
  pub(crate) const fn octets(&self) -> usize {
    self.octets
  }

  pub(crate) const fn is_growing(&self) -> bool {
    self.growing.is_some()
  }

  pub(crate) const fn growing_len(&self) -> usize {
    self.growing_len
  }

  pub(crate) const fn end_taken(&self) -> bool {
    self.end_taken
  }

  pub(crate) const fn has_takeable(&self) -> bool {
    self.first.is_some() || self.end.is_some()
  }

  pub(crate) fn begin_growing(
    &mut self,
    own: &mut Own<P>,
    first: usize,
    most: usize,
  ) -> Result<(), NoMemory> {
    let growing = own.memory().begin(first, most)?;
    self.growing = Some(growing);
    self.growing_len = first;
    self.octets = self.octets.saturating_add(first);
    Ok(())
  }

  pub(crate) fn add_growing(&mut self, own: &mut Own<P>, octets: &[u8]) -> Result<(), NoMemory> {
    let Some(growing) = self.growing.as_mut() else {
      return Ok(());
    };
    if !octets.is_empty() {
      own.memory().add(growing, octets)?;
    }
    Ok(())
  }

  /// Makes room for the next frame of the growing item, which has so many octets.
  pub(crate) fn reserve_growing(&mut self, own: &mut Own<P>, more: usize) -> Result<(), NoMemory> {
    let Some(growing) = self.growing.as_mut() else {
      return Ok(());
    };
    own.memory().reserve(growing, more)?;
    self.growing_len = self.growing_len.saturating_add(more);
    self.octets = self.octets.saturating_add(more);
    Ok(())
  }

  /// What a frame of the growing item has cost of the room of its call. Gives what of it goes back at
  /// once: all, where the program reads this item next, and else nothing.
  pub(crate) const fn hold(&mut self, cost: u32) -> u32 {
    if self.first.is_none() {
      return cost;
    }
    self.growing_held = self.growing_held.saturating_add(cost);
    0
  }

  /// Finishes the growing item and pushes it onto the line.
  ///
  /// Returns `true` when this triggers [`Event::Something`](crate::Event::Something).
  pub(crate) fn finish_growing(&mut self, own: &mut Own<P>) -> Result<bool, NoMemory> {
    let Some(growing) = self.growing.take() else {
      return Ok(false);
    };
    let len = core::mem::take(&mut self.growing_len);
    let held = core::mem::take(&mut self.growing_held);
    let whole = own.memory().whole(growing);
    let pushed = whole.and_then(|item| self.push_item(own, Behind { item, held }));
    if pushed.is_err() {
      self.octets = self.octets.saturating_sub(len);
    }
    pushed
  }

  pub(crate) fn drop_growing(&mut self) {
    self.growing = None;
    self.octets = self.octets.saturating_sub(self.growing_len);
    self.growing_len = 0;
    self.growing_held = 0;
  }

  /// Where nothing stands in front of it, it has given its room back while it grew.
  fn push_item(&mut self, own: &mut Own<P>, item: Behind<P>) -> Result<bool, NoMemory> {
    if self.first.is_none() {
      self.first = Some(item.item);
    } else {
      own.grow(&mut self.rest, usize::MAX)?;
      self.rest.push(item);
    }
    Ok(core::mem::take(&mut self.armed))
  }

  /// Sets the end of this line if none has been recorded yet.
  ///
  /// Drops any unfinished growing item and returns `true` when this triggers
  /// [`Event::Something`](crate::Event::Something).
  pub(crate) fn set_end(&mut self, end: LineEnd<P>) -> bool {
    self.drop_growing();
    if self.end.is_some() || self.end_taken {
      return false;
    }
    self.end = Some(end);
    core::mem::take(&mut self.armed)
  }

  /// Takes the next item or end from this line. Gives with it what goes back of the room of the call:
  /// the next item is the first now, and what has stayed with it is free.
  pub(crate) fn take(&mut self, own: &mut Own<P>) -> (Taken<P>, u32) {
    if let Some(item) = self.first.take() {
      self.has_taken_item = true;
      self.octets = self.octets.saturating_sub(item.as_ref().len());
      let back = match own.take_first(&mut self.rest) {
        Some(next) => {
          self.first = Some(next.item);
          next.held
        }
        None => core::mem::take(&mut self.growing_held),
      };
      return (Taken::Item(item), back);
    }
    if let Some(end) = self.end.take() {
      self.end_taken = true;
      let taken = match end {
        LineEnd::End => Taken::End,
        LineEnd::Cut(code) => Taken::Cut(code),
        LineEnd::Failed(failed) => Taken::Failed(failed.with_taken(self.has_taken_item)),
      };
      return (taken, 0);
    }
    self.armed = true;
    (Taken::Nothing, 0)
  }

  /// What was there has been taken before the program was told of it, so it is told of the next.
  pub(crate) const fn arm(&mut self) {
    self.armed = true;
  }

  /// Drops every item, growing buffer, and pending end, releasing the overflow table.
  pub(crate) fn clear_all(&mut self, own: &mut Own<P>) {
    self.first = None;
    self.drop_growing();
    self.octets = 0;
    self.end = None;
    self.armed = true;
    let rest = core::mem::replace(&mut self.rest, Table::new());
    own.release_table(rest);
  }

  #[cfg(any(feature = "simulation", test))]
  pub(crate) const fn asked(&self) -> usize {
    self.rest.asked()
  }

  /// How much room of the call stays with items.
  #[cfg(any(feature = "simulation", test))]
  pub(crate) fn held(&self) -> u32 {
    let behind = self.rest.iter().map(|behind| behind.held);
    behind.fold(self.growing_held, u32::saturating_add)
  }

  #[cfg(any(feature = "simulation", test))]
  pub(crate) fn check(&self) -> Result<(), crate::connection::Broken> {
    if self.first.is_none() && !self.rest.is_empty() {
      return Err(crate::connection::Broken::new(
        "an empty line head has no overflow items behind it",
      ));
    }
    if self.growing.is_none() && (self.growing_len != 0 || self.growing_held != 0) {
      return Err(crate::connection::Broken::new(
        "a line with no growing item has no octets and no room for one",
      ));
    }
    let whole = self
      .first
      .iter()
      .chain(self.rest.iter().map(|behind| &behind.item))
      .map(|item| item.as_ref().len())
      .fold(self.growing_len, usize::saturating_add);
    if whole != self.octets {
      return Err(crate::connection::Broken::new(
        "what a line counts is what its items have",
      ));
    }
    if self.first.is_none() && self.growing_held != 0 {
      return Err(crate::connection::Broken::new(
        "the item that is read next holds no room of its call",
      ));
    }
    if self.end.is_some() && self.end_taken {
      return Err(crate::connection::Broken::new(
        "an end that was taken does not wait in the line",
      ));
    }
    Ok(())
  }

  #[cfg(any(feature = "simulation", test))]
  pub(crate) fn digest(&self, digest: &mut crate::connection::simulation::Digest) {
    let count = usize::from(self.first.is_some()).saturating_add(self.rest.len());
    digest.size(count);
    if let Some(first) = &self.first {
      digest.octets(first.as_ref());
    }
    for behind in self.rest.iter() {
      digest.octets(behind.item.as_ref());
      digest.number(u64::from(behind.held));
    }
    digest.flag(self.growing.is_some());
    digest.size(self.growing_len);
    digest.number(u64::from(self.growing_held));
    match &self.end {
      None => digest.number(0),
      Some(LineEnd::End) => digest.number(1),
      Some(LineEnd::Cut(code)) => {
        digest.number(2);
        digest.number(u64::from(code.raw()));
      }
      Some(LineEnd::Failed(failed)) => {
        digest.number(3);
        digest.number(u64::from(failed.code().raw()));
        digest.flag(failed.not_begun());
        digest.flag(failed.never_left());
        digest.octets(failed.body_octets().unwrap_or_default());
      }
    }
    digest.flag(self.end_taken);
    digest.flag(self.has_taken_item);
    digest.flag(self.armed);
  }
}
