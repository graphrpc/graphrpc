//! The table of open calls, their outgoing queues, small-frame marks, and pending events.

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
use std::vec::Vec;

use crate::{
  Event, Limits, NoMemory, Octets, Parts, Turns,
  call::{Answerer, Asker},
  connection::few::Few,
  frame::{Kind, MAX_BODY, Number},
  line::Line,
  memory::{Buffer, Own, Table},
  record::{Code, Failure},
  window::Window,
};

/// Sentinel for an absent intrusive-list index.
const NONE: u32 = u32::MAX;

/// The rows in which calls stand, each in the order in which they came. Standing in one takes no
/// memory: the links lie in the place of the call.
#[derive(Clone, Copy)]
enum Row {
  /// They owe small frames.
  Small,
  /// The program has not been told yet what has happened to them.
  Events,
  /// An item has begun to wait for room, and nobody has said since when.
  Untimed,
  /// Their program was told `Full`, and only what all calls together have waiting is in the way.
  Again,
}

/// The first and the last call of a [`Row`].
#[derive(Clone, Copy)]
struct Ends {
  head: u32,
  tail: u32,
}

impl Ends {
  const EMPTY: Self = Self {
    head: NONE,
    tail: NONE,
  };
}

/// The neighbours of a call in a [`Row`], if it stands there.
#[derive(Clone, Copy)]
struct Link {
  prev: u32,
  next: u32,
  is_in: bool,
}

impl Link {
  const OUT: Self = Self {
    prev: NONE,
    next: NONE,
    is_in: false,
  };
}

/// The least piece of a multi-frame item that a sender writes.
const LEAST_PIECE: usize = 1_024;

/// Counted overhead of every `ITEM_PIECE`, `ITEM`, and `ITEM_LAST` frame.
pub(crate) const FRAME_OVERHEAD: u32 = 32;

/// Event bitmask constants, ordered as [`Connection::poll`](crate::Connection::poll) emits them.
pub(crate) const EVT_OPENED: u8 = 1 << 0;
pub(crate) const EVT_SOMETHING: u8 = 1 << 1;
pub(crate) const EVT_AGAIN: u8 = 1 << 2;
pub(crate) const EVT_ENOUGH: u8 = 1 << 3;
pub(crate) const EVT_STOPPED: u8 = 1 << 4;

/// Handle of a call on a connection: its wire number and its place in the table.
///
/// Once the call's place is freed and reused for another number, a stale `Call` meets nothing.
///
/// It does not say of which connection it is. On another one it may meet a call that has the same
/// number and the same place, so a program with many connections keeps each `Call` beside its own.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct Call {
  number: Number,
  place: u32,
}

impl Call {
  pub(crate) const fn new(number: Number, place: u32) -> Self {
    Self { number, place }
  }

  pub(crate) const fn number(self) -> Number {
    self.number
  }

  pub(crate) const fn place(self) -> u32 {
    self.place
  }
}

/// Why a verb could not open a call or queue an item.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[non_exhaustive]
pub enum Refused {
  /// The peer's limit is reached, its `HELLO` has not arrived yet, or too much waits to be sent.
  Full,
  /// The call, direction, or connection has ended.
  Over,
  /// The item or head exceeds the peer's negotiated limit.
  TooLong,
  /// Memory was refused by [`Memory`](crate::Memory) or the allocator.
  NoMemory,
  /// No larger call number remains for this side.
  NoNumbers,
  /// The requested feature is not enabled or was not negotiated in `HELLO`.
  NotSaid,
}

impl fmt::Display for Refused {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      Self::Full => "the limit is full",
      Self::Over => "the call or connection is over",
      Self::TooLong => "above the peer's limit",
      Self::NoMemory => "memory was refused",
      Self::NoNumbers => "no call numbers left",
      Self::NotSaid => "not negotiated or not built",
    })
  }
}

impl core::error::Error for Refused {}

/// Returned when [`open`](crate::Connection::open) or [`give`](crate::Connection::give) refuses an
/// item, handing the caller's octets back.
pub struct Back<P: Parts> {
  /// Why the item was refused.
  pub why: Refused,
  /// The octets that were handed in.
  pub octets: Octets<P>,
}

impl<P: Parts> Clone for Back<P> {
  fn clone(&self) -> Self {
    Self {
      why: self.why,
      octets: self.octets.clone(),
    }
  }
}

impl<P: Parts> fmt::Debug for Back<P>
where
  Octets<P>: fmt::Debug,
{
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Back")
      .field("why", &self.why)
      .field("octets", &self.octets)
      .finish()
  }
}

impl<P: Parts> PartialEq for Back<P>
where
  Octets<P>: PartialEq,
{
  fn eq(&self, other: &Self) -> bool {
    self.why == other.why && self.octets == other.octets
  }
}

impl<P: Parts> Eq for Back<P> where Octets<P>: Eq {}

/// When a server's [`fail`](crate::Connection::fail) takes effect relative to queued items.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum When {
  /// Behind every item already queued for this call.
  Behind,
  /// At once, dropping every queued item that has not begun writing.
  Now,
}

/// An owed `FAIL` body waiting to be written.
pub(crate) enum OwedFail {
  /// What the machine says by itself, and what is left of a failure without memory for its words.
  Bare {
    code: Code,
    not_begun: bool,
    after: Option<u32>,
  },
  /// Encoded body of at most 32 octets, stored in place.
  Small(Few<32>),
  /// Encoded body longer than 32 octets, stored in connection memory.
  Long(Buffer),
}

impl OwedFail {
  /// Writes this failure into either `small` (returning `0` long octets) or reports its long
  /// buffer length without taking ownership.
  pub(crate) fn preview(&self, small: &mut Few<32>) -> Option<usize> {
    match self {
      Self::Bare {
        code,
        not_begun,
        after,
      } => {
        let mut failure = Failure::new(*code);
        failure.not_begun = *not_begun;
        failure.after = *after;
        let mut body = [0u8; 32];
        let len = failure.write(&mut body).ok()?;
        small.push(body.get(..len)?);
        Some(0)
      }
      Self::Small(few) => {
        small.push(few.as_slice());
        Some(0)
      }
      Self::Long(buffer) => Some(buffer.len()),
    }
  }

  /// The code that it says.
  pub(crate) fn code(&self) -> Code {
    let body = match self {
      Self::Bare { code, .. } => return *code,
      Self::Small(few) => few.as_slice(),
      Self::Long(buffer) => buffer.as_slice(),
    };
    Failure::read_front(body).map_or(Code::INTERNAL, |(code, _)| code)
  }

  /// Takes the long buffer when the `FAIL` frame begins writing.
  pub(crate) fn take_buffer(self) -> Buffer {
    match self {
      Self::Long(buffer) => buffer,
      Self::Bare { .. } | Self::Small(_) => Buffer::new(),
    }
  }

  /// Releases any owned buffer back to `own`.
  pub(crate) fn release<P: Parts>(self, own: &mut Own<P>) {
    if let Self::Long(buffer) = self {
      own.release(buffer);
    }
  }

  #[cfg(any(feature = "simulation", test))]
  pub(crate) const fn asked(&self) -> usize {
    match self {
      Self::Long(buffer) => buffer.asked(),
      Self::Bare { .. } | Self::Small(_) => 0,
    }
  }

  #[cfg(any(feature = "simulation", test))]
  pub(crate) fn digest(&self, digest: &mut crate::connection::simulation::Digest) {
    match self {
      Self::Bare {
        code,
        not_begun,
        after,
      } => {
        digest.number(0);
        digest.number(u64::from(code.raw()));
        digest.flag(*not_begun);
        digest.flag(after.is_some());
        digest.number(u64::from(after.unwrap_or_default()));
      }
      Self::Small(few) => {
        digest.number(1);
        digest.octets(few.as_slice());
      }
      Self::Long(buffer) => {
        digest.number(2);
        digest.octets(buffer.as_slice());
      }
    }
  }
}

/// How the outgoing item queue of a call ends once its items are written.
pub(crate) enum OutEnd {
  None,
  Last,
  End,
  Fail(OwedFail),
}

/// One queued outgoing item and how many of its octets have already begun writing.
struct OutItem<P: Parts> {
  octets: Octets<P>,
  sent: usize,
}

/// What the next piece of a queued item would be, without mutating the queue.
#[derive(Clone, Copy)]
pub(crate) struct PiecePlan {
  pub(crate) kind: Kind,
  pub(crate) len: usize,
  pub(crate) cost: u32,
}

/// Result of committing the first octet of a queued item piece.
pub(crate) struct TakenPiece<P: Parts> {
  pub(crate) kind: Kind,
  pub(crate) octets: Octets<P>,
  pub(crate) start: usize,
  pub(crate) end: usize,
  pub(crate) cost: u32,
  pub(crate) drained_end: OutEnd,
}

/// The outgoing item queue of one call.
pub(crate) struct OutQueue<P: Parts> {
  first: Option<OutItem<P>>,
  rest: Table<OutItem<P>>,
  end: OutEnd,
  /// What the items count that have not gone: each its octets, and [`EACH`] more until its last frame
  /// has begun.
  waiting: u64,
}

/// What an item counts beside its octets, so that empty ones are not free.
const EACH: u64 = FRAME_OVERHEAD as u64;

impl<P: Parts> OutQueue<P> {
  pub(crate) const fn new() -> Self {
    Self {
      first: None,
      rest: Table::new(),
      waiting: 0,
      end: OutEnd::None,
    }
  }

  pub(crate) const fn is_empty(&self) -> bool {
    self.first.is_none()
  }

  /// What the octets count that were given and have not begun to go.
  pub(crate) const fn waiting(&self) -> u64 {
    self.waiting
  }

  /// Pushes an item onto the queue. Sets `OutEnd::Last` when `last` is true.
  pub(crate) fn push(
    &mut self,
    own: &mut Own<P>,
    octets: Octets<P>,
    last: bool,
  ) -> Result<(), Back<P>> {
    let counts = octets_of(octets.as_ref().len()).saturating_add(EACH);
    let item = OutItem { octets, sent: 0 };
    if self.first.is_none() {
      self.first = Some(item);
    } else if own.grow(&mut self.rest, usize::MAX).is_err() {
      return Err(Back {
        why: Refused::NoMemory,
        octets: item.octets,
      });
    } else {
      self.rest.push(item);
    }
    self.waiting = self.waiting.saturating_add(counts);
    if last {
      self.end = OutEnd::Last;
    }
    Ok(())
  }

  /// Records `END` behind the queued items.
  pub(crate) fn set_end(&mut self) {
    self.end = OutEnd::End;
  }

  /// Records `FAIL` behind the queued items.
  pub(crate) fn set_fail(&mut self, fail: OwedFail) {
    self.end = OutEnd::Fail(fail);
  }

  /// What the least frame costs with which the item in front can go on, if there is one: with so much
  /// room [`plan_piece`](Self::plan_piece) finds a piece, and with less it does not.
  fn need(&self) -> Option<u32> {
    let item = self.first.as_ref()?;
    Some(need_of(
      item.octets.as_ref().len().saturating_sub(item.sent),
    ))
  }

  /// Plans the next counted frame from the front item given `left` room octets, without mutating.
  pub(crate) fn plan_piece(&self, left: u32) -> Option<PiecePlan> {
    let item = self.first.as_ref()?;
    let avail = left.checked_sub(FRAME_OVERHEAD)?;
    let rest = item.octets.as_ref().len().saturating_sub(item.sent);
    let max_body = usize::try_from(avail.min(MAX_BODY)).unwrap_or(MAX_BODY as usize);
    let n = rest.min(max_body);
    if n < rest && n < LEAST_PIECE {
      return None;
    }
    let kind = if n < rest {
      Kind::ItemPiece
    } else if self.rest.is_empty() && matches!(self.end, OutEnd::Last) {
      Kind::ItemLast
    } else {
      Kind::Item
    };
    let n_u32 = u32::try_from(n).ok()?;
    let cost = n_u32.checked_add(FRAME_OVERHEAD)?;
    Some(PiecePlan { kind, len: n, cost })
  }

  /// Commits the planned piece at its first octet.
  pub(crate) fn take_piece(&mut self, own: &mut Own<P>, left: u32) -> Option<TakenPiece<P>> {
    let plan = self.plan_piece(left)?;
    let item = self.first.as_mut()?;
    let start = item.sent;
    let end = start.saturating_add(plan.len);
    let total = item.octets.as_ref().len();
    self.waiting = self.waiting.saturating_sub(octets_of(plan.len));
    if end < total {
      item.sent = end;
      let octets = item.octets.clone();
      return Some(TakenPiece {
        kind: plan.kind,
        octets,
        start,
        end,
        cost: plan.cost,
        drained_end: OutEnd::None,
      });
    }
    self.waiting = self.waiting.saturating_sub(EACH);
    let popped = self.first.take()?;
    self.first = own.take_first(&mut self.rest);
    let drained_end = if self.first.is_none() {
      core::mem::replace(&mut self.end, OutEnd::None)
    } else {
      OutEnd::None
    };
    Some(TakenPiece {
      kind: plan.kind,
      octets: popped.octets,
      start,
      end,
      cost: plan.cost,
      drained_end,
    })
  }

  /// Drops all queued items and any trailing `OutEnd::Fail` buffer, releasing the overflow table.
  pub(crate) fn clear_all(&mut self, own: &mut Own<P>) {
    self.first = None;
    self.waiting = 0;
    let rest = core::mem::replace(&mut self.rest, Table::new());
    own.release_table(rest);
    if let OutEnd::Fail(fail) = core::mem::replace(&mut self.end, OutEnd::None) {
      fail.release(own);
    }
  }

  #[cfg(any(feature = "simulation", test))]
  pub(crate) const fn asked(&self) -> usize {
    let end = match &self.end {
      OutEnd::Fail(fail) => fail.asked(),
      OutEnd::None | OutEnd::Last | OutEnd::End => 0,
    };
    self.rest.asked().saturating_add(end)
  }

  #[cfg(any(feature = "simulation", test))]
  pub(crate) fn is_completely_empty(&self) -> bool {
    self.first.is_none() && self.rest.is_empty() && matches!(self.end, OutEnd::None)
  }

  #[cfg(any(feature = "simulation", test))]
  pub(crate) fn check(&self) -> Result<(), crate::connection::Broken> {
    if self.first.is_none() && !self.rest.is_empty() {
      return Err(crate::connection::Broken::new(
        "an empty queue head has no overflow items behind it",
      ));
    }
    if self.first.is_none() && !matches!(self.end, OutEnd::None) {
      return Err(crate::connection::Broken::new(
        "an empty queue holds no trailing end mark",
      ));
    }
    let items = self.first.iter().chain(self.rest.iter());
    let waiting = items
      .map(|item| octets_of(item.octets.as_ref().len().saturating_sub(item.sent)))
      .fold(0, |sum: u64, octets| {
        sum.saturating_add(octets).saturating_add(EACH)
      });
    if waiting != self.waiting {
      return Err(crate::connection::Broken::new(
        "what a queue counts is what waits in it",
      ));
    }
    Ok(())
  }

  #[cfg(any(feature = "simulation", test))]
  pub(crate) fn digest(&self, digest: &mut crate::connection::simulation::Digest) {
    let count = usize::from(self.first.is_some()).saturating_add(self.rest.len());
    digest.size(count);
    if let Some(first) = &self.first {
      digest.octets(first.octets.as_ref());
      digest.size(first.sent);
    }
    for item in self.rest.iter() {
      digest.octets(item.octets.as_ref());
      digest.size(item.sent);
    }
    match &self.end {
      OutEnd::None => digest.number(0),
      OutEnd::Last => digest.number(1),
      OutEnd::End => digest.number(2),
      OutEnd::Fail(fail) => {
        digest.number(3);
        fail.digest(digest);
      }
    }
  }
}

fn octets_of(len: usize) -> u64 {
  u64::try_from(len).unwrap_or(u64::MAX)
}

/// What the least frame costs that an item can go on with of which `rest` octets have not gone: all of
/// them, or a piece that is not too small.
pub(crate) fn need_of(rest: usize) -> u32 {
  u32::try_from(rest.min(LEAST_PIECE))
    .unwrap_or(u32::MAX)
    .saturating_add(FRAME_OVERHEAD)
}

/// With so much room a frame of any item can go: the whole rest of it, or a piece that is not too
/// small.
pub(crate) const NEED_OF_ANY: u32 = LEAST_PIECE as u32 + FRAME_OVERHEAD;

/// Whether the call with this number still has this place.
fn is_here<P: Parts>(slots: &[SlotEntry<P>], number: Number, idx: u32) -> bool {
  matches!(slots.get(idx as usize), Some(SlotEntry::Used(slot)) if slot.number == number)
}

/// Role-specific wire state of a call.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CallState {
  Asker(Asker),
  Answerer(Answerer),
}

impl CallState {
  pub(crate) const fn is_over(self) -> bool {
    matches!(
      self,
      Self::Asker(Asker::Over) | Self::Answerer(Answerer::Over)
    )
  }

  /// Whether items of the peer are still taken.
  pub(crate) const fn hears(self) -> bool {
    matches!(
      self,
      Self::Asker(Asker::Asking | Asker::Waiting) | Self::Answerer(Answerer::Asked)
    )
  }
}

/// One occupied call place.
pub(crate) struct Slot<P: Parts> {
  pub(crate) number: Number,
  pub(crate) state: CallState,
  /// Whether the program has ended its outgoing direction (`last`, `finish`, `fail`, or stopped).
  pub(crate) send_closed: bool,
  /// Client: whether at least one octet of `OPEN` was written.
  pub(crate) open_sent: bool,
  /// Client: whether the program explicitly called `stop`.
  pub(crate) stopped_by_program: bool,
  /// Server: whether the first request item has arrived whole.
  pub(crate) request_done: bool,
  /// Server: whether `begin` or `give` has touched this call (clears `not_begun` on `FAIL`).
  pub(crate) has_begun: bool,
  /// Server: whether a handler started via `begin` and has not yet called `over`.
  pub(crate) handler_runs: bool,
  /// Server: whether `over` has been called (suppresses all future events).
  pub(crate) over_called: bool,
  /// Server: whether this call opened a subscription method.
  pub(crate) is_subscription: bool,
  /// Server: whether `Event::Opened` has already been handed out by `poll`.
  pub(crate) opened_given: bool,
  /// Client: whether a frame of an item of the answer has come, so that a handler had begun.
  pub(crate) has_answer: bool,
  /// Whether this call stands in `Turns`: it has an item, and room of its own for a frame of it.
  pub(crate) has_in_turns: bool,
  /// Whether it counts among the calls that are ready.
  is_ready: bool,
  /// The program was told `Full`, since of this call alone so much waits.
  wants_again: bool,

  /// Remaining send room of this call (from peer's `HELLO` + incoming `ROOM`).
  pub(crate) send_room: u32,
  /// The room of this call towards this side (from our `HELLO`). It is closed as soon as the last
  /// frame of the peer has begun to come, or nothing of it is taken any more.
  pub(crate) window: Window,
  /// Call deadline, if any.
  pub(crate) deadline: Option<P::Instant>,
  /// When the last frame of an item went, or when the item in front was given. `None`: none is there,
  /// or there was room for it then.
  pub(crate) waits_since: Option<P::Instant>,

  /// Server: kept `OPEN` head until `begin`, `give`, or `Over`.
  pub(crate) kept_head: Option<Octets<P>>,

  /// Owed small frames of this call.
  pub(crate) owes_open: Option<Octets<P>>,
  pub(crate) owes_stop: Option<Code>,
  pub(crate) owes_end: bool,
  pub(crate) owes_fail: Option<OwedFail>,

  /// Pending events bitmask and associated codes.
  pub(crate) events: u8,
  pub(crate) enough_code: Option<Code>,
  pub(crate) stopped_code: Option<Code>,

  in_small: Link,
  in_events: Link,
  in_untimed: Link,
  in_again: Link,

  pub(crate) line: Line<P>,
  pub(crate) out: OutQueue<P>,
}

impl<P: Parts> Slot<P> {
  /// How many octets of the peer this call keeps in memory: its items, and its head.
  fn kept(&self) -> usize {
    let head = self
      .kept_head
      .as_ref()
      .map_or(0, |head| head.as_ref().len());
    self.line.octets().saturating_add(head)
  }

  const fn link(&self, row: Row) -> &Link {
    match row {
      Row::Small => &self.in_small,
      Row::Events => &self.in_events,
      Row::Untimed => &self.in_untimed,
      Row::Again => &self.in_again,
    }
  }

  const fn link_mut(&mut self, row: Row) -> &mut Link {
    match row {
      Row::Small => &mut self.in_small,
      Row::Events => &mut self.in_events,
      Row::Untimed => &mut self.in_untimed,
      Row::Again => &mut self.in_again,
    }
  }

  pub(crate) const fn owes_any(&self) -> bool {
    self.owes_open.is_some()
      || self.window.is_due()
      || self.owes_stop.is_some()
      || self.owes_end
      || self.owes_fail.is_some()
  }

  /// What the next frame of an item costs at least, when this call has one and room of its own for it.
  pub(crate) fn need(&self) -> Option<u32> {
    self.out.need().filter(|need| *need <= self.send_room)
  }

  /// Since when this call has an item of which nothing could go for want of room, where it has no time
  /// of its own. `short_since`: since when the connection has no room for any.
  pub(crate) fn starves_since(&self, short_since: Option<P::Instant>) -> Option<P::Instant> {
    if self.deadline.is_some()
      || self.out.is_empty()
      || self.owes_open.is_some()
      || self.in_untimed.is_in
    {
      return None;
    }
    if self.need().is_none() {
      return self.waits_since;
    }
    short_since.map(|short| self.waits_since.map_or(short, |since| since.max(short)))
  }

  /// Whether such a frame can go as soon as the connection has room: nothing of this call has to go in
  /// front of it.
  fn can_go(&self) -> bool {
    self.has_in_turns && self.owes_open.is_none() && self.need().is_some()
  }

  /// Drops all owed small-frame payloads, returning any owned buffer.
  pub(crate) fn clear_owed(&mut self, own: &mut Own<P>) {
    self.owes_open = None;
    self.owes_stop = None;
    self.owes_end = false;
    if let Some(fail) = self.owes_fail.take() {
      fail.release(own);
    }
  }
}

/// Entry in the slot array: occupied or part of the intrusive free list.
///
/// Kept inline in the slot `Vec` rather than boxed so freeing and reusing a place needs zero heap
/// allocations and every octet stays accounted for by `CallTable`.
#[allow(clippy::large_enum_variant)]
enum SlotEntry<P: Parts> {
  Free { next_free: u32 },
  Used(Slot<P>),
}

/// Arguments for inserting a new call into [`CallTable`].
pub(crate) struct NewSlot<P: Parts> {
  pub(crate) number: Number,
  pub(crate) state: CallState,
  pub(crate) send_closed: bool,
  pub(crate) open_sent: bool,
  pub(crate) is_subscription: bool,
  pub(crate) send_room: u32,
  pub(crate) recv_room: u32,
  pub(crate) deadline: Option<P::Instant>,
  pub(crate) kept_head: Option<Octets<P>>,
  pub(crate) owes_open: Option<Octets<P>>,
}

/// Table of open calls with sorted number lookup and intrusive small-frame and event lists.
pub(crate) struct CallTable<P: Parts> {
  slots: Vec<SlotEntry<P>>,
  slots_asked: usize,
  /// The calls in the order of their numbers, in which they come, with room for two rows for each
  /// place. The row of one that has gone stays until half of all rows are such, so that the end of a
  /// call moves no other one.
  by_number: Table<(Number, u32)>,
  /// How many calls can write a frame of an item as soon as the connection has room for one.
  ready_count: usize,
  /// How many octets of the peer all calls keep together.
  octets: usize,
  /// What the queues of all calls count together.
  waiting: u64,
  /// So much may wait of one call, and so much of all, before the program is told `Full`.
  most_of_one: u64,
  most_of_all: u64,
  free_head: u32,
  active_count: usize,
  open_count: usize,
  running_handlers: usize,
  small: Ends,
  events: Ends,
  untimed: Ends,
  again: Ends,
}

impl<P: Parts> CallTable<P> {
  pub(crate) fn new(limits: &Limits) -> Self {
    Self {
      slots: Vec::new(),
      slots_asked: 0,
      by_number: Table::new(),
      ready_count: 0,
      octets: 0,
      waiting: 0,
      most_of_one: u64::from(limits.given),
      most_of_all: u64::from(limits.given_of_all),
      free_head: NONE,
      active_count: 0,
      open_count: 0,
      running_handlers: 0,
      small: Ends::EMPTY,
      events: Ends::EMPTY,
      untimed: Ends::EMPTY,
      again: Ends::EMPTY,
    }
  }

  pub(crate) const fn active_count(&self) -> usize {
    self.active_count
  }

  pub(crate) const fn open_count(&self) -> usize {
    self.open_count
  }

  pub(crate) const fn running_handlers(&self) -> usize {
    self.running_handlers
  }

  /// How many octets of the peer all calls keep in memory.
  pub(crate) const fn octets(&self) -> usize {
    self.octets
  }

  /// So many of the octets that are out are the storage of this table. It stays when calls have gone,
  /// and the next ones lie in it.
  pub(crate) const fn kept(&self) -> usize {
    self.slots_asked.saturating_add(self.by_number.asked())
  }

  /// Finds the slot index of an active call by wire number.
  pub(crate) fn find_number(&self, number: Number) -> Option<usize> {
    let position = self.by_number.place_of(&number, |&(number, _)| number)?;
    self.at_position(position)
  }

  /// Validates a user [`Call`] handle and returns its slot index if still live.
  pub(crate) fn resolve(&self, call: Call) -> Option<usize> {
    let idx = call.place() as usize;
    match self.slots.get(idx)? {
      SlotEntry::Used(slot) if slot.number == call.number() => Some(idx),
      _ => None,
    }
  }

  pub(crate) fn slot(&self, idx: usize) -> Option<&Slot<P>> {
    match self.slots.get(idx)? {
      SlotEntry::Used(slot) => Some(slot),
      SlotEntry::Free { .. } => None,
    }
  }

  pub(crate) fn slot_mut(&mut self, idx: usize) -> Option<&mut Slot<P>> {
    match self.slots.get_mut(idx)? {
      SlotEntry::Used(slot) => Some(slot),
      SlotEntry::Free { .. } => None,
    }
  }

  /// Every change of what a call keeps of the peer goes through here: the sum of all calls changes
  /// together with the part that this one has in it.
  pub(crate) fn change_kept<T>(
    &mut self,
    idx: usize,
    how: impl FnOnce(&mut Slot<P>) -> T,
  ) -> Option<T> {
    let slot = self.slot_mut(idx)?;
    let had = slot.kept();
    let done = how(slot);
    let has = slot.kept();
    self.octets = self.octets.saturating_sub(had).saturating_add(has);
    Some(done)
  }

  /// Every change of what a call has in its queue goes through here, in the same way. Whoever waits for
  /// less is told.
  pub(crate) fn change_waiting<T>(
    &mut self,
    idx: usize,
    how: impl FnOnce(&mut Slot<P>) -> T,
  ) -> Option<T> {
    let slot = self.slot_mut(idx)?;
    let had = slot.out.waiting();
    let done = how(slot);
    let has = slot.out.waiting();
    self.waiting = self.waiting.saturating_sub(had).saturating_add(has);
    if has < had {
      self.tell_again(idx);
    }
    Some(done)
  }

  pub(crate) fn call_at(&self, idx: usize) -> Option<Call> {
    let slot = self.slot(idx)?;
    u32::try_from(idx)
      .ok()
      .map(|place| Call::new(slot.number, place))
  }

  // ---- the order of the numbers

  /// Every call that is there stands at one position below this one. Going over all of them, a call
  /// may be freed when its turn has come, and none is added.
  pub(crate) fn positions(&self) -> usize {
    self.by_number.len()
  }

  /// The place of the call at this position, if it has not gone.
  pub(crate) fn at_position(&self, position: usize) -> Option<usize> {
    let &(number, idx) = self.by_number.get(position)?;
    is_here(&self.slots, number, idx).then_some(idx as usize)
  }

  /// The position of the first call above `number`.
  pub(crate) fn position_above(&self, number: Number) -> usize {
    self.by_number.in_front(|&(had, _)| had <= number)
  }

  /// Takes the rows of the calls that have gone out of the order, if they are half of all. So every
  /// call pays for its own row alone.
  pub(crate) fn mend_order(&mut self) {
    let gone = self.by_number.len().saturating_sub(self.active_count);
    if gone > 0 && gone >= self.active_count {
      let slots = &self.slots;
      self
        .by_number
        .retain(|&(number, idx)| is_here(slots, number, idx));
    }
  }

  /// Makes room for one more call, up to `most`, without inserting it yet.
  ///
  /// No memory is asked for while a place is free. So a connection that is refused more can still have
  /// as many calls as it once had.
  pub(crate) fn reserve_one(&mut self, own: &mut Own<P>, most: usize) -> Result<(), NoMemory> {
    if self.active_count >= most {
      return Err(NoMemory);
    }
    if self.free_head == NONE {
      own.grow_vec(&mut self.slots, &mut self.slots_asked, most)?;
      own.reserve(&mut self.by_number, self.slots.capacity().saturating_mul(2))?;
    }

    // There are two rows for each place, and one place is free. So when all rows are taken, more than
    // half of them are of calls that have gone.
    if self.by_number.len() >= self.by_number.room() {
      self.mend_order();
    }
    Ok(())
  }

  /// Inserts a new call, whose number is above that of every other one.
  ///
  /// Caller must have called [`reserve_one`](Self::reserve_one) first, or call `insert` directly
  /// which reserves first.
  pub(crate) fn insert(
    &mut self,
    own: &mut Own<P>,
    most: usize,
    new: NewSlot<P>,
  ) -> Result<(usize, Call), NoMemory> {
    self.reserve_one(own, most)?;
    let number = new.number;
    let is_open = !new.state.is_over();
    let has_open_frame = new.owes_open.is_some();

    let slot = Slot {
      number,
      state: new.state,
      send_closed: new.send_closed,
      open_sent: new.open_sent,
      stopped_by_program: false,
      request_done: false,
      has_begun: false,
      handler_runs: false,
      over_called: false,
      is_subscription: new.is_subscription,
      opened_given: false,
      has_answer: false,
      has_in_turns: false,
      is_ready: false,
      wants_again: false,
      send_room: new.send_room,
      window: Window::new(new.recv_room),
      deadline: new.deadline,
      waits_since: None,
      kept_head: new.kept_head,
      owes_open: new.owes_open,
      owes_stop: None,
      owes_end: false,
      owes_fail: None,
      events: 0,
      enough_code: None,
      stopped_code: None,
      in_small: Link::OUT,
      in_events: Link::OUT,
      in_untimed: Link::OUT,
      in_again: Link::OUT,
      line: Line::new(),
      out: OutQueue::new(),
    };

    let keeps = slot.kept();
    let idx = if self.free_head != NONE {
      let idx = self.free_head as usize;
      if let Some(SlotEntry::Free { next_free }) = self.slots.get(idx) {
        self.free_head = *next_free;
      }
      if let Some(entry) = self.slots.get_mut(idx) {
        *entry = SlotEntry::Used(slot);
      }
      idx
    } else {
      let idx = self.slots.len();
      self.slots.push(SlotEntry::Used(slot));
      idx
    };

    let idx_u32 = u32::try_from(idx).unwrap_or(NONE);
    self.by_number.push((number, idx_u32));

    self.octets = self.octets.saturating_add(keeps);
    self.active_count = self.active_count.saturating_add(1);
    if is_open {
      self.open_count = self.open_count.saturating_add(1);
    }
    if has_open_frame {
      self.enter(Row::Small, idx);
    }
    Ok((idx, Call::new(number, idx_u32)))
  }

  /// Moves a slot's state and updates `open_count`. Where nothing of the peer is taken any more, the
  /// room of the call ends.
  pub(crate) fn set_state(&mut self, idx: usize, next: CallState) {
    let Some(slot) = self.slot_mut(idx) else {
      return;
    };
    let was_open = !slot.state.is_over();
    let now_open = !next.is_over();
    slot.state = next;
    if was_open && !now_open {
      self.open_count = self.open_count.saturating_sub(1);
    } else if !was_open && now_open {
      self.open_count = self.open_count.saturating_add(1);
    }
    if !next.hears() {
      self.close_window(idx);
    }
  }

  /// The peer needs no more room for this call. A `ROOM` that waits has no use.
  pub(crate) fn close_window(&mut self, idx: usize) {
    if let Some(slot) = self.slot_mut(idx) {
      let was_due = slot.window.is_due();
      slot.window.close();
      if was_due {
        self.sync_small(idx);
      }
    }
  }

  /// What frames of this call have cost is free again.
  pub(crate) fn give_room_back(&mut self, idx: usize, cost: u32) {
    if cost > 0
      && self
        .slot_mut(idx)
        .is_some_and(|slot| slot.window.back(cost))
    {
      self.sync_small(idx);
    }
  }

  /// Sets `handler_runs` on a slot and updates `running_handlers`.
  pub(crate) fn set_handler_runs(&mut self, idx: usize, runs: bool) {
    let Some(slot) = self.slot_mut(idx) else {
      return;
    };
    if slot.handler_runs == runs {
      return;
    }
    slot.handler_runs = runs;
    if runs {
      self.running_handlers = self.running_handlers.saturating_add(1);
    } else {
      self.running_handlers = self.running_handlers.saturating_sub(1);
    }
  }

  // ---- the calls that are ready to write a frame of an item

  pub(crate) const fn has_ready(&self) -> bool {
    self.ready_count > 0
  }

  /// Whether this call can write a frame of an item, where the connection has room for any.
  pub(crate) fn can_send(&self, idx: usize) -> bool {
    self.slot(idx).is_some_and(Slot::can_go)
  }

  /// Counts a call among those that are ready, or no more. It is called behind every change of its
  /// queue, of its room, and of what has to go in front.
  pub(crate) fn sync_ready(&mut self, idx: usize) {
    let Some(slot) = self.slot_mut(idx) else {
      return;
    };
    let was_ready = slot.is_ready;
    slot.is_ready = slot.can_go();
    match (was_ready, slot.is_ready) {
      (false, true) => self.ready_count = self.ready_count.saturating_add(1),
      (true, false) => self.ready_count = self.ready_count.saturating_sub(1),
      _ => {}
    }
  }

  // ---- the rows

  const fn ends(&self, row: Row) -> &Ends {
    match row {
      Row::Small => &self.small,
      Row::Events => &self.events,
      Row::Untimed => &self.untimed,
      Row::Again => &self.again,
    }
  }

  const fn ends_mut(&mut self, row: Row) -> &mut Ends {
    match row {
      Row::Small => &mut self.small,
      Row::Events => &mut self.events,
      Row::Untimed => &mut self.untimed,
      Row::Again => &mut self.again,
    }
  }

  const fn first_in(&self, row: Row) -> Option<usize> {
    let head = self.ends(row).head;
    if head == NONE {
      None
    } else {
      Some(head as usize)
    }
  }

  /// A call stands at the end of a row from here on, unless it stands there already.
  fn enter(&mut self, row: Row, idx: usize) {
    let Ok(place) = u32::try_from(idx) else {
      return;
    };
    let tail = self.ends(row).tail;
    let Some(link) = self.slot_mut(idx).map(|slot| slot.link_mut(row)) else {
      return;
    };
    if link.is_in {
      return;
    }
    *link = Link {
      prev: tail,
      next: NONE,
      is_in: true,
    };
    if tail == NONE {
      self.ends_mut(row).head = place;
    } else if let Some(prev) = self.slot_mut(tail as usize) {
      prev.link_mut(row).next = place;
    }
    self.ends_mut(row).tail = place;
  }

  /// It stands there no more, wherever it stood.
  #[inline]
  fn leave(&mut self, row: Row, idx: usize) {
    if self.slot(idx).is_some_and(|slot| slot.link(row).is_in) {
      self.unlink(row, idx);
    }
  }

  fn unlink(&mut self, row: Row, idx: usize) {
    let Some(slot) = self.slot_mut(idx) else {
      return;
    };
    let Link { prev, next, .. } = *slot.link(row);
    *slot.link_mut(row) = Link::OUT;
    if prev == NONE {
      self.ends_mut(row).head = next;
    } else if let Some(prev) = self.slot_mut(prev as usize) {
      prev.link_mut(row).next = next;
    }
    if next == NONE {
      self.ends_mut(row).tail = prev;
    } else if let Some(next) = self.slot_mut(next as usize) {
      next.link_mut(row).prev = prev;
    }
  }

  // ---- small frames

  pub(crate) const fn first_small(&self) -> Option<usize> {
    self.first_in(Row::Small)
  }

  /// A call stands in the row of those that owe a small frame when it owes one, and only then.
  pub(crate) fn sync_small(&mut self, idx: usize) {
    let owes = self.slot(idx).is_some_and(Slot::owes_any);
    if owes {
      self.enter(Row::Small, idx);
    } else {
      self.leave(Row::Small, idx);
    }
  }

  // ---- who waits for room

  /// The item in front waits from a moment on that is not known yet.
  pub(crate) fn waits_untimed(&mut self, idx: usize) {
    self.enter(Row::Untimed, idx);
  }

  /// What is left of the items waits from `now` on.
  pub(crate) fn waits_from(&mut self, idx: usize, now: P::Instant) {
    if let Some(slot) = self.slot_mut(idx) {
      slot.waits_since = (!slot.out.is_empty()).then_some(now);
      self.leave(Row::Untimed, idx);
    }
  }

  pub(crate) const fn first_untimed(&self) -> Option<usize> {
    self.first_in(Row::Untimed)
  }

  // ---- who was told `Full`

  #[cfg(test)]
  pub(crate) const fn waiting(&self) -> u64 {
    self.waiting
  }

  /// Whether so much of all calls waits that nothing more is taken.
  pub(crate) const fn is_full(&self) -> bool {
    self.waiting >= self.most_of_all
  }

  /// Whether no item is taken now for this call. Its program is told then when one is.
  pub(crate) fn is_full_for(&mut self, idx: usize) -> bool {
    let (is_full, most) = (self.is_full(), self.most_of_one);
    let Some(slot) = self.slot_mut(idx) else {
      return false;
    };
    let is_full_alone = slot.out.waiting() >= most;
    if !is_full_alone && !is_full {
      return false;
    }
    self.forget_again(idx);
    self.wants_again(idx, is_full_alone);
    true
  }

  fn wants_again(&mut self, idx: usize, alone: bool) {
    if alone {
      if let Some(slot) = self.slot_mut(idx) {
        slot.wants_again = true;
      }
    } else {
      self.enter(Row::Again, idx);
    }
  }

  /// Less waits of this call than before, and less of all: everybody is told who waited for that.
  fn tell_again(&mut self, idx: usize) {
    let most = self.most_of_one;
    if let Some(slot) = self.slot_mut(idx)
      && slot.wants_again
      && slot.out.waiting() < most
    {
      slot.wants_again = false;
      self.enter(Row::Again, idx);
    }
    while !self.is_full()
      && let Some(idx) = self.first_in(Row::Again)
    {
      self.leave(Row::Again, idx);
      self.raise_event(idx, EVT_AGAIN);
    }
  }

  /// Its program does not wait any more: it has given an item, or nothing more will go.
  pub(crate) fn forget_again(&mut self, idx: usize) {
    if let Some(slot) = self.slot_mut(idx) {
      slot.wants_again = false;
      let is_told = slot.events & EVT_AGAIN != 0;
      self.leave(Row::Again, idx);
      if is_told {
        self.withdraw_event(idx, EVT_AGAIN);
      }
    }
  }

  // ---- events

  pub(crate) fn raise_event(&mut self, idx: usize, bit: u8) {
    let Some(slot) = self.slot_mut(idx) else {
      return;
    };
    if slot.over_called {
      return;
    }
    slot.events |= bit;
    self.enter(Row::Events, idx);
  }

  /// Takes back an event that was not given out. Says whether it was there.
  pub(crate) fn withdraw_event(&mut self, idx: usize, bit: u8) -> bool {
    let Some(slot) = self.slot_mut(idx) else {
      return false;
    };
    let was_there = slot.events & bit != 0;
    slot.events &= !bit;
    if slot.events == 0 {
      self.leave(Row::Events, idx);
    }
    was_there
  }

  pub(crate) fn clear_events(&mut self, idx: usize) {
    if let Some(slot) = self.slot_mut(idx) {
      slot.events = 0;
      slot.enough_code = None;
      slot.stopped_code = None;
    }
    self.leave(Row::Events, idx);
  }

  /// Pops the next call event in FIFO-call, fixed-bit order, returning `(slot_idx, Event)`.
  pub(crate) fn poll_event(&mut self) -> Option<(usize, Event)> {
    while let Some(idx) = self.first_in(Row::Events) {
      let Some(call) = self.call_at(idx) else {
        self.leave(Row::Events, idx);
        continue;
      };
      let (event, empty) = {
        let Some(slot) = self.slot_mut(idx) else {
          self.leave(Row::Events, idx);
          continue;
        };
        let event = if slot.events & EVT_OPENED != 0 {
          slot.events &= !EVT_OPENED;
          slot.opened_given = true;
          Some(Event::Opened(call))
        } else if slot.events & EVT_SOMETHING != 0 {
          slot.events &= !EVT_SOMETHING;
          Some(Event::Something(call))
        } else if slot.events & EVT_AGAIN != 0 {
          slot.events &= !EVT_AGAIN;
          Some(Event::Again(call))
        } else if slot.events & EVT_ENOUGH != 0 {
          slot.events &= !EVT_ENOUGH;
          let code = slot.enough_code.take().unwrap_or(Code::DONE);
          Some(Event::Enough(call, code))
        } else if slot.events & EVT_STOPPED != 0 {
          slot.events &= !EVT_STOPPED;
          let code = slot.stopped_code.take().unwrap_or(Code::CUT);
          Some(Event::Stopped(call, code))
        } else {
          None
        };
        (event, slot.events == 0)
      };
      if empty {
        self.leave(Row::Events, idx);
      }
      if let Some(event) = event {
        return Some((idx, event));
      }
    }
    None
  }

  // ---- freeing a place

  /// Removes a slot from every list, releases its owned tables/buffers, and returns it to the free
  /// list. This is the single place where a call place is freed.
  pub(crate) fn free_slot(&mut self, idx: usize, own: &mut Own<P>) -> bool {
    let Some(call) = self.call_at(idx) else {
      return false;
    };
    self.leave(Row::Small, idx);
    self.leave(Row::Events, idx);
    self.leave(Row::Untimed, idx);
    self.forget_again(idx);

    if let Some(slot) = self.slot_mut(idx)
      && core::mem::take(&mut slot.has_in_turns)
    {
      own.turns().leave(crate::Sender::Call(call));
    }
    self.sync_ready(idx);
    self.change_kept(idx, |slot| {
      slot.clear_owed(own);
      slot.kept_head = None;
      slot.line.clear_all(own);
    });
    self.change_waiting(idx, |slot| slot.out.clear_all(own));

    let (was_open, was_running) = self.slot(idx).map_or((false, false), |slot| {
      (!slot.state.is_over(), slot.handler_runs)
    });
    if was_open {
      self.open_count = self.open_count.saturating_sub(1);
    }
    if was_running {
      self.running_handlers = self.running_handlers.saturating_sub(1);
    }

    if let Some(entry) = self.slots.get_mut(idx) {
      *entry = SlotEntry::Free {
        next_free: self.free_head,
      };
      if let Ok(idx_u32) = u32::try_from(idx) {
        self.free_head = idx_u32;
      }
    }
    self.active_count = self.active_count.saturating_sub(1);

    // Nothing stays behind the last call: a number that was given to none in the end is given again.
    let slots = &self.slots;
    self
      .by_number
      .trim(|&(number, idx)| !is_here(slots, number, idx));
    true
  }

  #[cfg(any(feature = "simulation", test))]
  pub(crate) fn asked(&self) -> usize {
    let mut sum = self.kept();
    for entry in &self.slots {
      if let SlotEntry::Used(slot) = entry {
        sum = sum
          .saturating_add(slot.line.asked())
          .saturating_add(slot.out.asked())
          .saturating_add(slot.owes_fail.as_ref().map_or(0, OwedFail::asked));
      }
    }
    sum
  }

  #[cfg(any(feature = "simulation", test))]
  pub(crate) fn check(
    &self,
    is_server: bool,
    limit_calls: usize,
  ) -> Result<(), crate::connection::Broken> {
    let mut used = 0usize;
    let mut open = 0usize;
    let mut running = 0usize;
    let mut small_marked = 0usize;
    let mut event_marked = 0usize;
    let mut ready_marked = 0usize;
    let mut untimed_marked = 0usize;
    let mut again_marked = 0usize;
    let mut waiting = 0u64;
    let mut octets = 0usize;

    for (idx, entry) in self.slots.iter().enumerate() {
      let SlotEntry::Used(slot) = entry else {
        continue;
      };
      used = used.saturating_add(1);
      if !slot.state.is_over() {
        open = open.saturating_add(1);
      }
      if slot.handler_runs {
        running = running.saturating_add(1);
      }
      if slot.in_small.is_in {
        small_marked = small_marked.saturating_add(1);
      }
      if slot.in_events.is_in {
        event_marked = event_marked.saturating_add(1);
      }
      untimed_marked = untimed_marked.saturating_add(usize::from(slot.in_untimed.is_in));
      if slot.in_untimed.is_in && slot.out.is_empty() {
        return Err(crate::connection::Broken::new(
          "nobody waits for room who has no item",
        ));
      }
      again_marked = again_marked.saturating_add(usize::from(slot.in_again.is_in));
      waiting = waiting.saturating_add(slot.out.waiting());
      octets = octets.saturating_add(slot.kept());
      let waits = slot.wants_again || slot.in_again.is_in;
      if waits && (slot.send_closed || slot.events & EVT_AGAIN != 0) {
        return Err(crate::connection::Broken::new(
          "nobody waits to give who has given all, or who was told that he may",
        ));
      }
      if slot.wants_again && slot.out.waiting() < self.most_of_one
        || slot.in_again.is_in && !self.is_full()
      {
        return Err(crate::connection::Broken::new(
          "nobody waits to give where an item would be taken",
        ));
      }
      if slot.in_small.is_in != slot.owes_any() {
        return Err(crate::connection::Broken::new(
          "every call in the small-frame row owes a small frame, and vice versa",
        ));
      }
      if slot.in_events.is_in != (slot.events != 0) {
        return Err(crate::connection::Broken::new(
          "every call in the event row has an event, and vice versa",
        ));
      }
      if slot.has_in_turns != slot.need().is_some() {
        return Err(crate::connection::Broken::new(
          "every call in Turns has an item and room of its own for it, and vice versa",
        ));
      }
      if slot.is_ready != slot.can_go() {
        return Err(crate::connection::Broken::new(
          "every call that can write an item counts as ready, and no other",
        ));
      }
      ready_marked = ready_marked.saturating_add(usize::from(slot.is_ready));
      if slot.state.is_over()
        && (slot.kept_head.is_some()
          || !slot.out.is_completely_empty()
          || slot.has_in_turns
          || slot.line.is_growing())
      {
        return Err(crate::connection::Broken::new(
          "a call that is over keeps no head, no outgoing queue, and no growing item",
        ));
      }
      if !is_server && slot.handler_runs {
        return Err(crate::connection::Broken::new(
          "a client has no running handlers",
        ));
      }
      if slot.over_called && slot.events != 0 {
        return Err(crate::connection::Broken::new(
          "behind over no event waits for a call",
        ));
      }
      let is_closed = slot.window.is_closed();
      if !is_closed && !slot.window.adds_up(slot.line.held()) {
        return Err(crate::connection::Broken::new(
          "the room of a call that is counted is the room that is held",
        ));
      }
      let hears = slot.state.hears() && !slot.over_called;
      // Of the last frame the head is there, and not yet all.
      let is_last = is_closed && slot.line.is_growing();
      if hears == is_closed && !is_last {
        return Err(crate::connection::Broken::new(
          "a call has room as long as items of it are taken, and no longer",
        ));
      }
      slot.line.check()?;
      slot.out.check()?;
      let can_free = if is_server {
        slot.state.is_over() && !slot.owes_any() && slot.events == 0 && !slot.handler_runs
      } else {
        slot.state.is_over()
          && !slot.owes_any()
          && (slot.line.end_taken() || slot.stopped_by_program)
      };
      if can_free {
        return Err(crate::connection::Broken::new(
          "a call whose place can be free has already been freed",
        ));
      }
      if self.find_number(slot.number) != Some(idx) {
        return Err(crate::connection::Broken::new(
          "every occupied slot stands in the sorted number index",
        ));
      }
    }

    if used != self.active_count {
      return Err(crate::connection::Broken::new(
        "active_count matches occupied slots",
      ));
    }
    if open != self.open_count {
      return Err(crate::connection::Broken::new(
        "open_count matches non-Over slots",
      ));
    }
    if running != self.running_handlers {
      return Err(crate::connection::Broken::new(
        "running_handlers matches begun slots awaiting over",
      ));
    }
    if self.active_count > limit_calls {
      return Err(crate::connection::Broken::new(
        "active calls never exceed the negotiated limit",
      ));
    }
    if self.by_number.room() < self.slots.len().saturating_mul(2) {
      return Err(crate::connection::Broken::new(
        "the number index has two rows for each place",
      ));
    }
    let numbers = || self.by_number.iter().map(|&(number, _)| number);
    if numbers().zip(numbers().skip(1)).any(|(a, b)| a >= b) {
      return Err(crate::connection::Broken::new(
        "the number index is strictly ascending",
      ));
    }
    if ready_marked != self.ready_count {
      return Err(crate::connection::Broken::new(
        "ready_count matches the calls that are ready",
      ));
    }

    if octets != self.octets {
      return Err(crate::connection::Broken::new(
        "what all calls keep together is what each of them keeps",
      ));
    }
    if waiting != self.waiting {
      return Err(crate::connection::Broken::new(
        "what all queues count together is what each of them counts",
      ));
    }
    self.check_row(Row::Untimed, untimed_marked)?;
    self.check_row(Row::Again, again_marked)?;
    self.check_row(Row::Small, small_marked)?;
    self.check_row(Row::Events, event_marked)
  }

  #[cfg(any(feature = "simulation", test))]
  fn check_row(&self, row: Row, expected: usize) -> Result<(), crate::connection::Broken> {
    let mut cur = self.ends(row).head;
    let mut prev = NONE;
    let mut count = 0usize;
    while cur != NONE {
      if count > expected {
        return Err(crate::connection::Broken::new("a row has no cycle"));
      }
      let Some(slot) = self.slot(cur as usize) else {
        return Err(crate::connection::Broken::new(
          "no row leads to a place that is free",
        ));
      };
      let link = slot.link(row);
      if !link.is_in || link.prev != prev {
        return Err(crate::connection::Broken::new(
          "the links of a row lead back as they lead on",
        ));
      }
      prev = cur;
      cur = link.next;
      count = count.saturating_add(1);
    }
    if prev != self.ends(row).tail || count != expected {
      return Err(crate::connection::Broken::new(
        "a row ends with its last call, and holds all that are marked",
      ));
    }
    Ok(())
  }

  #[cfg(any(feature = "simulation", test))]
  pub(crate) fn digest(
    &self,
    digest: &mut crate::connection::simulation::Digest,
    began: P::Instant,
  ) {
    digest.size(self.active_count);
    digest.size(self.open_count);
    digest.size(self.running_handlers);
    for slot in (0..self.positions()).filter_map(|at| self.slot(self.at_position(at)?)) {
      digest.number(slot.number.get());
      digest.number(match slot.state {
        CallState::Asker(Asker::Asking) => 0,
        CallState::Asker(Asker::Waiting) => 1,
        CallState::Asker(Asker::Over) => 2,
        CallState::Answerer(Answerer::Asked) => 3,
        CallState::Answerer(Answerer::Whole) => 4,
        CallState::Answerer(Answerer::Enough) => 5,
        CallState::Answerer(Answerer::Over) => 6,
      });
      digest.flag(slot.send_closed);
      digest.flag(slot.open_sent);
      digest.flag(slot.stopped_by_program);
      digest.flag(slot.request_done);
      digest.flag(slot.has_begun);
      digest.flag(slot.handler_runs);
      digest.flag(slot.over_called);
      digest.flag(slot.is_subscription);
      digest.flag(slot.opened_given);
      digest.flag(slot.has_answer);
      digest.flag(slot.has_in_turns);
      digest.flag(slot.wants_again);
      digest.number(u64::from(slot.send_room));
      slot.window.digest(digest);
      digest.moment(began, slot.deadline);
      digest.moment(began, slot.waits_since);
      digest.octets(slot.kept_head.as_ref().map_or(&[], AsRef::as_ref));
      digest.octets(slot.owes_open.as_ref().map_or(&[], AsRef::as_ref));
      digest.code(slot.owes_stop);
      digest.flag(slot.owes_end);
      digest.flag(slot.owes_fail.is_some());
      if let Some(fail) = &slot.owes_fail {
        fail.digest(digest);
      }
      digest.number(u64::from(slot.events));
      digest.code(slot.enough_code);
      digest.code(slot.stopped_code);
      slot.line.digest(digest);
      slot.out.digest(digest);
    }

    // By the numbers of the calls: which place one has depends on the machine.
    for row in [Row::Small, Row::Events, Row::Untimed, Row::Again] {
      let mut cur = self.first_in(row);
      while let Some(slot) = cur.and_then(|idx| self.slot(idx)) {
        digest.number(slot.number.get());
        let next = slot.link(row).next;
        cur = (next != NONE).then_some(next as usize);
      }
      digest.number(0);
    }
  }
}
