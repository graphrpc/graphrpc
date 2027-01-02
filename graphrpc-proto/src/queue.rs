//! What one call still has to send: its items in their order, and how they end.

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
  Octets, Parts,
  frame::{Kind, MAX_BODY},
  memory::{Own, Table},
  table::{Back, OwedFail, Refused},
};

/// The least piece of a multi-frame item that a sender writes.
const LEAST_PIECE: usize = 1_024;

/// Counted overhead of every `ITEM_PIECE`, `ITEM`, and `ITEM_LAST` frame.
pub(crate) const FRAME_OVERHEAD: u32 = 32;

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
  pub(crate) fn need(&self) -> Option<u32> {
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
