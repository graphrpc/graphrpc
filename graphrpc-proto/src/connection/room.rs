//! The room of both sides: what comes is counted and given back, and what the peer gives is used.

use crate::{
  Instant, Parts, Sender, Turns,
  call::Does,
  frame::{Kind, Number, Room},
  queue::NEED_OF_ANY,
  record::Code,
};

use super::{
  few::Few,
  life::{LEAST, Life},
  marks::Mark,
  writer::Frame,
};

/// A `ROOM` with so many octets, for a call or for the connection.
pub(super) fn room_frame(number: Number, octets: u32) -> Option<Frame> {
  let mut body = [0; Room::MAX_LEN];
  let len = Room::try_new(octets).ok()?.write(&mut body);
  let mut small = Few::new();
  small.push(body.get(..len)?);
  Frame::numbered(Kind::Room, number.raw(), small, 0)
}

impl<P: Parts> Life<P> {
  /// The head of a counted frame has come: of an item or an event, whatever becomes of it.
  ///
  /// Its octets are stored or dropped within the `input` that reads them, or its call ends. So what
  /// it costs of the room of the connection goes back at once, and no call waits for the program of
  /// another.
  pub(super) fn counts(&mut self, kind: Kind, length: u32) -> Result<(), Code> {
    let cost = self.window.spend(length)?;
    self.window.back(cost);
    if matches!(kind, Kind::ItemPiece | Kind::EventPiece) && length < LEAST {
      self.useless()?;
    }
    Ok(())
  }

  /// Whether so many octets more of the peer may be kept.
  pub(super) fn may_keep(&mut self, more: usize) -> bool {
    let sum = self.table.octets().checked_add(more);
    let may = sum.is_some_and(|sum| sum <= self.limits.memory as usize);
    if !may {
      self.marks.set(Mark::MemoryMost);
    }
    may
  }

  /// Whether a `ROOM` for the connection has to go. Whoever leaves and has no open call needs nothing
  /// more of the peer.
  pub(super) fn owes_room(&self) -> bool {
    self.window.is_due() && (!self.is_leaving() || self.table.open_count() > 0)
  }

  /// Finishes an incoming `ROOM` frame (connection-wide or for a call).
  pub(super) fn room_has_come(&mut self, number: Number, body: &[u8]) -> Result<(), Code> {
    let room = Room::read(body).map_err(|_| Code::PROTOCOL)?;
    let add = room.octets().get();
    if add < LEAST {
      self.useless()?;
    }
    if number.is_connection() {
      self.send_conn_room = self.send_conn_room.checked_add(add).ok_or(Code::PROTOCOL)?;
      if self.send_conn_room >= NEED_OF_ANY {
        self.short_since = None;
      }
      self.is_held = false;
      return Ok(());
    }
    let Some(idx) = self.table.find_number(number) else {
      return Ok(());
    };
    match self.step(idx, Kind::Room) {
      Some((_, Does::More)) => self.give_send_room(idx, add),
      Some((_, Does::Protocol)) => Err(Code::PROTOCOL),
      _ => Ok(()),
    }
  }

  /// The peer takes so many octets more of this call, which may now have its turn.
  fn give_send_room(&mut self, idx: usize, add: u32) -> Result<(), Code> {
    let call = self.table.call_at(idx);
    let (Some(slot), Some(call)) = (self.table.slot_mut(idx), call) else {
      return Ok(());
    };
    slot.send_room = slot.send_room.checked_add(add).ok_or(Code::PROTOCOL)?;
    if !slot.has_in_turns && slot.need().is_some() {
      if self.own.turns().enter(Sender::Call(call)).is_err() {
        self.end_call_item_no_memory(idx);
        return Ok(());
      }
      slot.has_in_turns = true;
    }
    self.is_held = false;
    self.table.sync_ready(idx);
    Ok(())
  }

  // ---- who waits for room, and for how long

  /// The first octet of a frame goes that costs so much of the room of the connection.
  pub(super) fn takes_conn_room(&mut self, cost: u32) {
    self.send_conn_room = self.send_conn_room.saturating_sub(cost);
    if self.send_conn_room < NEED_OF_ANY && self.short_since.is_none() {
      self.short_since = Some(self.now);
      // From here on every call that has an item may wait.
      self.looks_who_starves(self.now);
    }
  }

  /// A frame of this call has begun, or nothing stands in front of its first item any more: what is
  /// left of its items waits from now on.
  pub(super) fn waits_from_now(&mut self, idx: usize) {
    self.table.waits_from(idx, self.now);
    self.notes_if_starving(idx);
  }

  /// The program has said what time it is: that holds for all that has begun to wait since it did so
  /// last.
  pub(super) fn times_who_waits(&mut self, now: P::Instant) {
    while let Some(idx) = self.table.first_untimed() {
      self.table.waits_from(idx, now);
      self.notes_if_starving(idx);
    }
  }

  fn notes_if_starving(&mut self, idx: usize) {
    let slot = self.table.slot(idx);
    if let Some(since) = slot.and_then(|slot| slot.starves_since(self.short_since)) {
      self.looks_who_starves(since);
    }
  }

  fn looks_who_starves(&mut self, since: P::Instant) {
    if let Some(at) = since.checked_add_duration(self.limits.slow) {
      self.note_call_due(at);
    }
  }

  #[cfg(any(feature = "simulation", test))]
  pub(super) fn knows_who_starves(&self) -> bool {
    let places = (0..self.table.positions()).filter_map(|at| self.table.at_position(at));
    let mut open = places
      .filter_map(|idx| self.table.slot(idx))
      .filter(|slot| !slot.state.is_over());
    open.all(|slot| {
      let since = slot.starves_since(self.short_since);
      let at = since.and_then(|since| since.checked_add_duration(self.limits.slow));
      at.is_none_or(|at| self.call_due.is_some_and(|due| due <= at))
    })
  }
}
