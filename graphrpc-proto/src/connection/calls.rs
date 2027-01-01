//! Call lifecycle, incoming call frames, outgoing call frames, and call timers.

use core::time::Duration;

use crate::{
  Back, Call, Failed, Instant, NoMemory, Octets, Parts, Refused, Sender, Taken, Turns, When,
  call::{self, Answerer, Asker, Does},
  frame::{Header, Kind, MAX_BODY, Number, NumberOrder, Room, Side, Stop},
  line::LineEnd,
  memory::Buffer,
  record::{Code, Failure, Head, RecordError, Root, What, WriteError, read_end},
  table::{
    CallState, EVT_ENOUGH, EVT_OPENED, EVT_SOMETHING, EVT_STOPPED, FRAME_OVERHEAD, NewSlot, OutEnd,
    OwedFail, Slot, need_of,
  },
};

use super::{
  few::Few,
  life::{Judgement, LEAST, Life, ONE_WAY, STEP, Stage, WritingOctets, number_of},
  marks::Mark,
  owed::{Refusal, Why},
  reader::Body,
  writer::{Frame, SMALL},
};

/// How an incoming or local failure ends a call via the single [`Life::end_call`] function.
pub(super) enum EndCall<P: Parts> {
  /// Server: program failed the call (`Now`), no `Stopped` event.
  ServerProgramFail(OwedFail),
  /// Server: machine ended the call (time, away, too-long, memory), owes `FAIL` and emits `Stopped`.
  ServerFail { code: Code },
  /// Server: caller sent `STOP` or connection ended (`CUT`), owes nothing and emits `Stopped`.
  ServerCut { code: Code },
  /// Client: `FAIL` arrived from server or local failure (`TIME`, `EXHAUSTED`, `TOO_LONG`, `CUT`, `AWAY`).
  ClientFail {
    failed: Failed<P>,
    owes_stop: Option<Code>,
  },
  /// Client: program called `stop`.
  ClientStop { code: Code },
}

impl<P: Parts> EndCall<P> {
  /// The machine itself ends a call: both programs hear why.
  const fn of_machine(side: Side, code: Code) -> Self {
    match side {
      Side::Server => Self::ServerFail { code },
      Side::Client => Self::ClientFail {
        failed: Failed::local(code, false, false),
        owes_stop: Some(code),
      },
    }
  }
}

/// What is left of a room when a frame of an item has come whose body has so many octets.
fn left_behind(room: u32, length: u32) -> Result<u32, Code> {
  let cost = length.checked_add(FRAME_OVERHEAD);
  cost
    .and_then(|cost| room.checked_sub(cost))
    .ok_or(Code::PROTOCOL)
}

impl<P: Parts> Life<P> {
  // ---- the two central functions: ending a call and freeing its place

  /// Ends the send half of `idx`: drops its outgoing queue, leaves `Turns`, and clears `END`.
  pub(super) fn end_send_half(&mut self, idx: usize) {
    if let Some(slot) = self.table.slot_mut(idx) {
      slot.send_closed = true;
      slot.out.clear_all(&mut self.own);
      slot.owes_end = false;
    }
    self.leave_turns(idx);
    self.table.sync_small(idx);
  }

  /// This call has no item to send any more, or no room of its own for it.
  fn leave_turns(&mut self, idx: usize) {
    if let Some(call) = self.table.call_at(idx)
      && let Some(slot) = self.table.slot_mut(idx)
      && core::mem::take(&mut slot.has_in_turns)
    {
      self.own.turns().leave(Sender::Call(call));
    }
    self.table.sync_ready(idx);
  }

  /// Ends the receive half of `idx`: drops any growing item, and when `drop_whole` is true also
  /// drops whole items waiting for `take`.
  pub(super) fn end_recv_half(&mut self, idx: usize, drop_whole: bool) {
    if let Some(slot) = self.table.slot_mut(idx) {
      if drop_whole {
        slot.line.clear_all(&mut self.own);
      } else {
        slot.line.drop_growing();
      }
    }
    if drop_whole {
      self.table.withdraw_event(idx, EVT_SOMETHING);
    }
  }

  /// The single function through which every full end of a call passes.
  pub(super) fn end_call(&mut self, idx: usize, how: EndCall<P>) {
    let was_asked = matches!(
      self.table.slot(idx).map(|s| s.state),
      Some(CallState::Answerer(Answerer::Asked))
    );
    let over = match self.side {
      Side::Client => CallState::Asker(Asker::Over),
      Side::Server => CallState::Answerer(Answerer::Over),
    };
    self.table.set_state(idx, over);
    self.end_send_half(idx);

    match how {
      EndCall::ServerProgramFail(fail) => {
        let code = fail.code();
        if let Some(slot) = self.table.slot_mut(idx) {
          slot.clear_owed(&mut self.own);
          slot.owes_fail = Some(fail);
        }
        self.end_request(idx, code, was_asked);
        self.table.sync_small(idx);
      }

      EndCall::ServerFail { code } => {
        let (has_begun, opened_given, had_opened_bit) = match self.table.slot(idx) {
          Some(slot) => (
            slot.has_begun,
            slot.opened_given,
            slot.events & EVT_OPENED != 0,
          ),
          None => return,
        };
        let fail = OwedFail::Bare {
          code,
          not_begun: !has_begun,
          after: self.after_of(code),
        };
        if let Some(slot) = self.table.slot_mut(idx) {
          slot.kept_head = None;
          slot.line.drop_growing();
          slot.clear_owed(&mut self.own);
          slot.owes_fail = Some(fail);
        }
        self.table.sync_small(idx);
        self.notify_server_stopped(idx, code, opened_given, had_opened_bit, was_asked);
      }

      EndCall::ServerCut { code } => {
        let (opened_given, had_opened_bit) = match self.table.slot(idx) {
          Some(slot) => (slot.opened_given, slot.events & EVT_OPENED != 0),
          None => return,
        };
        if let Some(slot) = self.table.slot_mut(idx) {
          slot.kept_head = None;
          slot.line.drop_growing();
          slot.clear_owed(&mut self.own);
        }
        self.table.sync_small(idx);
        self.notify_server_stopped(idx, code, opened_given, had_opened_bit, was_asked);
      }

      EndCall::ClientFail { failed, owes_stop } => {
        let mut raise_something = false;
        if let Some(slot) = self.table.slot_mut(idx) {
          slot.kept_head = None;
          let open_sent = slot.open_sent;
          slot.clear_owed(&mut self.own);
          if let Some(code) = owes_stop
            && open_sent
          {
            slot.owes_stop = Some(code);
          }
          if slot.line.set_end(LineEnd::Failed(failed)) {
            raise_something = true;
          }
        }
        self.table.sync_small(idx);
        if raise_something {
          self.table.raise_event(idx, EVT_SOMETHING);
        }
      }

      EndCall::ClientStop { code } => {
        if let Some(slot) = self.table.slot_mut(idx) {
          slot.stopped_by_program = true;
          slot.kept_head = None;
          slot.line.clear_all(&mut self.own);
          let open_sent = slot.open_sent;
          slot.clear_owed(&mut self.own);
          if open_sent {
            slot.owes_stop = Some(code);
          }
        }
        self.table.clear_events(idx);
        self.table.sync_small(idx);
      }
    }

    self.try_free_place(idx);
  }

  /// The answer of a server has its end, and nothing more of the request is read. Who reads it learns
  /// that it is not whole, and by what.
  ///
  /// `Something` is for a handler alone. Without one the place is free as soon as the end has gone, and
  /// there is nobody who takes: one that was raised before is not said any more.
  fn end_request(&mut self, idx: usize, code: Code, was_asked: bool) {
    if self.table.slot(idx).is_some_and(|slot| !slot.handler_runs) {
      self.table.withdraw_event(idx, EVT_SOMETHING);
    }
    let Some(slot) = self.table.slot_mut(idx) else {
      return;
    };
    slot.kept_head = None;
    slot.line.drop_growing();
    if !was_asked || slot.over_called {
      return;
    }
    self.marks.set(Mark::CallRequestCut);
    let raises = slot.line.set_end(LineEnd::Cut(code));
    if raises && slot.handler_runs {
      self.table.raise_event(idx, EVT_SOMETHING);
    }
  }

  /// Emits `Cut` / `Stopped` when a server call ends otherwise than by a program verb, or clears
  /// everything silently if `Opened` was never given out yet.
  fn notify_server_stopped(
    &mut self,
    idx: usize,
    code: Code,
    opened_given: bool,
    had_opened_bit: bool,
    was_asked: bool,
  ) {
    if !opened_given && had_opened_bit {
      // `Opened` was never given out yet: neither `Opened` nor `Stopped` is said.
      self.table.clear_events(idx);
      if let Some(slot) = self.table.slot_mut(idx) {
        slot.line.clear_all(&mut self.own);
      }
      return;
    }

    let mut raise_something = false;
    if let Some(slot) = self.table.slot_mut(idx) {
      if slot.over_called {
        return;
      }
      if was_asked && slot.line.set_end(LineEnd::Cut(code)) {
        raise_something = true;
      }
      slot.stopped_code = Some(code);
    }
    if raise_something {
      self.table.raise_event(idx, EVT_SOMETHING);
    }
    self.table.raise_event(idx, EVT_STOPPED);
  }

  /// The single function that frees a call's place once every condition holds.
  pub(super) fn try_free_place(&mut self, idx: usize) {
    let can_free = match self.table.slot(idx) {
      None => false,
      Some(slot) => match self.side {
        Side::Server => {
          slot.state.is_over() && !slot.owes_any() && slot.events == 0 && !slot.handler_runs
        }
        Side::Client => {
          slot.state.is_over()
            && !slot.owes_any()
            && (slot.line.end_taken() || slot.stopped_by_program)
        }
      },
    };
    if can_free && self.table.free_slot(idx, &mut self.own) {
      self.check_free();
    }
  }

  /// Raises `Event::Free` when a client previously got `Refused::Full` and `open` can now take.
  pub(super) fn check_free(&mut self) {
    if self.side != Side::Client || !self.wants_free {
      return;
    }
    if self.stage == Stage::Open
      && self.theirs.is_none()
      && self.table.active_count() < self.peer_takes.calls as usize
    {
      self.wants_free = false;
      self.events.free = true;
    }
  }

  // ---- incoming OPEN at server

  pub(super) fn judge_open(&mut self, call: Number) -> Result<Judgement, Code> {
    if self.calls.check(call) != Ok(NumberOrder::AboveHighest) {
      return Err(Code::PROTOCOL);
    }

    // Whatever becomes of it, there is a place to refuse it before its body is read.
    let is_leaving = self.stage == Stage::Leaving;
    if !is_leaving && !self.refusals.has_place(&mut self.own, &mut self.marks) {
      return Ok(Judgement::NotYet);
    }

    self.calls.accept(call).map_err(|_| Code::PROTOCOL)?;
    self.free_stops = self.free_stops.saturating_add(1);
    if is_leaving {
      self.marks.set(Mark::OpenDropped);
      return Ok(Judgement::Pass);
    }
    if self.stage == Stage::Greeting {
      self.marks.set(Mark::EarlyOpen);
    }
    Ok(Judgement::Read)
  }

  /// Refuses an `OPEN`, for which [`judge_open`](Self::judge_open) has made a place.
  pub(super) fn push_refusal(&mut self, call: Number, why: Why) {
    self.refusals.push(Refusal { call, why });
  }

  pub(super) fn open_has_come(&mut self, call: Number, body: &[u8]) -> Result<(), Code> {
    if self.stage == Stage::Leaving {
      self.marks.set(Mark::OpenDropped);
      return Ok(());
    }
    if let Some(why) = self.takes_open(call, body)? {
      self.push_refusal(call, why);
    }
    Ok(())
  }

  /// Takes a call into the table, or says why it is refused.
  fn takes_open(&mut self, call: Number, body: &[u8]) -> Result<Option<Why>, Code> {
    let head = match Head::read(body) {
      Ok(head) if head.bare || head.number.is_some() => return Err(Code::PROTOCOL),
      Ok(head) => match head.what {
        What::Blob(_) => return Err(Code::PROTOCOL),
        What::Method(method) if method.root() == Root::Push => return Err(Code::PROTOCOL),
        What::Chain(_) => return Ok(Some(Why::UnknownWord(STEP))),
        What::Method(_) if head.one_way => return Ok(Some(Why::UnknownWord(ONE_WAY))),
        What::Method(_) => head,
      },
      Err(RecordError::UnknownWord { step: Some(_), .. }) => {
        return Ok(Some(Why::UnknownWord(STEP)));
      }
      Err(RecordError::UnknownWord { word, .. }) => {
        return Ok(Some(Why::UnknownWord(word)));
      }
      Err(RecordError::Protocol | RecordError::Version(_)) => return Err(Code::PROTOCOL),
    };

    if self.stage != Stage::Open {
      return Ok(Some(Why::Busy(self.busy_after)));
    }

    if head.left == Some(0) {
      self.marks.set(Mark::CallRefusedTime);
      return Ok(Some(Why::Time));
    }

    if self.table.active_count() >= self.limits.calls as usize {
      self.marks.set(Mark::CallRefusedFull);
      return Ok(Some(Why::Busy(self.busy_after)));
    }

    if self.is_tight() {
      self.marks.set(Mark::CallRefusedTight);
      return Ok(Some(Why::Busy(self.busy_after)));
    }

    let Ok(kept_head) = self.own.store_octets(body) else {
      self.marks.set(Mark::CallRefusedMemory);
      return Ok(Some(Why::Busy(self.busy_after)));
    };

    let is_subscription = matches!(head.what, What::Method(m) if m.root() == Root::Subscription);
    let dur = match (self.limits.time, head.left.map(Duration::from_millis)) {
      (Some(a), Some(b)) => Some(a.min(b)),
      (Some(a), None) | (None, Some(a)) => Some(a),
      (None, None) => None,
    };
    let deadline = dur.and_then(|d| self.now.checked_add_duration(d));

    let inserted = self.table.insert(
      &mut self.own,
      self.limits.calls as usize,
      NewSlot {
        number: call,
        state: CallState::Answerer(Answerer::Asked),
        send_closed: false,
        open_sent: true,
        is_subscription,
        send_room: self.peer_takes.room,
        recv_room: self.limits.room,
        deadline,
        kept_head: Some(kept_head),
        owes_open: None,
      },
    );
    let Ok((idx, _)) = inserted else {
      self.marks.set(Mark::CallRefusedMemory);
      return Ok(Some(Why::Busy(self.busy_after)));
    };

    self.marks.set(Mark::CallTaken);
    self.patience.give_one();
    self.highest_taken = call;
    if let Some(at) = deadline {
      self.note_call_due(at);
    }
    self.table.raise_event(idx, EVT_OPENED);
    Ok(None)
  }

  // ---- incoming call frames (head judgement, streaming item octets, whole frame)

  /// What a frame of this kind does to the call in this place, and the state behind it. `None`: the
  /// place is free.
  ///
  /// Behind `over` nobody reads the request any more. What comes of it is dropped like a frame for a
  /// call that is over, though the end of the answer may still have to go.
  fn step(&self, idx: usize, kind: Kind) -> Option<(CallState, Does)> {
    let slot = self.table.slot(idx)?;
    let (next, does) = match slot.state {
      CallState::Asker(state) => {
        let (next, does) = call::asker(state, kind);
        (CallState::Asker(next), does)
      }
      CallState::Answerer(state) => {
        let (next, does) = call::answerer(state, kind);
        (CallState::Answerer(next), does)
      }
    };
    match does {
      Does::Take | Does::TakeLast | Does::End if slot.over_called => Some((slot.state, Does::Drop)),
      _ => Some((next, does)),
    }
  }

  /// Judges an incoming call-addressed frame (`ITEM*`, `END`, `FAIL`, `STOP`, `ROOM` for call != 0).
  pub(super) fn judge_call_frame(&mut self, header: &Header) -> Result<Judgement, Code> {
    let kind = header.kind();
    let number = number_of(header);
    let length = header.length();

    // Must belong to a call that has already been opened on the wire.
    if self.calls.check(number) != Ok(NumberOrder::NotAboveHighest) {
      return Err(Code::PROTOCOL);
    }
    if self.is_above_their_away(number) {
      // That it was not taken may have been said twice, by its refusal as well. Whether this is one
      // stands in the body.
      return if kind == Kind::Fail {
        Ok(Judgement::Read)
      } else {
        Err(Code::PROTOCOL)
      };
    }
    // A server says nothing but a failure for a call that it has not taken.
    if self.side == Side::Client && kind != Kind::Fail {
      self.answered = self.answered.max(number);
    }

    let found = self.table.find_number(number);
    let step = found.and_then(|idx| Some((idx, self.step(idx, kind)?.1)));
    let Some((idx, does)) = step else {
      return self.judge_dropped(kind, length);
    };
    match does {
      Does::Drop => self.judge_dropped(kind, length),
      Does::Protocol => Err(Code::PROTOCOL),

      Does::Take | Does::TakeLast => {
        self.spend_conn_recv_room(length)?;
        self.spend_call_recv_room(idx, length)?;
        if kind == Kind::ItemPiece && length < LEAST {
          self.useless()?;
        }

        let Some(slot) = self.table.slot_mut(idx) else {
          return Ok(Judgement::Pass);
        };
        slot.has_answer = self.side == Side::Client;
        let most = if self.side == Side::Server && !slot.request_done {
          self.limits.request as usize
        } else {
          self.limits.item as usize
        };
        let length = length as usize;
        let fits = slot.line.growing_len().checked_add(length);
        if fits.is_none_or(|total| total > most) {
          self.marks.set(Mark::CallTooLong);
          self.end_call_too_long(idx);
          return Ok(Judgement::Pass);
        }

        // All that the frame has is asked for at its head, so that it costs the same in every cut.
        let has_room = if slot.line.is_growing() {
          slot.line.reserve_growing(&mut self.own, length)
        } else {
          slot.line.begin_growing(&mut self.own, length, most)
        };
        if has_room.is_err() {
          self.marks.set(Mark::CallItemNoMem);
          self.end_call_item_no_memory(idx);
          return Ok(Judgement::Pass);
        }
        Ok(Judgement::Item)
      }

      Does::End => {
        if let Some(slot) = self.table.slot(idx) {
          if slot.line.is_growing() {
            return Err(Code::PROTOCOL);
          }
          if self.side == Side::Server && !slot.request_done {
            return Err(Code::PROTOCOL);
          }
        }
        Ok(Judgement::Read)
      }

      Does::Fail | Does::Enough | Does::GivenUp | Does::More | Does::Nothing => Ok(Judgement::Read),
    }
  }

  /// The server has said that it never took this call, and the caller may have sent it again.
  fn is_above_their_away(&self, number: Number) -> bool {
    let theirs = self.theirs.as_ref().filter(|_| self.side == Side::Client);
    theirs.is_some_and(|theirs| number > theirs.number())
  }

  /// A frame for a call that is over, or whose request nobody reads any more. An item costs room of the
  /// connection all the same.
  fn judge_dropped(&mut self, kind: Kind, length: u32) -> Result<Judgement, Code> {
    match kind {
      Kind::ItemPiece | Kind::Item | Kind::ItemLast => {
        self.spend_conn_recv_room(length)?;
        if kind == Kind::ItemPiece && length < LEAST {
          self.useless()?;
        }
        Ok(Judgement::Pass)
      }
      Kind::Stop | Kind::Room => Ok(Judgement::Read),
      Kind::End | Kind::Fail => Ok(Judgement::Pass),
      _ => Err(Code::PROTOCOL),
    }
  }

  /// A frame of an item whose body has so many octets takes room of the connection.
  fn spend_conn_recv_room(&mut self, length: u32) -> Result<(), Code> {
    self.recv_conn_room = left_behind(self.recv_conn_room, length)?;
    Ok(())
  }

  /// And of its call.
  fn spend_call_recv_room(&mut self, idx: usize, length: u32) -> Result<(), Code> {
    if let Some(slot) = self.table.slot_mut(idx) {
      slot.recv_room = left_behind(slot.recv_room, length)?;
    }
    Ok(())
  }

  /// Streams newly arrived octets of an item frame into the call's growing item.
  pub(super) fn feed_item(&mut self, number: Number, octets: &[u8]) {
    let Some(idx) = self.table.find_number(number) else {
      return;
    };
    let should_feed = self.table.slot(idx).is_some_and(|slot| {
      !slot.state.is_over()
        && !matches!(slot.state, CallState::Answerer(Answerer::Enough))
        && slot.line.is_growing()
    });
    if !should_feed {
      return;
    }
    let added = self
      .table
      .slot_mut(idx)
      .map(|slot| slot.line.add_growing(&mut self.own, octets));
    if matches!(added, Some(Err(NoMemory))) {
      self.marks.set(Mark::CallItemNoMem);
      self.end_call_item_no_memory(idx);
    }
  }

  /// Finishes an incoming item frame (`ITEM_PIECE`, `ITEM`, `ITEM_LAST`) once its last octet arrived.
  pub(super) fn item_has_come(&mut self, header: &Header) -> Result<(), Code> {
    let kind = header.kind();
    let number = number_of(header);
    let Some(idx) = self.table.find_number(number) else {
      return Ok(());
    };
    let Some((next, does)) = self.step(idx, kind) else {
      return Ok(());
    };
    match does {
      Does::Drop => return Ok(()),
      Does::Protocol => return Err(Code::PROTOCOL),
      Does::Take | Does::TakeLast => {}
      _ => return Ok(()),
    }

    if kind == Kind::ItemPiece {
      return Ok(());
    }

    // `ITEM` or `ITEM_LAST`: finish the growing item.
    if header.length() == 0
      && self
        .table
        .slot(idx)
        .is_some_and(|s| s.line.growing_len() == 0)
    {
      self.marks.set(Mark::CallEmptyItem);
    }

    let finished = self
      .table
      .slot_mut(idx)
      .map(|slot| slot.line.finish_growing(&mut self.own));
    let raise_something = match finished {
      Some(Ok(raised)) => raised,
      Some(Err(NoMemory)) => {
        self.marks.set(Mark::CallItemNoMem);
        self.end_call_item_no_memory(idx);
        return Ok(());
      }
      None => return Ok(()),
    };

    if let Some(slot) = self.table.slot_mut(idx)
      && self.side == Side::Server
    {
      slot.request_done = true;
    }

    let mut raise_end_something = false;
    self.table.set_state(idx, next);
    if does == Does::TakeLast {
      if let Some(slot) = self.table.slot_mut(idx)
        && slot.line.set_end(LineEnd::End)
      {
        raise_end_something = true;
      }
      if self.side == Side::Client {
        self.end_send_half(idx);
      }
    }

    if raise_something || raise_end_something {
      self.table.raise_event(idx, EVT_SOMETHING);
    }
    self.try_free_place(idx);
    Ok(())
  }

  /// Finishes an incoming `END` frame.
  pub(super) fn end_has_come(&mut self, number: Number, body: &[u8]) -> Result<(), Code> {
    read_end(body).map_err(|_| Code::PROTOCOL)?;
    let Some(idx) = self.table.find_number(number) else {
      return Ok(());
    };
    let Some((next, does)) = self.step(idx, Kind::End) else {
      return Ok(());
    };
    match does {
      Does::Drop => Ok(()),
      Does::Protocol => Err(Code::PROTOCOL),
      Does::End => {
        if let Some(slot) = self.table.slot(idx) {
          if slot.line.is_growing() {
            return Err(Code::PROTOCOL);
          }
          if self.side == Side::Server && !slot.request_done {
            return Err(Code::PROTOCOL);
          }
        }
        self.table.set_state(idx, next);
        let raise = self
          .table
          .slot_mut(idx)
          .is_some_and(|slot| slot.line.set_end(LineEnd::End));
        if self.side == Side::Client {
          self.end_send_half(idx);
        }
        if raise {
          self.table.raise_event(idx, EVT_SOMETHING);
        }
        self.try_free_place(idx);
        Ok(())
      }
      _ => Ok(()),
    }
  }

  /// There is no memory to put the records of an `END` together. Nobody knows then whether they are
  /// right, so the call ends as it does for want of memory for an item, and no other one does.
  pub(super) fn end_without_memory(&mut self, number: Number) {
    self.marks.set(Mark::CallItemNoMem);
    if let Some(idx) = self.table.find_number(number)
      && let Some((_, Does::End)) = self.step(idx, Kind::End)
    {
      self.end_call_item_no_memory(idx);
    }
  }

  /// Finishes an incoming `FAIL` frame at the client. Where there is no memory for its words, the code
  /// and the mark count all the same.
  ///
  /// For a call above the number of the peer's `AWAY` it may only say that the call has not begun,
  /// which the `AWAY` has said before.
  pub(super) fn fail_has_come(&mut self, number: Number, body: &Body<'_>) -> Result<(), Code> {
    let is_above = self.is_above_their_away(number);
    let place = match self.table.find_number(number) {
      _ if is_above => None,
      None => return Ok(()),
      Some(idx) => match self.step(idx, Kind::Fail) {
        Some((_, Does::Fail)) => Some(idx),
        Some((_, Does::Protocol)) => return Err(Code::PROTOCOL),
        _ => return Ok(()),
      },
    };

    let octets = body.as_slice();
    let is_front = matches!(body, Body::Front(_));
    let read = if is_front {
      Failure::read_front(octets)
    } else {
      let failure = Failure::read(octets).ok();
      failure.map(|failure| (failure.code, failure.not_begun))
    };
    let (code, not_begun) = read.ok_or(Code::PROTOCOL)?;
    let Some(idx) = place else {
      return if not_begun {
        Ok(())
      } else {
        Err(Code::PROTOCOL)
      };
    };

    // No handler had begun, though an item of its answer has come: the call would be sent again.
    if not_begun && self.table.slot(idx).is_some_and(|slot| slot.has_answer) {
      return Err(Code::PROTOCOL);
    }
    if !not_begun {
      self.answered = self.answered.max(number);
    }

    self.marks.set(Mark::CallFailedWire);
    let words = if is_front {
      Err(NoMemory)
    } else {
      self.own.store_octets(octets)
    };
    let failed = match words {
      Ok(octets) => Failed::from_wire(code, not_begun, octets),
      Err(NoMemory) => {
        self.marks.set(Mark::CallFailedNoMem);
        Failed::local(code, not_begun, false)
      }
    };
    self.end_call(
      idx,
      EndCall::ClientFail {
        failed,
        owes_stop: None,
      },
    );
    Ok(())
  }

  /// Finishes an incoming `STOP` frame.
  pub(super) fn stop_has_come(&mut self, number: Number, body: &[u8]) -> Result<(), Code> {
    let stop = Stop::read(body).map_err(|_| Code::PROTOCOL)?;
    let code = Code::from_raw(stop.code());
    let found = self.table.find_number(number);
    let step = found.and_then(|idx| Some((idx, self.step(idx, Kind::Stop)?)));
    let Some((idx, (next, does))) = step else {
      return self.stop_is_late();
    };
    match does {
      Does::Drop => self.stop_is_late(),
      Does::Nothing => Ok(()),
      Does::Protocol => Err(Code::PROTOCOL),
      Does::Enough => {
        self.marks.set(Mark::CallEnough);
        self.table.set_state(idx, next);
        self.end_send_half(idx);
        if let Some(slot) = self.table.slot_mut(idx) {
          slot.enough_code = Some(code);
        }
        self.table.raise_event(idx, EVT_ENOUGH);
        Ok(())
      }
      Does::GivenUp => {
        self.marks.set(Mark::CallStopped);
        self.end_call(idx, EndCall::ServerCut { code });
        Ok(())
      }
      _ => Ok(()),
    }
  }

  /// A `STOP` for a call that is over. It may have been on its way when this side gave the call up, so
  /// one for each call has its use.
  fn stop_is_late(&mut self) -> Result<(), Code> {
    self.marks.set(Mark::CallBothGaveUp);
    let Some(left) = self.free_stops.checked_sub(1) else {
      return self.useless();
    };
    self.marks.set(Mark::CallStopFree);
    self.free_stops = left;
    Ok(())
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

  fn end_call_too_long(&mut self, idx: usize) {
    self.end_call(idx, EndCall::of_machine(self.side, Code::TOO_LONG));
  }

  fn end_call_item_no_memory(&mut self, idx: usize) {
    let has_begun = self.table.slot(idx).is_some_and(|slot| slot.has_begun);
    let code = match self.side {
      Side::Server if !has_begun => Code::BUSY,
      Side::Server | Side::Client => Code::EXHAUSTED,
    };
    self.end_call(idx, EndCall::of_machine(self.side, code));
  }
}
