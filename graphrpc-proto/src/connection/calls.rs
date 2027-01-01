//! Call lifecycle, incoming call frames, outgoing call frames, and call timers.

use core::time::Duration;

use crate::{
  Back, Call, Failed, Instant, NoMemory, Octets, Parts, Refused, Sender, Taken, Turns, When,
  call::{self, Answerer, Asker, Does},
  frame::{Header, Kind, MAX_BODY, Number, NumberOrder, Side, Stop},
  line::LineEnd,
  memory::Buffer,
  queue::{OutEnd, need_of},
  record::{Code, Failure, Head, RecordError, Root, What, WriteError, read_end},
  table::{CallState, EVT_ENOUGH, EVT_OPENED, EVT_SOMETHING, EVT_STOPPED, NewSlot, OwedFail, Slot},
};

use super::{
  few::Few,
  life::{Judgement, Life, ONE_WAY, STEP, Stage, WritingOctets, number_of},
  marks::Mark,
  owed::{Refusal, Why},
  reader::Body,
  room::room_frame,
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

impl<P: Parts> Life<P> {
  // ---- the two central functions: ending a call and freeing its place

  /// Ends the send half of `idx`: drops its outgoing queue, leaves `Turns`, and clears `END`.
  pub(super) fn end_send_half(&mut self, idx: usize) {
    self.table.forget_again(idx);
    self.table.change_waiting(idx, |slot| {
      slot.send_closed = true;
      slot.out.clear_all(&mut self.own);
      slot.owes_end = false;
    });
    self.table.waits_from(idx, self.now);
    self.check_free();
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
    self.table.change_kept(idx, |slot| {
      if drop_whole {
        slot.line.clear_all(&mut self.own);
      } else {
        slot.line.drop_growing();
      }
    });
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
        self.table.change_kept(idx, |slot| {
          slot.kept_head = None;
          slot.line.drop_growing();
          slot.clear_owed(&mut self.own);
          slot.owes_fail = Some(fail);
        });
        self.table.sync_small(idx);
        self.notify_server_stopped(idx, code, opened_given, had_opened_bit, was_asked);
      }

      EndCall::ServerCut { code } => {
        let (opened_given, had_opened_bit) = match self.table.slot(idx) {
          Some(slot) => (slot.opened_given, slot.events & EVT_OPENED != 0),
          None => return,
        };
        self.table.change_kept(idx, |slot| {
          slot.kept_head = None;
          slot.line.drop_growing();
          slot.clear_owed(&mut self.own);
        });
        self.table.sync_small(idx);
        self.notify_server_stopped(idx, code, opened_given, had_opened_bit, was_asked);
      }

      EndCall::ClientFail { failed, owes_stop } => {
        let raises = self.table.change_kept(idx, |slot| {
          slot.kept_head = None;
          let open_sent = slot.open_sent;
          slot.clear_owed(&mut self.own);
          if let Some(code) = owes_stop
            && open_sent
          {
            slot.owes_stop = Some(code);
          }
          slot.line.set_end(LineEnd::Failed(failed))
        });
        self.table.sync_small(idx);
        if raises == Some(true) {
          self.table.raise_event(idx, EVT_SOMETHING);
        }
      }

      EndCall::ClientStop { code } => {
        self.table.change_kept(idx, |slot| {
          slot.stopped_by_program = true;
          slot.kept_head = None;
          slot.line.clear_all(&mut self.own);
          let open_sent = slot.open_sent;
          slot.clear_owed(&mut self.own);
          if open_sent {
            slot.owes_stop = Some(code);
          }
        });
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
    self.table.change_kept(idx, |slot| {
      slot.kept_head = None;
      slot.line.drop_growing();
    });
    let Some(slot) = self.table.slot_mut(idx) else {
      return;
    };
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
      self
        .table
        .change_kept(idx, |slot| slot.line.clear_all(&mut self.own));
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
      && !self.table.is_full()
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

    if !self.may_keep(body.len()) {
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
  pub(super) fn step(&self, idx: usize, kind: Kind) -> Option<(CallState, Does)> {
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
        self.counts(kind, length)?;
        let Some(slot) = self.table.slot_mut(idx) else {
          return Ok(Judgement::Pass);
        };
        let cost = slot.window.spend(length)?;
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
        let has_memory = if self.may_keep(length) {
          self.table.change_kept(idx, |slot| {
            if slot.line.is_growing() {
              slot.line.reserve_growing(&mut self.own, length)?;
            } else {
              slot.line.begin_growing(&mut self.own, length, most)?;
            }
            Ok::<_, NoMemory>(slot.line.hold(cost))
          })
        } else {
          None
        };
        let Some(Ok(back)) = has_memory else {
          self.marks.set(Mark::CallItemNoMem);
          self.end_call_item_no_memory(idx);
          return Ok(Judgement::Pass);
        };

        if does == Does::TakeLast {
          self.table.close_window(idx);
        } else {
          self.table.give_room_back(idx, back);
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
        self.counts(kind, length)?;
        Ok(Judgement::Pass)
      }
      Kind::Stop | Kind::Room => Ok(Judgement::Read),
      Kind::End | Kind::Fail => Ok(Judgement::Pass),
      _ => Err(Code::PROTOCOL),
    }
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
      .change_kept(idx, |slot| slot.line.finish_growing(&mut self.own));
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

  fn end_call_too_long(&mut self, idx: usize) {
    self.end_call(idx, EndCall::of_machine(self.side, Code::TOO_LONG));
  }

  pub(super) fn end_call_item_no_memory(&mut self, idx: usize) {
    let has_begun = self.table.slot(idx).is_some_and(|slot| slot.has_begun);
    let code = match self.side {
      Side::Server if !has_begun => Code::BUSY,
      Side::Server | Side::Client => Code::EXHAUSTED,
    };
    self.end_call(idx, EndCall::of_machine(self.side, code));
  }

  // ---- outgoing call frames: small frames and Turns items

  /// Previews the highest-priority owed small frame of `idx` without taking anything.
  ///
  /// Order within one call: `OPEN`, then `ROOM`, then `STOP`, `END` or `FAIL`.
  pub(super) fn call_small_frame(&self, idx: usize) -> Option<Frame> {
    let slot = self.table.slot(idx)?;
    let raw = slot.number.raw();
    let mut small = Few::new();

    if let Some(open) = &slot.owes_open {
      return Frame::numbered(Kind::Open, raw, small, open.as_ref().len());
    }
    if slot.window.is_due() {
      return room_frame(slot.number, slot.window.granted());
    }
    if let Some(code) = slot.owes_stop {
      let mut body = [0u8; Stop::MAX_LEN];
      let len = Stop::new(code.raw()).write(&mut body);
      small.push(body.get(..len)?);
      return Frame::numbered(Kind::Stop, raw, small, 0);
    }
    if slot.owes_end {
      return Frame::numbered(Kind::End, raw, small, 0);
    }
    if let Some(fail) = &slot.owes_fail {
      let long = fail.preview(&mut small)?;
      return Frame::numbered(Kind::Fail, raw, small, long);
    }
    None
  }

  /// Commits the first octet of the highest-priority owed small frame of `idx`.
  ///
  /// Returns `(Buffer, extra_len)`. When `extra_len > 0`, the octets stand in `self.writing_octets`.
  pub(super) fn begins_call_small(&mut self, idx: usize) -> (Buffer, usize) {
    let mut long = Buffer::new();
    let mut extra_len = 0;
    if let Some(slot) = self.table.slot_mut(idx) {
      if let Some(octets) = slot.owes_open.take() {
        slot.open_sent = true;
        let _ = self.calls.accept(slot.number);
        self.free_stops = self.free_stops.saturating_add(1);
        extra_len = octets.as_ref().len();
        self.writing_octets = Some(WritingOctets {
          octets,
          start: 0,
          end: extra_len,
        });
        // Its first item may go from here on.
        self.is_held = false;
        self.table.sync_ready(idx);
        self.waits_from_now(idx);
      } else if slot.window.is_due() {
        slot.window.room_begins();
      } else if slot.owes_stop.is_some() {
        slot.owes_stop = None;
      } else if slot.owes_end {
        slot.owes_end = false;
        self.own_end_goes(idx, Code::DONE);
      } else if let Some(fail) = slot.owes_fail.take() {
        self.own_end_goes(idx, fail.code());
        long = fail.take_buffer();
      }
    }
    self.table.sync_small(idx);
    self.try_free_place(idx);
    (long, extra_len)
  }

  /// The first octet of the last frame of this side goes: an `ITEM_LAST` or `END`, or a `FAIL` with
  /// this code. The answer of a server ends the call.
  fn own_end_goes(&mut self, idx: usize, code: Code) {
    match self.table.slot(idx).map(|slot| slot.state) {
      Some(CallState::Asker(Asker::Asking)) => {
        self.table.set_state(idx, CallState::Asker(Asker::Waiting));
      }
      Some(CallState::Answerer(state)) if state != Answerer::Over => {
        self
          .table
          .set_state(idx, CallState::Answerer(Answerer::Over));
        self.end_request(idx, code, state == Answerer::Asked);
      }
      _ => {}
    }
  }

  /// Asks `Turns` who writes the next frame of an item, and commits its first octet.
  ///
  /// Caller has already confirmed `out` has room for any item frame (`> 0` for octets,
  /// `>= MAX_FRAME_LEN` for messages).
  pub(super) fn next_turn(&mut self) -> Option<(Frame, usize)> {
    self.is_held = false;
    if !self.has_item() {
      return None;
    }

    // `Turns` may be a program's. Where it names a call that cannot go, that one is passed over and
    // another one is asked for, as often as there are calls.
    let table = &self.table;
    let who_can = |sender: Sender| {
      let Sender::Call(call) = sender;
      table.resolve(call).filter(|idx| table.can_send(*idx))
    };
    for _ in 0..table.active_count() {
      let Some(named) = self
        .own
        .turns()
        .next(&mut |sender| who_can(sender).is_some())
      else {
        break;
      };
      if let Some(idx) = who_can(named) {
        return self.begins_item(idx);
      }
      self.marks.set(Mark::TurnPassedOver);
    }
    self.marks.set(Mark::TurnsHeld);
    self.is_held = true;
    None
  }

  /// Commits the first octet of the next frame of the item in front, for which there is room.
  fn begins_item(&mut self, idx: usize) -> Option<(Frame, usize)> {
    let conn_room = self.send_conn_room;
    let (piece, number) = self.table.change_waiting(idx, |slot| {
      let room = conn_room.min(slot.send_room);
      let piece = slot.out.take_piece(&mut self.own, room)?;
      slot.send_room = slot.send_room.saturating_sub(piece.cost);
      Some((piece, slot.number))
    })??;
    let len = piece.end.saturating_sub(piece.start);
    let frame = Frame::numbered(piece.kind, number.raw(), Few::new(), len)?;
    self.takes_conn_room(piece.cost);
    self.check_free();

    let slot = self.table.slot_mut(idx)?;
    match piece.drained_end {
      OutEnd::None | OutEnd::Last => {}
      OutEnd::End => slot.owes_end = true,
      OutEnd::Fail(fail) => slot.owes_fail = Some(fail),
    }
    self.writing_octets = Some(WritingOctets {
      octets: piece.octets,
      start: piece.start,
      end: piece.end,
    });

    let can_go_on = slot.need().is_some();
    if can_go_on {
      self.table.sync_ready(idx);
    } else {
      self.leave_turns(idx);
    }
    self.waits_from_now(idx);
    if piece.kind == Kind::ItemLast {
      self.own_end_goes(idx, Code::DONE);
    }
    self.table.sync_small(idx);
    self.try_free_place(idx);
    Some((frame, len))
  }

  // ---- timers and connection-wide call transitions

  pub(super) fn note_call_due(&mut self, at: P::Instant) {
    self.call_due = Some(self.call_due.map_or(at, |cur| cur.min(at)));
  }

  /// Goes once over the open calls from `position` on, in the order of their numbers, and ends each
  /// for which `how` has an answer.
  fn end_open_calls(
    &mut self,
    mut position: usize,
    mut how: impl FnMut(&Slot<P>) -> Option<EndCall<P>>,
  ) {
    while position < self.table.positions() {
      if let Some(idx) = self.table.at_position(position)
        && let Some(slot) = self.table.slot(idx)
        && !slot.state.is_over()
        && let Some(how) = how(slot)
      {
        self.end_call(idx, how);
      }
      position = position.saturating_add(1);
    }
    self.table.mend_order();
  }

  /// Ends every open call whose time is over, or which has waited for room for too long, and finds out
  /// when the next one is due.
  pub(super) fn expire_calls(&mut self) {
    let (now, side) = (self.now, self.side);
    let (short_since, slow) = (self.short_since, self.limits.slow);
    let mut next: Option<P::Instant> = None;
    let (mut is_late, mut is_slow) = (false, false);
    self.end_open_calls(0, |slot| {
      let (at, code) = match slot.deadline {
        Some(at) => (at, Code::TIME),
        None => {
          let since = slot.starves_since(short_since)?;
          (since.checked_add_duration(slow)?, Code::SLOW)
        }
      };
      if at > now {
        next = Some(next.map_or(at, |next| next.min(at)));
        return None;
      }
      is_late |= code == Code::TIME;
      is_slow |= code == Code::SLOW;
      Some(EndCall::of_machine(side, code))
    });
    self.call_due = next;
    if is_late {
      self.marks.set(Mark::CallTimedOut);
    }
    if is_slow {
      self.marks.set(Mark::CallSlow);
    }
  }

  /// Server `away(DONE)`: ends every subscription that would never be done, with `FAIL(AWAY)` and
  /// `Stopped`. One whose program has given it an end goes on to that end, as every other call does.
  pub(super) fn end_subscriptions_on_away(&mut self) {
    if self.side == Side::Server {
      self.end_open_calls(0, |slot| {
        (slot.is_subscription && !slot.send_closed)
          .then_some(EndCall::ServerFail { code: Code::AWAY })
      });
    }
  }

  /// Time given to `away(DONE)` is over: ends every open call.
  pub(super) fn end_open_calls_on_leave_timeout(&mut self) {
    let side = self.side;
    let code = match side {
      Side::Server => Code::AWAY,
      Side::Client => Code::TIME,
    };
    self.end_open_calls(0, |_| Some(EndCall::of_machine(side, code)));
  }

  /// Peer's first `AWAY`: on a client, every call above `number` ends as `Failed(AWAY)` with
  /// `not_begun = true`, and nothing more goes out for it.
  pub(super) fn on_their_first_away(&mut self, number: Number) {
    if self.side != Side::Client {
      return;
    }
    let (mut is_any, mut is_unsent) = (false, false);
    self.end_open_calls(self.table.position_above(number), |slot| {
      is_any = true;
      is_unsent |= !slot.open_sent;
      Some(EndCall::ClientFail {
        failed: Failed::local(Code::AWAY, true, !slot.open_sent),
        owes_stop: None,
      })
    });
    if is_any {
      self.marks.set(Mark::CallAwayAbove);
    }
    if is_unsent {
      self.marks.set(Mark::CallNeverLeft);
    }
  }

  /// Connection is ending or over: ends every open call with `CUT` and drops remaining owed small
  /// frames on already-`Over` calls.
  pub(super) fn end_all_calls_on_close(&mut self) {
    let side = self.side;
    let mut is_unsent = false;
    self.end_open_calls(0, |slot| {
      Some(match side {
        Side::Server => EndCall::ServerCut { code: Code::CUT },
        Side::Client => {
          is_unsent |= !slot.open_sent;
          EndCall::ClientFail {
            failed: Failed::local(Code::CUT, false, !slot.open_sent),
            owes_stop: None,
          }
        }
      })
    });
    if is_unsent {
      self.marks.set(Mark::CallNeverLeft);
    }

    while let Some(idx) = self.table.first_small() {
      if let Some(slot) = self.table.slot_mut(idx) {
        slot.clear_owed(&mut self.own);
      }
      self.table.sync_small(idx);
      self.try_free_place(idx);
    }
  }

  // ---- program verbs backed by `Life`

  pub(super) fn open(
    &mut self,
    now: P::Instant,
    head: &Head<'_>,
    request: Octets<P>,
    last: bool,
  ) -> Result<Call, Back<P>> {
    self.tick(now);

    if head.one_way || head.bare || head.number.is_some() {
      return Err(Back {
        why: Refused::NotSaid,
        octets: request,
      });
    }
    let method = match head.what {
      What::Method(method) if method.root() != Root::Push => method,
      _ => {
        return Err(Back {
          why: Refused::NotSaid,
          octets: request,
        });
      }
    };

    if !self.is_reading() || self.stage == Stage::Leaving || self.theirs.is_some() {
      return Err(Back {
        why: Refused::Over,
        octets: request,
      });
    }

    if self.stage == Stage::Greeting
      || self.table.active_count() >= self.peer_takes.calls as usize
      || self.table.is_full()
    {
      if self.table.is_full() {
        self.marks.set(Mark::OpenFull);
      }
      self.wants_free = true;
      return Err(Back {
        why: Refused::Full,
        octets: request,
      });
    }

    if request.as_ref().len() > self.peer_takes.request as usize
      || head.encoded_len() > MAX_BODY as usize
    {
      return Err(Back {
        why: Refused::TooLong,
        octets: request,
      });
    }

    let mut next_numbers = self.assigned;
    let Ok(number) = next_numbers.next_number() else {
      return Err(Back {
        why: Refused::NoNumbers,
        octets: request,
      });
    };

    let head_octets = match encode_head(&mut self.own, head) {
      Ok(octets) => octets,
      Err(why) => {
        return Err(Back {
          why,
          octets: request,
        });
      }
    };

    if self
      .table
      .reserve_one(&mut self.own, self.peer_takes.calls as usize)
      .is_err()
    {
      return Err(Back {
        why: Refused::NoMemory,
        octets: request,
      });
    }

    let is_subscription = method.root() == Root::Subscription;
    let deadline = if is_subscription {
      None
    } else {
      head
        .left
        .and_then(|ms| self.now.checked_add_duration(Duration::from_millis(ms)))
    };

    let Ok((idx, call)) = self.table.insert(
      &mut self.own,
      self.peer_takes.calls as usize,
      NewSlot {
        number,
        state: CallState::Asker(Asker::Asking),
        send_closed: last,
        open_sent: false,
        is_subscription,
        send_room: self.peer_takes.room,
        recv_room: self.limits.room,
        deadline,
        kept_head: None,
        owes_open: Some(head_octets),
      },
    ) else {
      return Err(Back {
        why: Refused::NoMemory,
        octets: request,
      });
    };

    if self.own.turns().enter(Sender::Call(call)).is_err() {
      let _ = self.table.free_slot(idx, &mut self.own);
      return Err(Back {
        why: Refused::NoMemory,
        octets: request,
      });
    }

    if request.as_ref().is_empty() {
      self.marks.set(Mark::CallEmptyItem);
    }
    // The queue is empty, and its first item lies in place: this never asks for memory.
    let pushed = self.table.change_waiting(idx, |slot| {
      slot.has_in_turns = true;
      slot.out.push(&mut self.own, request, last)
    });
    if let Some(Err(back)) = pushed {
      let _ = self.table.free_slot(idx, &mut self.own);
      return Err(back);
    }

    self.assigned = next_numbers;
    if let Some(at) = deadline {
      self.note_call_due(at);
    }
    Ok(call)
  }

  pub(super) fn head(&self, call: Call) -> Option<Head<'_>> {
    let idx = self.table.resolve(call)?;
    let octets = self.table.slot(idx)?.kept_head.as_ref()?;
    Head::read(octets.as_ref()).ok()
  }

  pub(super) fn take(&mut self, call: Call) -> Taken<P> {
    let Some(idx) = self.table.resolve(call) else {
      return Taken::Nothing;
    };
    let took = self
      .table
      .change_kept(idx, |slot| slot.line.take(&mut self.own));
    let Some((taken, back)) = took else {
      return Taken::Nothing;
    };
    self.table.give_room_back(idx, back);
    // A caller that has the end of its call may have forgotten it, and hears nothing more of it.
    if self.side == Side::Client && matches!(taken, Taken::End | Taken::Failed(_)) {
      self.table.clear_events(idx);
    }

    // What was taken before the program was told of it is not said any more.
    let is_empty = self
      .table
      .slot(idx)
      .is_some_and(|slot| !slot.line.has_takeable());
    if is_empty
      && self.table.withdraw_event(idx, EVT_SOMETHING)
      && let Some(slot) = self.table.slot_mut(idx)
    {
      slot.line.arm();
    }
    self.try_free_place(idx);
    taken
  }

  pub(super) fn give(&mut self, call: Call, octets: Octets<P>, last: bool) -> Result<(), Back<P>> {
    let Some(idx) = self.table.resolve(call) else {
      return Err(Back {
        why: Refused::Over,
        octets,
      });
    };
    let len = octets.as_ref().len();
    let (is_closed, is_first, enters) = match self.table.slot(idx) {
      // Behind another item it changes nothing: for that one the call is in the turns, or has no
      // room.
      Some(slot) => (
        slot.state.is_over() || slot.send_closed,
        slot.out.is_empty(),
        slot.out.is_empty() && need_of(len) <= slot.send_room,
      ),
      None => (true, false, false),
    };
    if is_closed {
      return Err(Back {
        why: Refused::Over,
        octets,
      });
    }
    if len > self.peer_takes.item as usize {
      return Err(Back {
        why: Refused::TooLong,
        octets,
      });
    }

    if self.table.is_full_for(idx) {
      self.marks.set(Mark::GiveFull);
      return Err(Back {
        why: Refused::Full,
        octets,
      });
    }

    if enters && self.own.turns().enter(Sender::Call(call)).is_err() {
      return Err(Back {
        why: Refused::NoMemory,
        octets,
      });
    }
    let pushed = self
      .table
      .change_waiting(idx, |slot| slot.out.push(&mut self.own, octets, last));
    if let Some(Err(back)) = pushed {
      if enters {
        self.own.turns().leave(Sender::Call(call));
      }
      return Err(back);
    }
    self.table.forget_again(idx);
    if let Some(slot) = self.table.slot_mut(idx) {
      slot.has_in_turns |= enters;
      slot.send_closed = last;
    }
    if self.side == Side::Server {
      self.has_begun(idx);
    }
    if len == 0 {
      self.marks.set(Mark::CallEmptyItem);
    }
    if is_first && (!enters || self.short_since.is_some()) {
      self.table.waits_untimed(idx);
    }
    self.is_held = false;
    self.table.sync_ready(idx);
    Ok(())
  }

  pub(super) fn finish(&mut self, call: Call) {
    let Some(idx) = self.table.resolve(call) else {
      return;
    };
    let mut enqueue = false;
    if let Some(slot) = self.table.slot_mut(idx) {
      if slot.state.is_over() || slot.send_closed {
        return;
      }
      slot.send_closed = true;
      if slot.out.is_empty() {
        slot.owes_end = true;
        enqueue = true;
      } else {
        slot.out.set_end();
      }
    }
    self.table.forget_again(idx);
    if enqueue {
      self.table.sync_small(idx);
    }
  }

  pub(super) fn stop_call(&mut self, call: Call, code: Code) {
    let Some(idx) = self.table.resolve(call) else {
      return;
    };
    match self.side {
      Side::Client
        if self
          .table
          .slot(idx)
          .is_some_and(|slot| slot.state.is_over()) =>
      {
        self.let_go_of(idx);
      }
      Side::Client => self.end_call(idx, EndCall::ClientStop { code }),
      Side::Server => {
        let Some(state) = self.table.slot(idx).map(|s| s.state) else {
          return;
        };
        match state {
          CallState::Answerer(Answerer::Asked) => self.stop_request(idx, code),
          CallState::Answerer(Answerer::Over) => {
            self.end_recv_half(idx, true);
            self.try_free_place(idx);
          }
          _ => {}
        }
      }
    }
  }

  /// Ends an open request at a server, telling the caller to stop sending it.
  fn stop_request(&mut self, idx: usize, code: Code) {
    self
      .table
      .set_state(idx, CallState::Answerer(Answerer::Enough));
    self.end_recv_half(idx, true);
    if let Some(slot) = self.table.slot_mut(idx) {
      slot.owes_stop = Some(code);
    }
    self.table.sync_small(idx);
  }

  /// A caller wants nothing more of a call that is over. What the peer is still told of it, and why,
  /// stays as it is.
  fn let_go_of(&mut self, idx: usize) {
    self.marks.set(Mark::CallLetGo);
    self.table.change_kept(idx, |slot| {
      slot.stopped_by_program = true;
      slot.line.clear_all(&mut self.own);
    });
    self.table.clear_events(idx);
    self.try_free_place(idx);
  }

  pub(super) fn begin(&mut self, call: Call) -> bool {
    let Some(idx) = self.table.resolve(call) else {
      return false;
    };
    let slot = self.table.slot(idx);
    if slot.is_none_or(|slot| slot.state.is_over() || slot.send_closed) {
      return false;
    }
    self.has_begun(idx);
    self.table.set_handler_runs(idx, true);
    true
  }

  /// Somebody works on this call, or its answer has begun.
  fn has_begun(&mut self, idx: usize) {
    if self.table.slot(idx).is_some_and(|slot| slot.has_begun) {
      return;
    }
    self.table.change_kept(idx, |slot| {
      slot.has_begun = true;
      slot.kept_head = None;
      if slot.is_subscription {
        slot.deadline = None;
      }
    });
  }

  pub(super) fn fail(&mut self, call: Call, failure: &Failure<'_>, when: When) {
    let Some(idx) = self.table.resolve(call) else {
      return;
    };
    let (is_over, send_closed, has_begun, queue_empty) = match self.table.slot(idx) {
      Some(slot) => (
        slot.state.is_over(),
        slot.send_closed,
        slot.has_begun,
        slot.out.is_empty(),
      ),
      None => return,
    };
    if is_over {
      return;
    }
    if when == When::Behind && send_closed {
      return;
    }

    let owed = self.encode_failure(failure, !has_begun);
    match when {
      When::Now => self.end_call(idx, EndCall::ServerProgramFail(owed)),
      When::Behind => {
        if let Some(slot) = self.table.slot_mut(idx) {
          slot.send_closed = true;
          if queue_empty {
            slot.owes_fail = Some(owed);
          } else {
            slot.out.set_fail(owed);
          }
        }
        self.table.forget_again(idx);
        if queue_empty {
          self.table.sync_small(idx);
        }
      }
    }
  }

  pub(super) fn over_call(&mut self, call: Call) {
    let Some(idx) = self.table.resolve(call) else {
      return;
    };
    self.table.set_handler_runs(idx, false);
    let needs_internal = self.table.change_kept(idx, |slot| {
      slot.over_called = true;
      slot.line.clear_all(&mut self.own);
      !slot.state.is_over() && !slot.send_closed
    });
    let Some(needs_internal) = needs_internal else {
      return;
    };
    self.table.close_window(idx);
    self.table.clear_events(idx);
    if needs_internal {
      self.marks.set(Mark::CallOverInternal);
      let not_begun = self.table.slot(idx).is_some_and(|s| !s.has_begun);
      self.end_call(
        idx,
        EndCall::ServerProgramFail(OwedFail::Bare {
          code: Code::INTERNAL,
          not_begun,
          after: None,
        }),
      );
    } else {
      if matches!(
        self.table.slot(idx).map(|slot| slot.state),
        Some(CallState::Answerer(Answerer::Asked))
      ) {
        self.stop_request(idx, Code::DONE);
      }
      self.try_free_place(idx);
    }
  }

  /// Encodes a program `Failure` with the machine's own `not_begun` mark.
  ///
  /// Invalid failures (`code == 0` or longer than `MAX_BODY`) fall back to `INTERNAL`; memory
  /// refusal falls back to the code with the mark and the time to come back after.
  fn encode_failure(&mut self, failure: &Failure<'_>, not_begun: bool) -> OwedFail {
    let mut effective = *failure;
    effective.not_begun = not_begun;

    let len = effective.encoded_len();
    if effective.code.raw() == 0 || len > MAX_BODY as usize {
      self.marks.set(Mark::CallFailFallback);
      return OwedFail::Bare {
        code: Code::INTERNAL,
        not_begun,
        after: None,
      };
    }

    if len <= SMALL {
      let mut raw = [0u8; SMALL];
      if let Ok(written) = effective.write(&mut raw) {
        let mut few = Few::new();
        few.push(raw.get(..written).unwrap_or_default());
        return OwedFail::Small(few);
      }
      self.marks.set(Mark::CallFailFallback);
      return OwedFail::Bare {
        code: Code::INTERNAL,
        not_begun,
        after: None,
      };
    }

    match self.own.buffer(len) {
      Ok(mut buffer) => {
        if buffer.fill(len, |out| effective.write(out)).is_ok() {
          OwedFail::Long(buffer)
        } else {
          self.own.release(buffer);
          self.marks.set(Mark::CallFailFallback);
          OwedFail::Bare {
            code: Code::INTERNAL,
            not_begun,
            after: None,
          }
        }
      }
      Err(NoMemory) => {
        self.marks.set(Mark::CallFailFallback);
        OwedFail::Bare {
          code: effective.code,
          not_begun,
          after: effective.after,
        }
      }
    }
  }
}

/// Encodes an outgoing `OPEN` head into shared [`Octets`] through [`Memory`](crate::Memory).
fn encode_head<P: Parts>(
  own: &mut crate::memory::Own<P>,
  head: &Head<'_>,
) -> Result<Octets<P>, Refused> {
  let len = head.encoded_len();
  if len > MAX_BODY as usize {
    return Err(Refused::TooLong);
  }
  if len <= 256 {
    let mut raw = [0u8; 256];
    let written = head.write(&mut raw).map_err(|err| match err {
      WriteError::TooLong => Refused::TooLong,
      WriteError::Protocol | WriteError::NoRoom => Refused::NotSaid,
    })?;
    own
      .store_octets(raw.get(..written).unwrap_or_default())
      .map_err(|NoMemory| Refused::NoMemory)
  } else {
    encode_large_head(own, head, len)
  }
}

#[inline(never)]
fn encode_large_head<P: Parts>(
  own: &mut crate::memory::Own<P>,
  head: &Head<'_>,
  len: usize,
) -> Result<Octets<P>, Refused> {
  let mut raw = [0u8; MAX_BODY as usize];
  let written = head
    .write(raw.get_mut(..len).unwrap_or_default())
    .map_err(|err| match err {
      WriteError::TooLong => Refused::TooLong,
      WriteError::Protocol | WriteError::NoRoom => Refused::NotSaid,
    })?;
  own
    .store_octets(raw.get(..written).unwrap_or_default())
    .map_err(|NoMemory| Refused::NoMemory)
}
