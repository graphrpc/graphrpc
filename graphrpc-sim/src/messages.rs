//! Ordered, lossless, message-bordered simulator (modeling WebSocket message boundaries via
//! [`Input::Octets`], [`Input::Border`], and [`Input::End`]).

use core::time::Duration;
use std::collections::VecDeque;

use crate::{
  EndReason, EndStatus, EndTrace, Input, InputNeed, Instant, Left, Machine, MemoryGate,
  MessageBreakTrace, MessageTrace, OutputNeed, ProgramAction, ProgramTrace, ReadPauseTrace, Rng,
  Side, SimError, SimErrorKind, SimReport, SweepSummary, TimeJumpTrace, Took, TraceEvent,
  TraceKind,
  rules::{
    Obligations, PeerHold, alloc_scratch, check_machines, compare_runs, draw_program_action,
    left_still_produces, owed_reason, random_duration, reject_post_done_output,
  },
};

/// Configuration for [`MessageSim`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MessageConfig {
  max_steps: usize,
  max_message_len: usize,
  min_delay: Duration,
  max_delay: Duration,
  slow_read_chance_pct: u32,
  max_read_pause: Duration,
  break_after_messages: Option<usize>,
}

impl MessageConfig {
  /// Default maximum simulation steps before returning [`SimErrorKind::StepLimitExceeded`].
  pub const DEFAULT_MAX_STEPS: usize = 100_000;

  /// Default maximum message size in octets (32 KiB).
  pub const DEFAULT_MAX_MESSAGE_LEN: usize = 32 * 1024;

  /// Creates default message-bordered simulation settings.
  pub const fn new() -> Self {
    Self {
      max_steps: Self::DEFAULT_MAX_STEPS,
      max_message_len: Self::DEFAULT_MAX_MESSAGE_LEN,
      min_delay: Duration::ZERO,
      max_delay: Duration::from_millis(5),
      slow_read_chance_pct: 15,
      max_read_pause: Duration::from_millis(10),
      break_after_messages: None,
    }
  }

  /// Sets the maximum number of simulation steps.
  #[must_use]
  pub const fn with_max_steps(mut self, max_steps: usize) -> Self {
    self.max_steps = max_steps;
    self
  }

  /// Sets the maximum message size offered to `output` (clamped to at least 1).
  #[must_use]
  pub const fn with_max_message_len(mut self, max_message_len: usize) -> Self {
    self.max_message_len = if max_message_len == 0 {
      1
    } else {
      max_message_len
    };
    self
  }

  /// Sets the inclusive transit delay range per whole message without reordering.
  #[must_use]
  pub const fn with_delay_range(mut self, min_delay: Duration, max_delay: Duration) -> Self {
    self.min_delay = min_delay;
    self.max_delay = max_delay;
    self
  }

  /// Sets the percentage chance (`0..=100`) that a reader pauses between messages.
  #[must_use]
  pub const fn with_slow_read_chance_pct(mut self, percent: u32) -> Self {
    self.slow_read_chance_pct = if percent > 100 { 100 } else { percent };
    self
  }

  /// Sets the maximum duration of a simulated read or program pause.
  #[must_use]
  pub const fn with_max_read_pause(mut self, max_read_pause: Duration) -> Self {
    self.max_read_pause = max_read_pause;
    self
  }

  /// Configures the carrier to break after `count` total transmitted messages.
  #[must_use]
  pub const fn with_break_after_messages(mut self, count: Option<usize>) -> Self {
    self.break_after_messages = count;
    self
  }

  /// Returns the configured maximum message size in octets.
  pub const fn max_message_len(&self) -> usize {
    self.max_message_len
  }
}

impl Default for MessageConfig {
  fn default() -> Self {
    Self::new()
  }
}

struct InFlightMessage {
  deliver_at: Instant,
  bytes: Vec<u8>,
}

struct MessageDirection {
  in_flight: VecDeque<InFlightMessage>,
  last_deliver_at: Option<Instant>,
  ready: VecDeque<Vec<u8>>,
  border_pending: bool,
  read_paused_until: Option<Instant>,
  sender_closed: bool,
  eof_delivered: bool,
  receiver_closed: bool,
}

impl MessageDirection {
  fn new() -> Self {
    Self {
      in_flight: VecDeque::new(),
      last_deliver_at: None,
      ready: VecDeque::new(),
      border_pending: false,
      read_paused_until: None,
      sender_closed: false,
      eof_delivered: false,
      receiver_closed: false,
    }
  }

  fn push_in_flight(&mut self, deliver_at: Instant, bytes: Vec<u8>) {
    if bytes.is_empty() || self.receiver_closed {
      return;
    }

    let ordered_at = match self.last_deliver_at {
      Some(prev) if prev > deliver_at => prev,
      _ => deliver_at,
    };
    self.last_deliver_at = Some(ordered_at);
    self.in_flight.push_back(InFlightMessage {
      deliver_at: ordered_at,
      bytes,
    });
  }

  fn deliver_due(&mut self, now: Instant) {
    while let Some(front) = self.in_flight.front() {
      if front.deliver_at > now {
        break;
      }

      if let Some(msg) = self.in_flight.pop_front()
        && !self.receiver_closed
      {
        self.ready.push_back(msg.bytes);
      }
    }

    if let Some(until) = self.read_paused_until
      && until <= now
    {
      self.read_paused_until = None;
    }
  }

  fn can_deliver_border(&self, now: Instant, hold: &PeerHold) -> bool {
    self.border_pending
      && !hold.input_paused
      && !hold.need_more
      && !self.receiver_closed
      && self.read_paused_until.is_none_or(|until| until <= now)
  }

  fn can_read_message(&self, now: Instant, hold: &PeerHold) -> bool {
    !self.border_pending
      && !self.ready.is_empty()
      && !hold.input_paused
      && !hold.need_more
      && !self.receiver_closed
      && self.read_paused_until.is_none_or(|until| until <= now)
  }

  fn can_deliver_eof(&self, now: Instant, hold: &PeerHold) -> bool {
    !self.border_pending
      && self.sender_closed
      && !self.eof_delivered
      && !hold.input_paused
      && !self.receiver_closed
      && self.in_flight.is_empty()
      && self.ready.is_empty()
      && self.read_paused_until.is_none_or(|until| until <= now)
  }

  fn is_direction_done(&self) -> bool {
    self.eof_delivered || (self.sender_closed && self.receiver_closed)
  }

  fn has_in_flight(&self) -> bool {
    !self.receiver_closed && !self.in_flight.is_empty()
  }

  fn has_ready(&self) -> bool {
    !self.receiver_closed && !self.ready.is_empty()
  }

  fn has_border(&self) -> bool {
    !self.receiver_closed && self.border_pending
  }

  fn has_pending_eof(&self) -> bool {
    self.sender_closed && !self.eof_delivered && !self.receiver_closed
  }

  fn is_paused_blocking(&self, hold: &PeerHold) -> bool {
    hold.input_paused && !self.eof_delivered && !self.receiver_closed
  }

  fn drop_in_flight(&mut self) {
    self.in_flight.clear();
    self.read_paused_until = None;
  }

  fn next_wakeup(&self, now: Instant, hold: &PeerHold) -> Option<Instant> {
    if self.receiver_closed {
      return None;
    }

    let mut best: Option<Instant> = None;

    if let Some(front) = self.in_flight.front()
      && front.deliver_at > now
    {
      best = Some(front.deliver_at);
    }

    if let Some(until) = self.read_paused_until
      && until > now
      && (self.border_pending
        || !self.ready.is_empty()
        || (self.sender_closed && !self.eof_delivered))
      && !hold.input_paused
      && !hold.need_more
    {
      best = Some(match best {
        Some(prev) => prev.min(until),
        None => until,
      });
    }

    best
  }

  fn clear(&mut self) {
    self.in_flight.clear();
    self.ready.clear();
    self.border_pending = false;
    self.read_paused_until = None;
  }
}

#[derive(Clone, Copy)]
enum MsgAction {
  Run(Side),
  Program(Side),
  Output(Side),
  Input(Side),
  Border(Side),
  HalfClose(Side),
  End(Side, EndReason),
}

/// Deterministic ordered message-bordered simulator (modeling WebSocket message boundaries).
///
/// Each non-empty [`Machine::output`] call produces one whole message. Delivery offers the
/// message's octets through [`Input::Octets`] followed by [`Input::Border`] at the exact boundary
/// of that message, and [`Input::End`] when the peer finishes sending.
pub struct MessageSim;

impl MessageSim {
  /// Constructs both machines with a shared [`MemoryGate`] handle and runs them over the
  /// message-bordered carrier.
  ///
  /// # Errors
  ///
  /// Returns the same [`SimError`] cases as [`MessageSim::run`].
  pub fn run_with<C, S, F>(
    seed: u64,
    config: &MessageConfig,
    memory: MemoryGate,
    make: F,
  ) -> Result<(C, S, SimReport), SimError>
  where
    C: Machine,
    S: Machine,
    F: FnOnce(MemoryGate) -> (C, S),
  {
    let (mut client, mut server) = make(memory);
    let report = Self::run(seed, config, &mut client, &mut server)?;
    Ok((client, server, report))
  }

  /// Runs the same `seed` twice with freshly constructed peers and compares final state digests,
  /// marks, and event traces.
  ///
  /// # Errors
  ///
  /// Returns [`SimErrorKind::NonDeterministic`] if the two runs diverge, or any [`SimError`]
  /// returned by [`MessageSim::run`].
  pub fn run_twice<C, S, F>(
    seed: u64,
    config: &MessageConfig,
    mut make: F,
  ) -> Result<SimReport, SimError>
  where
    C: Machine,
    S: Machine,
    F: FnMut() -> (C, S),
  {
    let (mut c1, mut s1) = make();
    let r1 = Self::run(seed, config, &mut c1, &mut s1)?;
    let (mut c2, mut s2) = make();
    let r2 = Self::run(seed, config, &mut c2, &mut s2)?;
    compare_runs(seed, r1, r2)
  }

  /// Runs a sweep of `seeds`, checking machine invariants after every step and returning a
  /// [`SweepSummary`] reporting which bits of `expected_marks` were never set.
  ///
  /// # Errors
  ///
  /// Stops on the first failing seed and returns its [`SimError`].
  pub fn run_seeds<C, S, I, F>(
    seeds: I,
    config: &MessageConfig,
    expected_marks: u128,
    mut make: F,
  ) -> Result<SweepSummary, SimError>
  where
    C: Machine,
    S: Machine,
    I: IntoIterator<Item = u64>,
    F: FnMut(u64) -> (C, S),
  {
    let mut seeds_run = 0usize;
    let mut marks_seen = 0u128;
    for seed in seeds {
      let (mut client, mut server) = make(seed);
      let report = Self::run(seed, config, &mut client, &mut server)?;
      seeds_run += 1;
      marks_seen |= report.marks();
    }
    Ok(SweepSummary::new(seeds_run, marks_seen, expected_marks))
  }

  /// Runs `client` and `server` against each other preserving exact message boundaries.
  ///
  /// # Errors
  ///
  /// - [`SimErrorKind::Hang`] if no action or future timer remains while messages or peer work
  ///   are still owed.
  /// - [`SimErrorKind::StepLimitExceeded`] if `config.max_steps` is reached before completion.
  /// - [`SimErrorKind::InvalidProgress`] if a machine reports writing more octets than the
  ///   message buffer or consuming more octets than the message length.
  pub fn run<C: Machine, S: Machine>(
    seed: u64,
    config: &MessageConfig,
    client: &mut C,
    server: &mut S,
  ) -> Result<SimReport, SimError> {
    let mut rng = Rng::new(seed);
    let mut now = Instant::ZERO;
    let mut steps = 0usize;
    let mut trace = Vec::new();

    let mut c2s = MessageDirection::new();
    let mut s2c = MessageDirection::new();

    let mut client_hold = PeerHold::default();
    let mut server_hold = PeerHold::default();
    let mut client_end_done = false;
    let mut server_end_done = false;
    let mut client_end_pending = false;
    let mut server_end_pending = false;
    let mut client_prog_paused_until: Option<Instant> = None;
    let mut server_prog_paused_until: Option<Instant> = None;

    let mut client_octets: u64 = 0;
    let mut server_octets: u64 = 0;
    let mut total_messages: usize = 0;
    let mut broken = false;
    let mut break_armed_at: Option<usize> = None;

    let mut room_buf = alloc_scratch(config.max_message_len).map_err(|detail| {
      SimError::with_detail(
        SimErrorKind::InvalidProgress,
        seed,
        now,
        0,
        detail,
        Vec::new(),
      )
    })?;
    let max_msg_cap = room_buf.len();
    let mut actions = Vec::with_capacity(12);

    if config.break_after_messages == Some(0) {
      broken = true;
      trace.push(TraceEvent::new(
        now,
        None,
        TraceKind::MessageBreak(MessageBreakTrace::new(0)),
      ));
    }

    check_machines(client.check(), server.check(), seed, now, steps, &trace)?;

    loop {
      c2s.deliver_due(now);
      s2c.deliver_due(now);

      if client_prog_paused_until.is_some_and(|t| t <= now) {
        client_prog_paused_until = None;
      }
      if server_prog_paused_until.is_some_and(|t| t <= now) {
        server_prog_paused_until = None;
      }

      if let Some(at_msg) = break_armed_at
        && !broken
        && c2s.in_flight.is_empty()
        && s2c.in_flight.is_empty()
        && c2s.ready.is_empty()
        && s2c.ready.is_empty()
        && !c2s.border_pending
        && !s2c.border_pending
      {
        broken = true;
        c2s.drop_in_flight();
        s2c.drop_in_flight();
        trace.push(TraceEvent::new(
          now,
          None,
          TraceKind::MessageBreak(MessageBreakTrace::new(at_msg)),
        ));
      }

      actions.clear();

      if !client_end_done && client.due().is_some_and(|t| t.into() <= now) {
        actions.push(MsgAction::Run(Side::Client));
      }
      if !server_end_done && server.due().is_some_and(|t| t.into() <= now) {
        actions.push(MsgAction::Run(Side::Server));
      }
      if !client_end_done && client.can_program_step() && client_prog_paused_until.is_none() {
        actions.push(MsgAction::Program(Side::Client));
      }
      if !server_end_done && server.can_program_step() && server_prog_paused_until.is_none() {
        actions.push(MsgAction::Program(Side::Server));
      }
      if !broken
        && !client_end_done
        && break_armed_at.is_none()
        && !c2s.sender_closed
        && !client_hold.output_idle
      {
        actions.push(MsgAction::Output(Side::Client));
      }
      if !broken
        && !server_end_done
        && break_armed_at.is_none()
        && !s2c.sender_closed
        && !server_hold.output_idle
      {
        actions.push(MsgAction::Output(Side::Server));
      }

      if !client_end_done && s2c.can_deliver_border(now, &client_hold) {
        actions.push(MsgAction::Border(Side::Client));
      } else if !client_end_done && s2c.can_read_message(now, &client_hold) {
        actions.push(MsgAction::Input(Side::Client));
      } else if !broken && !client_end_done && s2c.can_deliver_eof(now, &client_hold) {
        actions.push(MsgAction::HalfClose(Side::Client));
      }

      if !server_end_done && c2s.can_deliver_border(now, &server_hold) {
        actions.push(MsgAction::Border(Side::Server));
      } else if !server_end_done && c2s.can_read_message(now, &server_hold) {
        actions.push(MsgAction::Input(Side::Server));
      } else if !broken && !server_end_done && c2s.can_deliver_eof(now, &server_hold) {
        actions.push(MsgAction::HalfClose(Side::Server));
      }

      let end_reason = if broken {
        Some(EndReason::Broken)
      } else if c2s.is_direction_done() && s2c.is_direction_done() {
        Some(EndReason::Orderly)
      } else {
        None
      };

      if let Some(reason) = end_reason {
        if !client_end_done
          && !s2c.can_deliver_border(now, &client_hold)
          && !s2c.can_read_message(now, &client_hold)
          && (!client_end_pending || client_hold.end_retry_ready)
        {
          actions.push(MsgAction::End(Side::Client, reason));
        }
        if !server_end_done
          && !c2s.can_deliver_border(now, &server_hold)
          && !c2s.can_read_message(now, &server_hold)
          && (!server_end_pending || server_hold.end_retry_ready)
        {
          actions.push(MsgAction::End(Side::Server, reason));
        }
      }

      if actions.is_empty() {
        let mut next_time: Option<Instant> = None;
        let mut consider = |t: Instant| {
          if t > now {
            next_time = Some(match next_time {
              Some(prev) => prev.min(t),
              None => t,
            });
          }
        };

        if !broken {
          if !server_end_done && let Some(t) = c2s.next_wakeup(now, &server_hold) {
            consider(t);
          }
          if !client_end_done && let Some(t) = s2c.next_wakeup(now, &client_hold) {
            consider(t);
          }
        }
        if !client_end_done
          && client.can_program_step()
          && let Some(t) = client_prog_paused_until
        {
          consider(t);
        }
        if !server_end_done
          && server.can_program_step()
          && let Some(t) = server_prog_paused_until
        {
          consider(t);
        }
        if !client_end_done && let Some(t) = client.due() {
          consider(t.into());
        }
        if !server_end_done && let Some(t) = server.due() {
          consider(t.into());
        }

        if let Some(target) = next_time {
          if steps >= config.max_steps {
            return Err(SimError::new(
              SimErrorKind::StepLimitExceeded,
              seed,
              now,
              steps,
              trace,
            ));
          }
          steps += 1;
          trace.push(TraceEvent::new(
            target,
            None,
            TraceKind::TimeJump(TimeJumpTrace::new(now, target)),
          ));
          now = target;
          check_machines(
            if client_end_done {
              Ok(())
            } else {
              client.check()
            },
            if server_end_done {
              Ok(())
            } else {
              server.check()
            },
            seed,
            now,
            steps,
            &trace,
          )?;
          continue;
        }

        // At a break, only messages still in flight are lost; messages or borders already
        // ready stay queued so they must be consumed or reported as a hang.
        if let Some(at_msg) = break_armed_at
          && !broken
        {
          broken = true;
          c2s.drop_in_flight();
          s2c.drop_in_flight();
          trace.push(TraceEvent::new(
            now,
            None,
            TraceKind::MessageBreak(MessageBreakTrace::new(at_msg)),
          ));
          continue;
        }

        let obligations = Obligations {
          client_owed: client.is_owed(),
          server_owed: server.is_owed(),
          client_end_done,
          server_end_done,
          client_end_pending,
          server_end_pending,
          client_paused: s2c.is_paused_blocking(&client_hold)
            && (!broken || s2c.has_ready() || s2c.has_border()),
          server_paused: c2s.is_paused_blocking(&server_hold)
            && (!broken || c2s.has_ready() || c2s.has_border()),
          octets_in_flight: !broken && (c2s.has_in_flight() || s2c.has_in_flight()),
          octets_ready: c2s.has_ready() || s2c.has_ready(),
          border_pending: c2s.has_border() || s2c.has_border(),
          eof_pending: !broken && (c2s.has_pending_eof() || s2c.has_pending_eof()),
          blocked_streams: false,
          signals_pending: false,
        };

        if let Some(why) = owed_reason(&obligations) {
          return Err(SimError::with_detail(
            SimErrorKind::Hang,
            seed,
            now,
            steps,
            why,
            trace,
          ));
        }

        // Once, at the end, check whether either finished peer still produces output.
        let client_left: Left = {
          let mut room = C::Room::from(&mut room_buf[..max_msg_cap]);
          client.output(C::Instant::from(now), &mut room).into()
        };
        reject_post_done_output(
          Side::Client,
          left_still_produces(client_left),
          seed,
          now,
          steps,
          &trace,
        )?;
        let server_left: Left = {
          let mut room = S::Room::from(&mut room_buf[..max_msg_cap]);
          server.output(S::Instant::from(now), &mut room).into()
        };
        reject_post_done_output(
          Side::Server,
          left_still_produces(server_left),
          seed,
          now,
          steps,
          &trace,
        )?;

        return Ok(
          SimReport::new(now, steps, client_octets, server_octets, trace).with_observations(
            client.digest(),
            server.digest(),
            client.marks(),
            server.marks(),
          ),
        );
      }

      if steps >= config.max_steps {
        return Err(SimError::new(
          SimErrorKind::StepLimitExceeded,
          seed,
          now,
          steps,
          trace,
        ));
      }
      steps += 1;

      let idx = rng.range_usize(0, actions.len() - 1);
      match actions[idx] {
        MsgAction::Run(Side::Client) => {
          client.run(C::Instant::from(now));
          client_hold.on_machine_call(client_end_pending);
          trace.push(TraceEvent::new(now, Some(Side::Client), TraceKind::Run));
        }
        MsgAction::Run(Side::Server) => {
          server.run(S::Instant::from(now));
          server_hold.on_machine_call(server_end_pending);
          trace.push(TraceEvent::new(now, Some(Side::Server), TraceKind::Run));
        }
        MsgAction::Program(Side::Client) => {
          let action = draw_program_action(&mut rng);
          client.program_step(C::Instant::from(now), action);
          client_hold.on_machine_call(client_end_pending);
          if matches!(action, ProgramAction::Idle) && !config.max_read_pause.is_zero() {
            let pause = random_duration(&mut rng, Duration::from_nanos(1), config.max_read_pause);
            client_prog_paused_until = Some(now.saturating_add(pause));
          }
          trace.push(TraceEvent::new(
            now,
            Some(Side::Client),
            TraceKind::Program(ProgramTrace::new(action)),
          ));
        }
        MsgAction::Program(Side::Server) => {
          let action = draw_program_action(&mut rng);
          server.program_step(S::Instant::from(now), action);
          server_hold.on_machine_call(server_end_pending);
          if matches!(action, ProgramAction::Idle) && !config.max_read_pause.is_zero() {
            let pause = random_duration(&mut rng, Duration::from_nanos(1), config.max_read_pause);
            server_prog_paused_until = Some(now.saturating_add(pause));
          }
          trace.push(TraceEvent::new(
            now,
            Some(Side::Server),
            TraceKind::Program(ProgramTrace::new(action)),
          ));
        }
        MsgAction::Output(Side::Client) => {
          let cap = max_msg_cap;
          let left: Left = {
            let mut room = C::Room::from(&mut room_buf[..cap]);
            client.output(C::Instant::from(now), &mut room).into()
          };
          if left.written() > cap {
            return Err(SimError::with_detail(
              SimErrorKind::InvalidProgress,
              seed,
              now,
              steps,
              "client output exceeded message buffer capacity",
              trace,
            ));
          }
          let bytes = room_buf[..left.written()].to_vec();
          let sent = bytes.len();
          if sent > 0 {
            client_octets += sent as u64;
            total_messages += 1;
            let deliver_at = now.saturating_add(random_duration(
              &mut rng,
              config.min_delay,
              config.max_delay,
            ));
            c2s.push_in_flight(deliver_at, bytes);
            if config.break_after_messages == Some(total_messages) {
              break_armed_at = Some(total_messages);
            }
          }
          if sent > 0 || !matches!(left.need(), OutputNeed::Idle) {
            client_hold.on_machine_call(client_end_pending);
          }
          match left.need() {
            OutputNeed::More => {}
            OutputNeed::Idle => client_hold.output_idle = true,
            OutputNeed::Closed => {
              c2s.sender_closed = true;
              client_hold.output_idle = true;
            }
          }
          trace.push(TraceEvent::new(
            now,
            Some(Side::Client),
            TraceKind::MessageOutput(MessageTrace::new(sent)),
          ));
        }
        MsgAction::Output(Side::Server) => {
          let cap = max_msg_cap;
          let left: Left = {
            let mut room = S::Room::from(&mut room_buf[..cap]);
            server.output(S::Instant::from(now), &mut room).into()
          };
          if left.written() > cap {
            return Err(SimError::with_detail(
              SimErrorKind::InvalidProgress,
              seed,
              now,
              steps,
              "server output exceeded message buffer capacity",
              trace,
            ));
          }
          let bytes = room_buf[..left.written()].to_vec();
          let sent = bytes.len();
          if sent > 0 {
            server_octets += sent as u64;
            total_messages += 1;
            let deliver_at = now.saturating_add(random_duration(
              &mut rng,
              config.min_delay,
              config.max_delay,
            ));
            s2c.push_in_flight(deliver_at, bytes);
            if config.break_after_messages == Some(total_messages) {
              break_armed_at = Some(total_messages);
            }
          }
          if sent > 0 || !matches!(left.need(), OutputNeed::Idle) {
            server_hold.on_machine_call(server_end_pending);
          }
          match left.need() {
            OutputNeed::More => {}
            OutputNeed::Idle => server_hold.output_idle = true,
            OutputNeed::Closed => {
              s2c.sender_closed = true;
              server_hold.output_idle = true;
            }
          }
          trace.push(TraceEvent::new(
            now,
            Some(Side::Server),
            TraceKind::MessageOutput(MessageTrace::new(sent)),
          ));
        }
        MsgAction::Input(Side::Client) => {
          let mut msg = s2c.ready.pop_front().expect("message ready");
          let msg_len = msg.len();
          let took: Took = client
            .input(C::Instant::from(now), Input::Octets(&mut msg))
            .into();
          if took.taken() > msg_len {
            return Err(SimError::with_detail(
              SimErrorKind::InvalidProgress,
              seed,
              now,
              steps,
              "client input consumed more octets than offered",
              trace,
            ));
          }
          client_hold.on_machine_call(client_end_pending);
          if took.taken() == msg_len {
            s2c.border_pending = true;
          } else {
            msg.drain(..took.taken());
            s2c.ready.push_front(msg);
            if took.taken() == 0 && matches!(took.need(), InputNeed::Ready) {
              client_hold.need_more = true;
            }
          }
          match took.need() {
            InputNeed::Ready => {}
            InputNeed::Paused => client_hold.input_paused = true,
            InputNeed::Closed => {
              s2c.receiver_closed = true;
              s2c.clear();
            }
          }
          trace.push(TraceEvent::new(
            now,
            Some(Side::Client),
            TraceKind::MessageInput(MessageTrace::new(took.taken())),
          ));
        }
        MsgAction::Input(Side::Server) => {
          let mut msg = c2s.ready.pop_front().expect("message ready");
          let msg_len = msg.len();
          let took: Took = server
            .input(S::Instant::from(now), Input::Octets(&mut msg))
            .into();
          if took.taken() > msg_len {
            return Err(SimError::with_detail(
              SimErrorKind::InvalidProgress,
              seed,
              now,
              steps,
              "server input consumed more octets than offered",
              trace,
            ));
          }
          server_hold.on_machine_call(server_end_pending);
          if took.taken() == msg_len {
            c2s.border_pending = true;
          } else {
            msg.drain(..took.taken());
            c2s.ready.push_front(msg);
            if took.taken() == 0 && matches!(took.need(), InputNeed::Ready) {
              server_hold.need_more = true;
            }
          }
          match took.need() {
            InputNeed::Ready => {}
            InputNeed::Paused => server_hold.input_paused = true,
            InputNeed::Closed => {
              c2s.receiver_closed = true;
              c2s.clear();
            }
          }
          trace.push(TraceEvent::new(
            now,
            Some(Side::Server),
            TraceKind::MessageInput(MessageTrace::new(took.taken())),
          ));
        }
        MsgAction::Border(Side::Client) => {
          let took: Took = client.input(C::Instant::from(now), Input::Border).into();
          if took.taken() > 0 {
            return Err(SimError::with_detail(
              SimErrorKind::InvalidProgress,
              seed,
              now,
              steps,
              "client reported consuming octets on Input::Border",
              trace,
            ));
          }
          s2c.border_pending = false;
          client_hold.on_machine_call(client_end_pending);
          match took.need() {
            InputNeed::Ready => {}
            InputNeed::Paused => client_hold.input_paused = true,
            InputNeed::Closed => {
              s2c.receiver_closed = true;
              s2c.clear();
            }
          }
          trace.push(TraceEvent::new(
            now,
            Some(Side::Client),
            TraceKind::MessageBorder,
          ));
          if !s2c.ready.is_empty()
            && !s2c.receiver_closed
            && !config.max_read_pause.is_zero()
            && rng.chance_percent(config.slow_read_chance_pct)
          {
            let pause = random_duration(&mut rng, Duration::from_nanos(1), config.max_read_pause);
            let until = now.saturating_add(pause);
            s2c.read_paused_until = Some(until);
            trace.push(TraceEvent::new(
              now,
              Some(Side::Client),
              TraceKind::ReadPause(ReadPauseTrace::new(until)),
            ));
          }
        }
        MsgAction::Border(Side::Server) => {
          let took: Took = server.input(S::Instant::from(now), Input::Border).into();
          if took.taken() > 0 {
            return Err(SimError::with_detail(
              SimErrorKind::InvalidProgress,
              seed,
              now,
              steps,
              "server reported consuming octets on Input::Border",
              trace,
            ));
          }
          c2s.border_pending = false;
          server_hold.on_machine_call(server_end_pending);
          match took.need() {
            InputNeed::Ready => {}
            InputNeed::Paused => server_hold.input_paused = true,
            InputNeed::Closed => {
              c2s.receiver_closed = true;
              c2s.clear();
            }
          }
          trace.push(TraceEvent::new(
            now,
            Some(Side::Server),
            TraceKind::MessageBorder,
          ));
          if !c2s.ready.is_empty()
            && !c2s.receiver_closed
            && !config.max_read_pause.is_zero()
            && rng.chance_percent(config.slow_read_chance_pct)
          {
            let pause = random_duration(&mut rng, Duration::from_nanos(1), config.max_read_pause);
            let until = now.saturating_add(pause);
            c2s.read_paused_until = Some(until);
            trace.push(TraceEvent::new(
              now,
              Some(Side::Server),
              TraceKind::ReadPause(ReadPauseTrace::new(until)),
            ));
          }
        }
        MsgAction::HalfClose(Side::Client) => {
          let took: Took = client.input(C::Instant::from(now), Input::End).into();
          if took.taken() > 0 {
            return Err(SimError::with_detail(
              SimErrorKind::InvalidProgress,
              seed,
              now,
              steps,
              "client reported consuming octets on Input::End",
              trace,
            ));
          }
          s2c.eof_delivered = true;
          client_hold.on_machine_call(client_end_pending);
          trace.push(TraceEvent::new(
            now,
            Some(Side::Client),
            TraceKind::HalfClose,
          ));
        }
        MsgAction::HalfClose(Side::Server) => {
          let took: Took = server.input(S::Instant::from(now), Input::End).into();
          if took.taken() > 0 {
            return Err(SimError::with_detail(
              SimErrorKind::InvalidProgress,
              seed,
              now,
              steps,
              "server reported consuming octets on Input::End",
              trace,
            ));
          }
          c2s.eof_delivered = true;
          server_hold.on_machine_call(server_end_pending);
          trace.push(TraceEvent::new(
            now,
            Some(Side::Server),
            TraceKind::HalfClose,
          ));
        }
        MsgAction::End(Side::Client, reason) => {
          let ended = client
            .end(C::Instant::from(now), C::End::from(reason))
            .into();
          client_hold.on_machine_call(false);
          match ended.status() {
            EndStatus::Done => {
              client_end_done = true;
              client_end_pending = false;
              client_hold.end_retry_ready = false;
            }
            EndStatus::Pending => {
              client_end_pending = true;
              client_hold.end_retry_ready = false;
            }
          }
          trace.push(TraceEvent::new(
            now,
            Some(Side::Client),
            TraceKind::End(EndTrace::new(reason, ended.status())),
          ));
          check_machines(client.check(), Ok(()), seed, now, steps, &trace)?;
        }
        MsgAction::End(Side::Server, reason) => {
          let ended = server
            .end(S::Instant::from(now), S::End::from(reason))
            .into();
          server_hold.on_machine_call(false);
          match ended.status() {
            EndStatus::Done => {
              server_end_done = true;
              server_end_pending = false;
              server_hold.end_retry_ready = false;
            }
            EndStatus::Pending => {
              server_end_pending = true;
              server_hold.end_retry_ready = false;
            }
          }
          trace.push(TraceEvent::new(
            now,
            Some(Side::Server),
            TraceKind::End(EndTrace::new(reason, ended.status())),
          ));
          check_machines(Ok(()), server.check(), seed, now, steps, &trace)?;
        }
      }

      check_machines(
        if client_end_done {
          Ok(())
        } else {
          client.check()
        },
        if server_end_done {
          Ok(())
        } else {
          server.check()
        },
        seed,
        now,
        steps,
        &trace,
      )?;
    }
  }
}
