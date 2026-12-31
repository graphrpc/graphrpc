//! Ordered, lossless, seeded pipe simulator between two [`Machine`] peers, with configurable
//! line rate, delay, maximum held octets, half-close, orderly end, break at any octet, and
//! seed-driven program steps.

use core::time::Duration;
use std::collections::VecDeque;

use crate::{
  EndReason, EndStatus, EndTrace, Input, InputNeed, InputTrace, Instant, Left, Machine, MemoryGate,
  OutputNeed, OutputTrace, PipeBreakTrace, ProgramAction, ProgramTrace, ReadPauseTrace, Rng, Side,
  SimError, SimErrorKind, SimReport, SweepSummary, TimeJumpTrace, Took, TraceEvent, TraceKind,
  rules::{
    Obligations, PeerHold, alloc_scratch, check_machines, compare_runs, draw_program_action,
    duration_from_nanos_u128, left_still_produces, owed_reason, random_duration,
    reject_post_done_output,
  },
};

/// Configuration for [`PipeSim`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PipeConfig {
  max_steps: usize,
  max_chunk: usize,
  max_write_room: usize,
  rate_bytes_per_sec: Option<u64>,
  min_delay: Duration,
  max_delay: Duration,
  max_held: Option<usize>,
  slow_read_chance_pct: u32,
  max_read_pause: Duration,
  break_after_octets: Option<u64>,
}

impl PipeConfig {
  /// Default maximum simulation steps before returning [`SimErrorKind::StepLimitExceeded`].
  pub const DEFAULT_MAX_STEPS: usize = 100_000;

  /// Default maximum octets delivered in a single `input` piece.
  pub const DEFAULT_MAX_CHUNK: usize = 64;

  /// Default maximum output room capacity offered in a single `output` call.
  pub const DEFAULT_MAX_WRITE_ROOM: usize = 256;

  /// Creates default pipe simulation settings.
  pub const fn new() -> Self {
    Self {
      max_steps: Self::DEFAULT_MAX_STEPS,
      max_chunk: Self::DEFAULT_MAX_CHUNK,
      max_write_room: Self::DEFAULT_MAX_WRITE_ROOM,
      rate_bytes_per_sec: None,
      min_delay: Duration::ZERO,
      max_delay: Duration::from_millis(5),
      max_held: None,
      slow_read_chance_pct: 15,
      max_read_pause: Duration::from_millis(10),
      break_after_octets: None,
    }
  }

  /// Creates a paced pipe configuration with a fixed line rate (in bits per second), one-way
  /// propagation `delay`, and maximum buffered octets per direction `max_held` (for example
  /// `100_000_000` bit/s, `20 ms`, `32 * 1024`).
  pub const fn paced(rate_bits_per_sec: u64, delay: Duration, max_held: usize) -> Self {
    Self::new()
      .with_rate_bits_per_sec(Some(rate_bits_per_sec))
      .with_delay(delay)
      .with_max_held(Some(max_held))
  }

  /// Sets the maximum number of simulation steps.
  #[must_use]
  pub const fn with_max_steps(mut self, max_steps: usize) -> Self {
    self.max_steps = max_steps;
    self
  }

  /// Sets the maximum octets offered per `input` call (clamped to at least 1).
  #[must_use]
  pub const fn with_max_chunk(mut self, max_chunk: usize) -> Self {
    self.max_chunk = if max_chunk == 0 { 1 } else { max_chunk };
    self
  }

  /// Sets the maximum output room size offered per `output` call (clamped to at least 1).
  #[must_use]
  pub const fn with_max_write_room(mut self, max_write_room: usize) -> Self {
    self.max_write_room = if max_write_room == 0 {
      1
    } else {
      max_write_room
    };
    self
  }

  /// Sets the per-direction line rate in bytes per second (`Some(0)` is clamped to `Some(1)`).
  #[must_use]
  pub const fn with_rate_bytes_per_sec(mut self, rate: Option<u64>) -> Self {
    self.rate_bytes_per_sec = match rate {
      Some(0) => Some(1),
      other => other,
    };
    self
  }

  /// Sets the per-direction line rate in bits per second (converted to bytes/sec, clamped to at
  /// least 1 byte/sec when `Some`).
  #[must_use]
  pub const fn with_rate_bits_per_sec(mut self, bits_per_sec: Option<u64>) -> Self {
    self.rate_bytes_per_sec = match bits_per_sec {
      Some(bps) => {
        let bytes = bps / 8;
        Some(if bytes == 0 { 1 } else { bytes })
      }
      None => None,
    };
    self
  }

  /// Sets a fixed one-way propagation delay for octets traversing the pipe.
  #[must_use]
  pub const fn with_delay(mut self, delay: Duration) -> Self {
    self.min_delay = delay;
    self.max_delay = delay;
    self
  }

  /// Sets the inclusive delay range for octets traversing the pipe without reordering.
  #[must_use]
  pub const fn with_delay_range(mut self, min_delay: Duration, max_delay: Duration) -> Self {
    self.min_delay = min_delay;
    self.max_delay = max_delay;
    self
  }

  /// Sets the maximum number of octets the pipe may hold per direction (in-flight plus unread
  /// ready octets). `Some(0)` is clamped to `Some(1)`.
  #[must_use]
  pub const fn with_max_held(mut self, max_held: Option<usize>) -> Self {
    self.max_held = match max_held {
      Some(0) => Some(1),
      other => other,
    };
    self
  }

  /// Sets the percentage chance (`0..=100`) that a reader temporarily pauses after reading.
  #[must_use]
  pub const fn with_slow_read_chance_pct(mut self, percent: u32) -> Self {
    self.slow_read_chance_pct = if percent > 100 { 100 } else { percent };
    self
  }

  /// Sets the maximum duration of a simulated read or program stall.
  #[must_use]
  pub const fn with_max_read_pause(mut self, max_read_pause: Duration) -> Self {
    self.max_read_pause = max_read_pause;
    self
  }

  /// Configures the pipe to break after `octets` total transmitted octets across the pipe.
  #[must_use]
  pub const fn with_break_after_octets(mut self, octets: Option<u64>) -> Self {
    self.break_after_octets = octets;
    self
  }

  /// Returns the configured step limit.
  pub const fn max_steps(&self) -> usize {
    self.max_steps
  }

  /// Returns the configured maximum input chunk size.
  pub const fn max_chunk(&self) -> usize {
    self.max_chunk
  }

  /// Returns the configured maximum output room size.
  pub const fn max_write_room(&self) -> usize {
    self.max_write_room
  }

  /// Returns the configured per-direction line rate in bytes per second, if any.
  pub const fn rate_bytes_per_sec(&self) -> Option<u64> {
    self.rate_bytes_per_sec
  }

  /// Returns the configured minimum transit delay.
  pub const fn min_delay(&self) -> Duration {
    self.min_delay
  }

  /// Returns the configured maximum transit delay.
  pub const fn max_delay(&self) -> Duration {
    self.max_delay
  }

  /// Returns the configured maximum octets held per direction, if any.
  pub const fn max_held(&self) -> Option<usize> {
    self.max_held
  }

  /// Returns the configured slow-read pause chance (`0..=100`).
  pub const fn slow_read_chance_pct(&self) -> u32 {
    self.slow_read_chance_pct
  }

  /// Returns the configured maximum read pause duration.
  pub const fn max_read_pause(&self) -> Duration {
    self.max_read_pause
  }

  /// Returns the configured octet offset at which the pipe breaks, if any.
  pub const fn break_after_octets(&self) -> Option<u64> {
    self.break_after_octets
  }
}

impl Default for PipeConfig {
  fn default() -> Self {
    Self::new()
  }
}

struct InFlightChunk {
  deliver_at: Instant,
  bytes: Vec<u8>,
}

struct Direction {
  in_flight: VecDeque<InFlightChunk>,
  in_flight_bytes: usize,
  wire_free_at: Instant,
  last_deliver_at: Option<Instant>,
  ready: VecDeque<u8>,
  read_paused_until: Option<Instant>,
  sender_closed: bool,
  eof_delivered: bool,
  receiver_input_closed: bool,
}

impl Direction {
  fn new() -> Self {
    Self {
      in_flight: VecDeque::new(),
      in_flight_bytes: 0,
      wire_free_at: Instant::ZERO,
      last_deliver_at: None,
      ready: VecDeque::new(),
      read_paused_until: None,
      sender_closed: false,
      eof_delivered: false,
      receiver_input_closed: false,
    }
  }

  fn held_bytes(&self) -> usize {
    self.in_flight_bytes + self.ready.len()
  }

  fn remaining_capacity(&self, max_held: Option<usize>) -> usize {
    match max_held {
      Some(limit) => limit.saturating_sub(self.held_bytes()),
      None => usize::MAX,
    }
  }

  fn push_in_flight(&mut self, now: Instant, rng: &mut Rng, config: &PipeConfig, bytes: Vec<u8>) {
    if bytes.is_empty() || self.receiver_input_closed {
      return;
    }

    let send_done = if let Some(rate) = config.rate_bytes_per_sec {
      let start = now.max(self.wire_free_at);
      let nanos = ((bytes.len() as u128) * 1_000_000_000).div_ceil(rate as u128);
      let dur = duration_from_nanos_u128(nanos);
      let done = start.saturating_add(dur);
      self.wire_free_at = done;
      done
    } else {
      now
    };

    let delay = random_duration(rng, config.min_delay, config.max_delay);
    let deliver_at = send_done.saturating_add(delay);

    // Preserve strict FIFO ordering: never deliver a later chunk before an earlier one.
    let ordered_at = match self.last_deliver_at {
      Some(prev) if prev > deliver_at => prev,
      _ => deliver_at,
    };
    self.last_deliver_at = Some(ordered_at);
    self.in_flight_bytes += bytes.len();
    self.in_flight.push_back(InFlightChunk {
      deliver_at: ordered_at,
      bytes,
    });
  }

  fn deliver_due(&mut self, now: Instant) {
    while let Some(front) = self.in_flight.front() {
      if front.deliver_at > now {
        break;
      }

      if let Some(chunk) = self.in_flight.pop_front() {
        self.in_flight_bytes -= chunk.bytes.len();
        if !self.receiver_input_closed {
          self.ready.extend(chunk.bytes);
        }
      }
    }

    if let Some(until) = self.read_paused_until
      && until <= now
    {
      self.read_paused_until = None;
    }
  }

  fn can_read_bytes(&self, now: Instant, max_chunk: usize, hold: &PeerHold) -> bool {
    !self.ready.is_empty()
      && !hold.input_paused
      && !self.receiver_input_closed
      && self.ready.len().min(max_chunk) >= hold.min_offer_needed
      && self.read_paused_until.is_none_or(|until| until <= now)
  }

  fn can_deliver_eof(&self, now: Instant, hold: &PeerHold) -> bool {
    self.sender_closed
      && !self.eof_delivered
      && !hold.input_paused
      && !self.receiver_input_closed
      && self.in_flight.is_empty()
      && self.ready.is_empty()
      && self.read_paused_until.is_none_or(|until| until <= now)
  }

  fn is_direction_done(&self) -> bool {
    self.eof_delivered || (self.sender_closed && self.receiver_input_closed)
  }

  fn has_in_flight(&self) -> bool {
    !self.receiver_input_closed && !self.in_flight.is_empty()
  }

  fn has_ready(&self) -> bool {
    !self.receiver_input_closed && !self.ready.is_empty()
  }

  fn has_pending_eof(&self) -> bool {
    self.sender_closed && !self.eof_delivered && !self.receiver_input_closed
  }

  fn is_paused_blocking(&self, hold: &PeerHold) -> bool {
    hold.input_paused && !self.eof_delivered && !self.receiver_input_closed
  }

  fn next_wakeup(&self, now: Instant, max_chunk: usize, hold: &PeerHold) -> Option<Instant> {
    if self.receiver_input_closed {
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
      && ((!self.ready.is_empty() && self.ready.len().min(max_chunk) >= hold.min_offer_needed)
        || (self.sender_closed && !self.eof_delivered))
      && !hold.input_paused
    {
      best = Some(match best {
        Some(prev) => prev.min(until),
        None => until,
      });
    }

    best
  }

  fn drop_in_flight(&mut self) {
    self.in_flight.clear();
    self.in_flight_bytes = 0;
    self.read_paused_until = None;
  }

  fn clear(&mut self) {
    self.in_flight.clear();
    self.in_flight_bytes = 0;
    self.ready.clear();
    self.read_paused_until = None;
  }
}

#[derive(Clone, Copy)]
enum PipeAction {
  RunClient,
  RunServer,
  ProgramClient,
  ProgramServer,
  OutputClient,
  OutputServer,
  InputClient,
  InputServer,
  HalfCloseClient,
  HalfCloseServer,
  EndClient(EndReason),
  EndServer(EndReason),
}

/// Deterministic ordered-pipe simulator connecting two [`Machine`] peers.
pub struct PipeSim;

impl PipeSim {
  /// Constructs both machines with a shared [`MemoryGate`] handle and runs them over the pipe.
  ///
  /// # Errors
  ///
  /// Returns the same [`SimError`] cases as [`PipeSim::run`].
  pub fn run_with<C, S, F>(
    seed: u64,
    config: &PipeConfig,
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
  /// returned by [`PipeSim::run`].
  pub fn run_twice<C, S, F>(
    seed: u64,
    config: &PipeConfig,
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
    config: &PipeConfig,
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

  /// Runs `client` and `server` against each other over an ordered lossless pipe driven by `seed`.
  ///
  /// Equal `seed` and `config` with deterministic machines produce identical [`SimReport::trace`]
  /// lists.
  ///
  /// # Errors
  ///
  /// - [`SimErrorKind::Hang`] if no action or future timer can run while octets or peer work
  ///   remain owed.
  /// - [`SimErrorKind::StepLimitExceeded`] if `config.max_steps()` is reached before completion.
  /// - [`SimErrorKind::InvalidProgress`] if a machine reports consuming more octets than offered
  ///   or writing more octets than fit in the output room.
  pub fn run<C: Machine, S: Machine>(
    seed: u64,
    config: &PipeConfig,
    client: &mut C,
    server: &mut S,
  ) -> Result<SimReport, SimError> {
    let mut rng = Rng::new(seed);
    let mut now = Instant::ZERO;
    let mut steps = 0usize;
    let mut trace = Vec::new();

    let mut c2s = Direction::new();
    let mut s2c = Direction::new();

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
    let mut total_octets: u64 = 0;
    let mut pipe_broken = false;
    let mut break_armed_at: Option<u64> = None;

    let mut room_buf = alloc_scratch(config.max_write_room).map_err(|detail| {
      SimError::with_detail(
        SimErrorKind::InvalidProgress,
        seed,
        now,
        0,
        detail,
        Vec::new(),
      )
    })?;
    let mut input_buf = alloc_scratch(config.max_chunk).map_err(|detail| {
      SimError::with_detail(
        SimErrorKind::InvalidProgress,
        seed,
        now,
        0,
        detail,
        Vec::new(),
      )
    })?;
    let max_write_cap = room_buf.len();
    let max_chunk_cap = input_buf.len();
    let mut actions = Vec::with_capacity(12);

    if config.break_after_octets == Some(0) {
      pipe_broken = true;
      trace.push(TraceEvent::new(
        now,
        None,
        TraceKind::PipeBreak(PipeBreakTrace::new(0)),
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

      if let Some(at_octet) = break_armed_at
        && !pipe_broken
        && c2s.in_flight.is_empty()
        && s2c.in_flight.is_empty()
        && c2s.ready.is_empty()
        && s2c.ready.is_empty()
      {
        pipe_broken = true;
        c2s.drop_in_flight();
        s2c.drop_in_flight();
        trace.push(TraceEvent::new(
          now,
          None,
          TraceKind::PipeBreak(PipeBreakTrace::new(at_octet)),
        ));
      }

      actions.clear();

      if !client_end_done && client.due().is_some_and(|t| t.into() <= now) {
        actions.push(PipeAction::RunClient);
      }

      if !server_end_done && server.due().is_some_and(|t| t.into() <= now) {
        actions.push(PipeAction::RunServer);
      }

      if !client_end_done && client.can_program_step() && client_prog_paused_until.is_none() {
        actions.push(PipeAction::ProgramClient);
      }

      if !server_end_done && server.can_program_step() && server_prog_paused_until.is_none() {
        actions.push(PipeAction::ProgramServer);
      }

      if !pipe_broken
        && !client_end_done
        && break_armed_at.is_none()
        && !c2s.sender_closed
        && !client_hold.output_idle
        && c2s.remaining_capacity(config.max_held) > 0
      {
        actions.push(PipeAction::OutputClient);
      }

      if !pipe_broken
        && !server_end_done
        && break_armed_at.is_none()
        && !s2c.sender_closed
        && !server_hold.output_idle
        && s2c.remaining_capacity(config.max_held) > 0
      {
        actions.push(PipeAction::OutputServer);
      }

      if !client_end_done && s2c.can_read_bytes(now, max_chunk_cap, &client_hold) {
        actions.push(PipeAction::InputClient);
      } else if !pipe_broken && !client_end_done && s2c.can_deliver_eof(now, &client_hold) {
        actions.push(PipeAction::HalfCloseClient);
      }

      if !server_end_done && c2s.can_read_bytes(now, max_chunk_cap, &server_hold) {
        actions.push(PipeAction::InputServer);
      } else if !pipe_broken && !server_end_done && c2s.can_deliver_eof(now, &server_hold) {
        actions.push(PipeAction::HalfCloseServer);
      }

      let end_reason = if pipe_broken {
        Some(EndReason::Broken)
      } else if c2s.is_direction_done() && s2c.is_direction_done() {
        Some(EndReason::Orderly)
      } else {
        None
      };

      if let Some(reason) = end_reason {
        if !client_end_done
          && !s2c.can_read_bytes(now, max_chunk_cap, &client_hold)
          && (!client_end_pending || client_hold.end_retry_ready)
        {
          actions.push(PipeAction::EndClient(reason));
        }

        if !server_end_done
          && !c2s.can_read_bytes(now, max_chunk_cap, &server_hold)
          && (!server_end_pending || server_hold.end_retry_ready)
        {
          actions.push(PipeAction::EndServer(reason));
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

        if !pipe_broken {
          if !server_end_done && let Some(t) = c2s.next_wakeup(now, max_chunk_cap, &server_hold) {
            consider(t);
          }
          if !client_end_done && let Some(t) = s2c.next_wakeup(now, max_chunk_cap, &client_hold) {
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

        // At a break, only octets still in flight are lost; octets that already arrived in
        // `ready` stay there so they must either be taken or reported as a hang.
        if let Some(at_octet) = break_armed_at
          && !pipe_broken
        {
          pipe_broken = true;
          c2s.drop_in_flight();
          s2c.drop_in_flight();
          trace.push(TraceEvent::new(
            now,
            None,
            TraceKind::PipeBreak(PipeBreakTrace::new(at_octet)),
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
          client_paused: s2c.is_paused_blocking(&client_hold) && (!pipe_broken || s2c.has_ready()),
          server_paused: c2s.is_paused_blocking(&server_hold) && (!pipe_broken || c2s.has_ready()),
          octets_in_flight: !pipe_broken && (c2s.has_in_flight() || s2c.has_in_flight()),
          octets_ready: c2s.has_ready() || s2c.has_ready(),
          border_pending: false,
          eof_pending: !pipe_broken && (c2s.has_pending_eof() || s2c.has_pending_eof()),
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
          let mut room = C::Room::from(&mut room_buf[..max_write_cap]);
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
          let mut room = S::Room::from(&mut room_buf[..max_write_cap]);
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
        PipeAction::RunClient => {
          client.run(C::Instant::from(now));
          client_hold.on_machine_call(client_end_pending);
          trace.push(TraceEvent::new(now, Some(Side::Client), TraceKind::Run));
        }
        PipeAction::RunServer => {
          server.run(S::Instant::from(now));
          server_hold.on_machine_call(server_end_pending);
          trace.push(TraceEvent::new(now, Some(Side::Server), TraceKind::Run));
        }
        PipeAction::ProgramClient => {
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
        PipeAction::ProgramServer => {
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
        PipeAction::OutputClient => {
          let max_cap = max_write_cap.min(c2s.remaining_capacity(config.max_held));
          let cap = rng.range_usize(1, max_cap);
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
              "client output exceeded room capacity",
              trace,
            ));
          }
          let mut bytes = room_buf[..left.written()].to_vec();
          if let Some(limit) = config.break_after_octets {
            let remaining =
              usize::try_from(limit.saturating_sub(total_octets)).unwrap_or(usize::MAX);
            if bytes.len() >= remaining {
              bytes.truncate(remaining);
              break_armed_at = Some(limit);
            }
          }
          let sent = bytes.len();
          client_octets += sent as u64;
          total_octets += sent as u64;
          c2s.push_in_flight(now, &mut rng, config, bytes);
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
            TraceKind::Output(OutputTrace::new(sent, left.need())),
          ));
        }
        PipeAction::OutputServer => {
          let max_cap = max_write_cap.min(s2c.remaining_capacity(config.max_held));
          let cap = rng.range_usize(1, max_cap);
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
              "server output exceeded room capacity",
              trace,
            ));
          }
          let mut bytes = room_buf[..left.written()].to_vec();
          if let Some(limit) = config.break_after_octets {
            let remaining =
              usize::try_from(limit.saturating_sub(total_octets)).unwrap_or(usize::MAX);
            if bytes.len() >= remaining {
              bytes.truncate(remaining);
              break_armed_at = Some(limit);
            }
          }
          let sent = bytes.len();
          server_octets += sent as u64;
          total_octets += sent as u64;
          s2c.push_in_flight(now, &mut rng, config, bytes);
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
            TraceKind::Output(OutputTrace::new(sent, left.need())),
          ));
        }
        PipeAction::InputClient => {
          let max_offer = s2c.ready.len().min(max_chunk_cap);
          let min_offer = client_hold.min_offer_needed.max(1);
          let offer_len = rng.range_usize(min_offer, max_offer);
          for (dst, src) in input_buf[..offer_len]
            .iter_mut()
            .zip(s2c.ready.iter().copied())
          {
            *dst = src;
          }
          let took: Took = client
            .input(
              C::Instant::from(now),
              Input::Octets(&mut input_buf[..offer_len]),
            )
            .into();
          if took.taken() > offer_len {
            return Err(SimError::with_detail(
              SimErrorKind::InvalidProgress,
              seed,
              now,
              steps,
              "client input consumed more octets than offered",
              trace,
            ));
          }
          s2c.ready.drain(..took.taken());
          client_hold.on_machine_call(client_end_pending);
          match took.need() {
            InputNeed::Ready => {
              if took.taken() == 0 {
                client_hold.min_offer_needed = offer_len.saturating_add(1);
              }
            }
            InputNeed::Paused => client_hold.input_paused = true,
            InputNeed::Closed => {
              s2c.receiver_input_closed = true;
              s2c.clear();
            }
          }
          trace.push(TraceEvent::new(
            now,
            Some(Side::Client),
            TraceKind::Input(InputTrace::new(offer_len, took.taken(), took.need())),
          ));
          if took.taken() > 0
            && !s2c.ready.is_empty()
            && !s2c.receiver_input_closed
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
        PipeAction::InputServer => {
          let max_offer = c2s.ready.len().min(max_chunk_cap);
          let min_offer = server_hold.min_offer_needed.max(1);
          let offer_len = rng.range_usize(min_offer, max_offer);
          for (dst, src) in input_buf[..offer_len]
            .iter_mut()
            .zip(c2s.ready.iter().copied())
          {
            *dst = src;
          }
          let took: Took = server
            .input(
              S::Instant::from(now),
              Input::Octets(&mut input_buf[..offer_len]),
            )
            .into();
          if took.taken() > offer_len {
            return Err(SimError::with_detail(
              SimErrorKind::InvalidProgress,
              seed,
              now,
              steps,
              "server input consumed more octets than offered",
              trace,
            ));
          }
          c2s.ready.drain(..took.taken());
          server_hold.on_machine_call(server_end_pending);
          match took.need() {
            InputNeed::Ready => {
              if took.taken() == 0 {
                server_hold.min_offer_needed = offer_len.saturating_add(1);
              }
            }
            InputNeed::Paused => server_hold.input_paused = true,
            InputNeed::Closed => {
              c2s.receiver_input_closed = true;
              c2s.clear();
            }
          }
          trace.push(TraceEvent::new(
            now,
            Some(Side::Server),
            TraceKind::Input(InputTrace::new(offer_len, took.taken(), took.need())),
          ));
          if took.taken() > 0
            && !c2s.ready.is_empty()
            && !c2s.receiver_input_closed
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
        PipeAction::HalfCloseClient => {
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
        PipeAction::HalfCloseServer => {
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
        PipeAction::EndClient(reason) => {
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
        PipeAction::EndServer(reason) => {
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
