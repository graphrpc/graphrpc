//! Multi-stream deterministic simulator (modeling QUIC bidirectional and one-way independent
//! ordered streams with open-stream limits, per-stream flow-control windows, stop, and reset).

use core::fmt;
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::{
  EndReason, EndStatus, EndTrace, Ended, Input, InputNeed, Instant, Left, MemoryGate, OutputNeed,
  ProgramAction, ProgramTrace, ReadPauseTrace, Rng, Side, SimError, SimErrorKind, SimReport,
  StreamInputTrace, StreamOutputTrace, StreamSignal, TimeJumpTrace, Took, TraceEvent, TraceKind,
  pipe::{draw_program_action, random_duration},
};

/// Directionality of a QUIC stream.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum StreamDirection {
  /// Bidirectional stream (both client and server may write).
  Bidi,
  /// One-way stream (only the initiator may write; the peer only reads or sends `STOP_SENDING`).
  Uni,
}

/// Identifier for one independent ordered stream in [`StreamSim`], following QUIC's low-two-bit
/// initiator and directionality layout.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub struct StreamId {
  raw: u64,
}

impl StreamId {
  /// Creates a [`StreamId`] from its raw numeric identifier.
  pub const fn new(raw: u64) -> Self {
    Self { raw }
  }

  /// Creates a client-initiated bidirectional stream (`(seq << 2) | 0`).
  pub const fn client_bidi(seq: u64) -> Self {
    Self { raw: seq << 2 }
  }

  /// Creates a server-initiated bidirectional stream (`(seq << 2) | 1`).
  pub const fn server_bidi(seq: u64) -> Self {
    Self {
      raw: (seq << 2) | 1,
    }
  }

  /// Creates a client-initiated one-way stream (`(seq << 2) | 2`).
  pub const fn client_uni(seq: u64) -> Self {
    Self {
      raw: (seq << 2) | 2,
    }
  }

  /// Creates a server-initiated one-way stream (`(seq << 2) | 3`).
  pub const fn server_uni(seq: u64) -> Self {
    Self {
      raw: (seq << 2) | 3,
    }
  }

  /// Returns the raw numeric stream identifier.
  pub const fn get(self) -> u64 {
    self.raw
  }

  /// Returns which [`Side`] initiated this stream.
  pub const fn initiator(self) -> Side {
    if (self.raw & 1) == 0 {
      Side::Client
    } else {
      Side::Server
    }
  }

  /// Returns whether this stream is bidirectional or one-way.
  pub const fn direction(self) -> StreamDirection {
    if (self.raw & 2) == 0 {
      StreamDirection::Bidi
    } else {
      StreamDirection::Uni
    }
  }

  /// Returns `true` if this stream is bidirectional.
  pub const fn is_bidi(self) -> bool {
    matches!(self.direction(), StreamDirection::Bidi)
  }

  /// Returns `true` if this stream is one-way.
  pub const fn is_uni(self) -> bool {
    matches!(self.direction(), StreamDirection::Uni)
  }

  /// Returns `true` if `side` is allowed to send data on this stream.
  pub const fn can_send(self, side: Side) -> bool {
    match self.direction() {
      StreamDirection::Bidi => true,
      StreamDirection::Uni => matches!(
        (self.initiator(), side),
        (Side::Client, Side::Client) | (Side::Server, Side::Server)
      ),
    }
  }
}

impl fmt::Display for StreamId {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    self.raw.fmt(f)
  }
}

/// Whether a stream event marks the final octet (`FIN`) of a send direction.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum StreamFin {
  /// More octets may still arrive on this stream.
  Open,
  /// This event ends the sending half of the stream.
  Fin,
}

/// Control signal emitted by a [`StreamMachine`] for one stream.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum StreamAction {
  /// Aborts the local sending side of a stream (`RESET_STREAM`).
  Reset(StreamSignal),
  /// Asks the peer to stop sending on a stream (`STOP_SENDING`).
  StopSending(StreamSignal),
}

/// Five-call sans-I/O loop trait for multi-stream carriers such as QUIC.
///
/// Supports bidirectional and one-way streams opened by either side, per-stream FIFO ordering
/// without head-of-line blocking across streams, open-stream limits, per-stream flow-control
/// windows (so [`InputNeed::Paused`] holds back only that stream's sender), `RESET_STREAM` and
/// `STOP_SENDING` with a code, and seed-driven program steps.
pub trait StreamMachine {
  /// Logical timestamp type used by this machine.
  type Instant: Copy + From<Instant> + Into<Instant>;

  /// Return type of [`StreamMachine::input`], convertible to [`Took`].
  type Took: Into<Took>;

  /// Output room view passed to [`StreamMachine::output`].
  type Room<'a>: From<&'a mut [u8]>;

  /// Return type of [`StreamMachine::output`], convertible to [`Left`].
  type Left: Into<Left>;

  /// End reason passed to [`StreamMachine::end`], convertible from [`EndReason`].
  type End: From<EndReason>;

  /// Return type of [`StreamMachine::end`], convertible to [`Ended`].
  type Ended: Into<Ended>;

  /// Delivers incoming octets ([`Input::Octets`]) or stream `FIN` ([`Input::End`]) on `stream` at
  /// virtual time `now`.
  ///
  /// Returning [`InputNeed::Paused`] ("not yet") stops reading `stream`, allowing its per-stream
  /// window to fill and hold its sender back without blocking other streams.
  fn input(&mut self, now: Self::Instant, stream: StreamId, input: Input<'_>) -> Self::Took;

  /// Pulls outgoing octets for `stream` into `room` at virtual time `now`.
  ///
  /// Returning [`OutputNeed::Closed`] marks the stream's send half finished (`FIN`).
  fn output(
    &mut self,
    now: Self::Instant,
    stream: StreamId,
    room: &mut Self::Room<'_>,
  ) -> Self::Left;

  /// Appends all streams that currently have outgoing octets or a `FIN` ready to send.
  fn writable_streams(&self, out: &mut Vec<StreamId>);

  /// Polls the next stream control signal (`RESET_STREAM` or `STOP_SENDING`), if any.
  fn poll_action(&mut self) -> Option<StreamAction> {
    None
  }

  /// Notifies the machine that the peer sent `RESET_STREAM` for a stream.
  fn on_reset(&mut self, now: Self::Instant, signal: StreamSignal) {
    let _ = (now, signal);
  }

  /// Notifies the machine that the peer sent `STOP_SENDING` for a stream.
  fn on_stop_sending(&mut self, now: Self::Instant, signal: StreamSignal) {
    let _ = (now, signal);
  }

  /// Returns the next virtual time at which [`StreamMachine::run`] should be called, if any.
  fn due(&self) -> Option<Self::Instant>;

  /// Runs time-driven or self-scheduled progress at virtual time `now`.
  fn run(&mut self, now: Self::Instant);

  /// Notifies the machine that the multi-stream connection has ended; may be asked again while
  /// returning [`EndStatus::Pending`].
  fn end(&mut self, now: Self::Instant, why: Self::End) -> Self::Ended;

  /// Returns `true` if the surrounding program currently has actions to drive via
  /// [`StreamMachine::program_step`].
  fn can_program_step(&self) -> bool {
    false
  }

  /// Executes one seed-chosen program step (`Take`, `Give`, `Stop`, or `Idle`).
  fn program_step(&mut self, now: Self::Instant, action: ProgramAction) {
    let _ = (now, action);
  }

  /// Returns `true` if this machine still expects further progress before a run may conclude.
  fn is_owed(&self) -> bool {
    false
  }
}

/// Configuration for [`StreamSim`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StreamConfig {
  max_steps: usize,
  max_chunk: usize,
  max_write_room: usize,
  min_delay: Duration,
  max_delay: Duration,
  slow_read_chance_pct: u32,
  max_read_pause: Duration,
  max_open_streams: Option<usize>,
  stream_window: Option<usize>,
}

impl StreamConfig {
  /// Default maximum steps before returning [`SimErrorKind::StepLimitExceeded`].
  pub const DEFAULT_MAX_STEPS: usize = 100_000;

  /// Default per-stream flow-control window in octets (256 KiB).
  pub const DEFAULT_STREAM_WINDOW: usize = 256 * 1024;

  /// Creates default multi-stream simulation settings.
  pub const fn new() -> Self {
    Self {
      max_steps: Self::DEFAULT_MAX_STEPS,
      max_chunk: 64,
      max_write_room: 256,
      min_delay: Duration::ZERO,
      max_delay: Duration::from_millis(5),
      slow_read_chance_pct: 15,
      max_read_pause: Duration::from_millis(10),
      max_open_streams: None,
      stream_window: Some(Self::DEFAULT_STREAM_WINDOW),
    }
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

  /// Sets the inclusive transit delay range per stream chunk (independent across streams).
  #[must_use]
  pub const fn with_delay_range(mut self, min_delay: Duration, max_delay: Duration) -> Self {
    self.min_delay = min_delay;
    self.max_delay = max_delay;
    self
  }

  /// Sets the percentage chance (`0..=100`) that one stream pauses reading without blocking others.
  #[must_use]
  pub const fn with_slow_read_chance_pct(mut self, percent: u32) -> Self {
    self.slow_read_chance_pct = if percent > 100 { 100 } else { percent };
    self
  }

  /// Sets the maximum duration of a single-stream read or program pause.
  #[must_use]
  pub const fn with_max_read_pause(mut self, max_read_pause: Duration) -> Self {
    self.max_read_pause = max_read_pause;
    self
  }

  /// Sets a concurrency limit on concurrently open streams per initiator side.
  #[must_use]
  pub const fn with_max_open_streams(mut self, limit: Option<usize>) -> Self {
    self.max_open_streams = limit;
    self
  }

  /// Sets the per-stream flow-control window in octets (`Some(0)` is clamped to `Some(1)`).
  ///
  /// When a receiver returns [`InputNeed::Paused`] ("not yet") and buffered octets reach this
  /// window, the sender is held back on that stream until the receiver resumes reading.
  #[must_use]
  pub const fn with_stream_window(mut self, window: Option<usize>) -> Self {
    self.stream_window = match window {
      Some(0) => Some(1),
      other => other,
    };
    self
  }

  /// Returns the configured step limit.
  pub const fn max_steps(&self) -> usize {
    self.max_steps
  }

  /// Returns the configured open-stream limit per side, if any.
  pub const fn max_open_streams(&self) -> Option<usize> {
    self.max_open_streams
  }

  /// Returns the configured per-stream window in octets, if any.
  pub const fn stream_window(&self) -> Option<usize> {
    self.stream_window
  }
}

impl Default for StreamConfig {
  fn default() -> Self {
    Self::new()
  }
}

struct InFlightChunk {
  deliver_at: Instant,
  bytes: Vec<u8>,
}

struct StreamChannel {
  in_flight: VecDeque<InFlightChunk>,
  in_flight_bytes: usize,
  last_deliver_at: Option<Instant>,
  ready: VecDeque<u8>,
  read_paused_until: Option<Instant>,
  sender_fin: bool,
  fin_delivered: bool,
  receiver_stalled: bool,
  min_offer_needed: usize,
  receiver_closed: bool,
  reset_scheduled: Option<(Instant, u64)>,
  reset_delivered: bool,
  stop_scheduled: Option<(Instant, u64)>,
  stop_delivered: bool,
}

impl StreamChannel {
  fn new() -> Self {
    Self {
      in_flight: VecDeque::new(),
      in_flight_bytes: 0,
      last_deliver_at: None,
      ready: VecDeque::new(),
      read_paused_until: None,
      sender_fin: false,
      fin_delivered: false,
      receiver_stalled: false,
      min_offer_needed: 0,
      receiver_closed: false,
      reset_scheduled: None,
      reset_delivered: false,
      stop_scheduled: None,
      stop_delivered: false,
    }
  }

  fn buffered_bytes(&self) -> usize {
    self.in_flight_bytes + self.ready.len()
  }

  fn window_remaining(&self, window: Option<usize>) -> usize {
    match window {
      Some(limit) => limit.saturating_sub(self.buffered_bytes()),
      None => usize::MAX,
    }
  }

  fn is_done(&self) -> bool {
    self.fin_delivered || self.reset_delivered || (self.receiver_closed && self.stop_delivered)
  }

  fn clear_buffers(&mut self) {
    self.in_flight.clear();
    self.in_flight_bytes = 0;
    self.ready.clear();
    self.min_offer_needed = 0;
  }

  fn push_in_flight(&mut self, deliver_at: Instant, bytes: Vec<u8>) {
    if bytes.is_empty()
      || self.reset_scheduled.is_some()
      || self.reset_delivered
      || self.receiver_closed
    {
      return;
    }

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
    if !self.reset_delivered {
      while let Some(front) = self.in_flight.front() {
        if front.deliver_at > now {
          break;
        }

        if let Some(chunk) = self.in_flight.pop_front() {
          self.in_flight_bytes -= chunk.bytes.len();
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

  fn can_read_bytes(&self, now: Instant, max_chunk: usize) -> bool {
    !self.reset_delivered
      && !self.receiver_closed
      && !self.receiver_stalled
      && !self.ready.is_empty()
      && self.ready.len().min(max_chunk) >= self.min_offer_needed
      && self.read_paused_until.is_none_or(|until| until <= now)
  }

  fn can_deliver_end(&self, now: Instant) -> bool {
    !self.reset_delivered
      && !self.receiver_closed
      && !self.receiver_stalled
      && self.sender_fin
      && !self.fin_delivered
      && self.in_flight.is_empty()
      && self.ready.is_empty()
      && self.read_paused_until.is_none_or(|until| until <= now)
  }

  fn has_pending_reset(&self, now: Instant) -> bool {
    !self.reset_delivered && self.reset_scheduled.is_some_and(|(at, _)| at <= now)
  }

  fn has_pending_stop(&self, now: Instant) -> bool {
    !self.stop_delivered && self.stop_scheduled.is_some_and(|(at, _)| at <= now)
  }

  fn has_undelivered(&self) -> bool {
    if self.reset_delivered {
      return false;
    }

    if self.reset_scheduled.is_some() || (self.stop_scheduled.is_some() && !self.stop_delivered) {
      return true;
    }

    if self.receiver_closed {
      return false;
    }

    !self.ready.is_empty() || !self.in_flight.is_empty() || (self.sender_fin && !self.fin_delivered)
  }

  fn next_wakeup(&self, now: Instant, max_chunk: usize) -> Option<Instant> {
    let mut best: Option<Instant> = None;
    let mut consider = |t: Instant| {
      if t > now {
        best = Some(match best {
          Some(prev) => prev.min(t),
          None => t,
        });
      }
    };

    if !self.reset_delivered
      && let Some(front) = self.in_flight.front()
    {
      consider(front.deliver_at);
    }

    if let Some(until) = self.read_paused_until
      && !self.reset_delivered
      && !self.receiver_closed
      && !self.receiver_stalled
      && ((!self.ready.is_empty() && self.ready.len().min(max_chunk) >= self.min_offer_needed)
        || (self.sender_fin && !self.fin_delivered))
    {
      consider(until);
    }

    if !self.reset_delivered
      && let Some((at, _)) = self.reset_scheduled
    {
      consider(at);
    }

    if !self.stop_delivered
      && let Some((at, _)) = self.stop_scheduled
    {
      consider(at);
    }

    best
  }
}

#[derive(Clone, Copy)]
enum MultiAction {
  Run(Side),
  Program(Side),
  Output(Side, StreamId),
  InputBytes(Side, StreamId),
  InputEnd(Side, StreamId),
  DeliverReset(Side, StreamId),
  DeliverStopSending(Side, StreamId),
  End(Side),
}

fn is_stream_open(
  stream: StreamId,
  c2s: &BTreeMap<StreamId, StreamChannel>,
  s2c: &BTreeMap<StreamId, StreamChannel>,
) -> bool {
  match stream.direction() {
    StreamDirection::Uni => match stream.initiator() {
      Side::Client => c2s.get(&stream).is_some_and(|c| !c.is_done()),
      Side::Server => s2c.get(&stream).is_some_and(|c| !c.is_done()),
    },
    StreamDirection::Bidi => {
      let c_open = c2s.get(&stream).is_some_and(|c| !c.is_done());
      let s_open = s2c.get(&stream).is_some_and(|c| !c.is_done());
      let any_started = c2s.contains_key(&stream) || s2c.contains_key(&stream);
      let c_done = c2s.get(&stream).is_some_and(StreamChannel::is_done);
      let s_done = s2c.get(&stream).is_some_and(StreamChannel::is_done);
      any_started && (c_open || s_open || !(c_done && s_done))
    }
  }
}

fn open_stream_count_for(
  side: Side,
  c2s: &BTreeMap<StreamId, StreamChannel>,
  s2c: &BTreeMap<StreamId, StreamChannel>,
) -> usize {
  let mut ids = BTreeSet::new();
  for &id in c2s.keys().chain(s2c.keys()) {
    if id.initiator() == side {
      ids.insert(id);
    }
  }
  ids
    .into_iter()
    .filter(|&id| is_stream_open(id, c2s, s2c))
    .count()
}

/// Deterministic multi-stream simulator connecting two [`StreamMachine`] peers.
pub struct StreamSim;

impl StreamSim {
  /// Constructs both machines with a shared [`MemoryGate`] handle and runs them over independent
  /// streams.
  ///
  /// # Errors
  ///
  /// Returns the same [`SimError`] cases as [`StreamSim::run`].
  pub fn run_with<C, S, F>(
    seed: u64,
    config: &StreamConfig,
    memory: MemoryGate,
    make: F,
  ) -> Result<(C, S, SimReport), SimError>
  where
    C: StreamMachine,
    S: StreamMachine,
    F: FnOnce(MemoryGate) -> (C, S),
  {
    let (mut client, mut server) = make(memory);
    let report = Self::run(seed, config, &mut client, &mut server)?;
    Ok((client, server, report))
  }

  /// Runs `client` and `server` over independent bidirectional and one-way ordered streams driven
  /// by `seed`.
  ///
  /// # Errors
  ///
  /// - [`SimErrorKind::Hang`] if no action or future timer remains while streams or peers still
  ///   owe progress.
  /// - [`SimErrorKind::StepLimitExceeded`] if `config.max_steps()` is reached before completion.
  /// - [`SimErrorKind::InvalidProgress`] if a machine reports out-of-bounds input or output counts.
  pub fn run<C: StreamMachine, S: StreamMachine>(
    seed: u64,
    config: &StreamConfig,
    client: &mut C,
    server: &mut S,
  ) -> Result<SimReport, SimError> {
    let mut rng = Rng::new(seed);
    let mut now = Instant::ZERO;
    let mut steps = 0usize;
    let mut trace = Vec::new();

    let mut c2s: BTreeMap<StreamId, StreamChannel> = BTreeMap::new();
    let mut s2c: BTreeMap<StreamId, StreamChannel> = BTreeMap::new();

    let mut client_prog_paused_until: Option<Instant> = None;
    let mut server_prog_paused_until: Option<Instant> = None;
    let mut client_end_done = false;
    let mut server_end_done = false;
    let mut client_end_pending = false;
    let mut server_end_pending = false;
    let mut client_end_retry_ready = false;
    let mut server_end_retry_ready = false;
    let mut shutting_down = false;

    let mut client_octets: u64 = 0;
    let mut server_octets: u64 = 0;
    let mut room_buf = vec![0u8; config.max_write_room];
    let mut input_buf = vec![0u8; config.max_chunk];
    let mut writable = Vec::new();
    let mut actions = Vec::new();

    loop {
      while let Some(action) = client.poll_action() {
        schedule_signal(
          &mut rng,
          now,
          config,
          Side::Client,
          action,
          &mut c2s,
          &mut s2c,
        );
      }
      while let Some(action) = server.poll_action() {
        schedule_signal(
          &mut rng,
          now,
          config,
          Side::Server,
          action,
          &mut c2s,
          &mut s2c,
        );
      }

      for chan in c2s.values_mut() {
        chan.deliver_due(now);
      }
      for chan in s2c.values_mut() {
        chan.deliver_due(now);
      }

      if client_prog_paused_until.is_some_and(|t| t <= now) {
        client_prog_paused_until = None;
      }
      if server_prog_paused_until.is_some_and(|t| t <= now) {
        server_prog_paused_until = None;
      }

      actions.clear();

      if client.due().is_some_and(|t| t.into() <= now) {
        actions.push(MultiAction::Run(Side::Client));
      }
      if server.due().is_some_and(|t| t.into() <= now) {
        actions.push(MultiAction::Run(Side::Server));
      }
      if client.can_program_step() && client_prog_paused_until.is_none() {
        actions.push(MultiAction::Program(Side::Client));
      }
      if server.can_program_step() && server_prog_paused_until.is_none() {
        actions.push(MultiAction::Program(Side::Server));
      }

      if !shutting_down {
        let client_open = open_stream_count_for(Side::Client, &c2s, &s2c);
        writable.clear();
        client.writable_streams(&mut writable);
        for &stream in &writable {
          if !stream.can_send(Side::Client) {
            continue;
          }
          let existing = c2s.contains_key(&stream) || s2c.contains_key(&stream);
          if !existing
            && stream.initiator() == Side::Client
            && config
              .max_open_streams
              .is_some_and(|lim| client_open >= lim)
          {
            continue;
          }
          let blocked = c2s.get(&stream).is_some_and(|c| {
            c.sender_fin
              || c.reset_scheduled.is_some()
              || c.reset_delivered
              || c.window_remaining(config.stream_window) == 0
          });
          if !blocked {
            actions.push(MultiAction::Output(Side::Client, stream));
          }
        }

        let server_open = open_stream_count_for(Side::Server, &c2s, &s2c);
        writable.clear();
        server.writable_streams(&mut writable);
        for &stream in &writable {
          if !stream.can_send(Side::Server) {
            continue;
          }
          let existing = c2s.contains_key(&stream) || s2c.contains_key(&stream);
          if !existing
            && stream.initiator() == Side::Server
            && config
              .max_open_streams
              .is_some_and(|lim| server_open >= lim)
          {
            continue;
          }
          let blocked = s2c.get(&stream).is_some_and(|c| {
            c.sender_fin
              || c.reset_scheduled.is_some()
              || c.reset_delivered
              || c.window_remaining(config.stream_window) == 0
          });
          if !blocked {
            actions.push(MultiAction::Output(Side::Server, stream));
          }
        }

        for (&stream, chan) in &s2c {
          if chan.has_pending_reset(now) {
            actions.push(MultiAction::DeliverReset(Side::Client, stream));
          } else if chan.can_read_bytes(now, config.max_chunk) {
            actions.push(MultiAction::InputBytes(Side::Client, stream));
          } else if chan.can_deliver_end(now) {
            actions.push(MultiAction::InputEnd(Side::Client, stream));
          }
          if chan.has_pending_stop(now) {
            actions.push(MultiAction::DeliverStopSending(Side::Server, stream));
          }
        }

        for (&stream, chan) in &c2s {
          if chan.has_pending_reset(now) {
            actions.push(MultiAction::DeliverReset(Side::Server, stream));
          } else if chan.can_read_bytes(now, config.max_chunk) {
            actions.push(MultiAction::InputBytes(Side::Server, stream));
          } else if chan.can_deliver_end(now) {
            actions.push(MultiAction::InputEnd(Side::Server, stream));
          }
          if chan.has_pending_stop(now) {
            actions.push(MultiAction::DeliverStopSending(Side::Client, stream));
          }
        }
      }

      if shutting_down {
        if !client_end_done && (!client_end_pending || client_end_retry_ready) {
          actions.push(MultiAction::End(Side::Client));
        }
        if !server_end_done && (!server_end_pending || server_end_retry_ready) {
          actions.push(MultiAction::End(Side::Server));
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

        if !shutting_down {
          for chan in c2s.values().chain(s2c.values()) {
            if let Some(t) = chan.next_wakeup(now, config.max_chunk) {
              consider(t);
            }
          }
        }
        if client.can_program_step()
          && let Some(t) = client_prog_paused_until
        {
          consider(t);
        }
        if server.can_program_step()
          && let Some(t) = server_prog_paused_until
        {
          consider(t);
        }
        if let Some(t) = client.due() {
          consider(t.into());
        }
        if let Some(t) = server.due() {
          consider(t.into());
        }

        if let Some(target) = next_time {
          if steps >= config.max_steps {
            return Err(SimError::new(
              SimErrorKind::StepLimitExceeded,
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
          continue;
        }

        let pending_data = c2s
          .values()
          .chain(s2c.values())
          .any(StreamChannel::has_undelivered);

        if !shutting_down {
          if client.is_owed() || server.is_owed() || pending_data {
            return Err(SimError::new(SimErrorKind::Hang, now, steps, trace));
          }
          shutting_down = true;
          continue;
        }

        if client.is_owed()
          || server.is_owed()
          || client_end_pending
          || server_end_pending
          || !client_end_done
          || !server_end_done
        {
          return Err(SimError::new(SimErrorKind::Hang, now, steps, trace));
        }

        return Ok(SimReport::new(
          now,
          steps,
          client_octets,
          server_octets,
          trace,
        ));
      }

      if steps >= config.max_steps {
        return Err(SimError::new(
          SimErrorKind::StepLimitExceeded,
          now,
          steps,
          trace,
        ));
      }
      steps += 1;

      let idx = rng.range_usize(0, actions.len() - 1);
      match actions[idx] {
        MultiAction::Run(Side::Client) => {
          client.run(C::Instant::from(now));
          for chan in s2c.values_mut() {
            chan.receiver_stalled = false;
            chan.min_offer_needed = 0;
          }
          if client_end_pending {
            client_end_retry_ready = true;
          }
          trace.push(TraceEvent::new(now, Some(Side::Client), TraceKind::Run));
        }
        MultiAction::Run(Side::Server) => {
          server.run(S::Instant::from(now));
          for chan in c2s.values_mut() {
            chan.receiver_stalled = false;
            chan.min_offer_needed = 0;
          }
          if server_end_pending {
            server_end_retry_ready = true;
          }
          trace.push(TraceEvent::new(now, Some(Side::Server), TraceKind::Run));
        }
        MultiAction::Program(Side::Client) => {
          let action = draw_program_action(&mut rng);
          client.program_step(C::Instant::from(now), action);
          for chan in s2c.values_mut() {
            chan.receiver_stalled = false;
            chan.min_offer_needed = 0;
          }
          if client_end_pending {
            client_end_retry_ready = true;
          }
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
        MultiAction::Program(Side::Server) => {
          let action = draw_program_action(&mut rng);
          server.program_step(S::Instant::from(now), action);
          for chan in c2s.values_mut() {
            chan.receiver_stalled = false;
            chan.min_offer_needed = 0;
          }
          if server_end_pending {
            server_end_retry_ready = true;
          }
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
        MultiAction::Output(Side::Client, stream) => {
          let win_rem = c2s
            .get(&stream)
            .map_or(config.stream_window.unwrap_or(usize::MAX), |c| {
              c.window_remaining(config.stream_window)
            });
          let max_cap = config.max_write_room.min(win_rem);
          let cap = rng.range_usize(1, max_cap);
          let left: Left = {
            let mut room = C::Room::from(&mut room_buf[..cap]);
            client
              .output(C::Instant::from(now), stream, &mut room)
              .into()
          };
          if left.written() > cap {
            return Err(SimError::new(
              SimErrorKind::InvalidProgress,
              now,
              steps,
              trace,
            ));
          }
          let bytes = room_buf[..left.written()].to_vec();
          let sent = bytes.len();
          client_octets += sent as u64;
          let deliver_at = now.saturating_add(random_duration(
            &mut rng,
            config.min_delay,
            config.max_delay,
          ));
          let chan = c2s.entry(stream).or_insert_with(StreamChannel::new);
          chan.push_in_flight(deliver_at, bytes);
          let fin = if matches!(left.need(), OutputNeed::Closed) {
            chan.sender_fin = true;
            StreamFin::Fin
          } else {
            StreamFin::Open
          };
          trace.push(TraceEvent::new(
            now,
            Some(Side::Client),
            TraceKind::StreamOutput(StreamOutputTrace::new(stream, sent, fin)),
          ));
        }
        MultiAction::Output(Side::Server, stream) => {
          let win_rem = s2c
            .get(&stream)
            .map_or(config.stream_window.unwrap_or(usize::MAX), |c| {
              c.window_remaining(config.stream_window)
            });
          let max_cap = config.max_write_room.min(win_rem);
          let cap = rng.range_usize(1, max_cap);
          let left: Left = {
            let mut room = S::Room::from(&mut room_buf[..cap]);
            server
              .output(S::Instant::from(now), stream, &mut room)
              .into()
          };
          if left.written() > cap {
            return Err(SimError::new(
              SimErrorKind::InvalidProgress,
              now,
              steps,
              trace,
            ));
          }
          let bytes = room_buf[..left.written()].to_vec();
          let sent = bytes.len();
          server_octets += sent as u64;
          let deliver_at = now.saturating_add(random_duration(
            &mut rng,
            config.min_delay,
            config.max_delay,
          ));
          let chan = s2c.entry(stream).or_insert_with(StreamChannel::new);
          chan.push_in_flight(deliver_at, bytes);
          let fin = if matches!(left.need(), OutputNeed::Closed) {
            chan.sender_fin = true;
            StreamFin::Fin
          } else {
            StreamFin::Open
          };
          trace.push(TraceEvent::new(
            now,
            Some(Side::Server),
            TraceKind::StreamOutput(StreamOutputTrace::new(stream, sent, fin)),
          ));
        }
        MultiAction::InputBytes(Side::Client, stream) => {
          let chan = s2c.get_mut(&stream).expect("stream channel exists");
          let max_offer = chan.ready.len().min(config.max_chunk);
          let min_offer = chan.min_offer_needed.max(1);
          let offer_len = rng.range_usize(min_offer, max_offer);
          for (dst, src) in input_buf[..offer_len]
            .iter_mut()
            .zip(chan.ready.iter().copied())
          {
            *dst = src;
          }
          let took: Took = client
            .input(
              C::Instant::from(now),
              stream,
              Input::Octets(&mut input_buf[..offer_len]),
            )
            .into();
          if took.taken() > offer_len {
            return Err(SimError::new(
              SimErrorKind::InvalidProgress,
              now,
              steps,
              trace,
            ));
          }
          chan.ready.drain(..took.taken());
          if took.taken() > 0 {
            chan.min_offer_needed = 0;
          }
          match took.need() {
            InputNeed::Ready => {
              if took.taken() == 0 {
                chan.min_offer_needed = offer_len.saturating_add(1);
              }
            }
            InputNeed::Paused => chan.receiver_stalled = true,
            InputNeed::Closed => chan.receiver_closed = true,
          }
          trace.push(TraceEvent::new(
            now,
            Some(Side::Client),
            TraceKind::StreamInput(StreamInputTrace::new(
              stream,
              offer_len,
              took.taken(),
              StreamFin::Open,
            )),
          ));
          if took.taken() > 0
            && !chan.ready.is_empty()
            && !chan.receiver_closed
            && !config.max_read_pause.is_zero()
            && rng.chance_percent(config.slow_read_chance_pct)
          {
            let pause = random_duration(&mut rng, Duration::from_nanos(1), config.max_read_pause);
            let until = now.saturating_add(pause);
            chan.read_paused_until = Some(until);
            trace.push(TraceEvent::new(
              now,
              Some(Side::Client),
              TraceKind::ReadPause(ReadPauseTrace::new(until)),
            ));
          }
        }
        MultiAction::InputBytes(Side::Server, stream) => {
          let chan = c2s.get_mut(&stream).expect("stream channel exists");
          let max_offer = chan.ready.len().min(config.max_chunk);
          let min_offer = chan.min_offer_needed.max(1);
          let offer_len = rng.range_usize(min_offer, max_offer);
          for (dst, src) in input_buf[..offer_len]
            .iter_mut()
            .zip(chan.ready.iter().copied())
          {
            *dst = src;
          }
          let took: Took = server
            .input(
              S::Instant::from(now),
              stream,
              Input::Octets(&mut input_buf[..offer_len]),
            )
            .into();
          if took.taken() > offer_len {
            return Err(SimError::new(
              SimErrorKind::InvalidProgress,
              now,
              steps,
              trace,
            ));
          }
          chan.ready.drain(..took.taken());
          if took.taken() > 0 {
            chan.min_offer_needed = 0;
          }
          match took.need() {
            InputNeed::Ready => {
              if took.taken() == 0 {
                chan.min_offer_needed = offer_len.saturating_add(1);
              }
            }
            InputNeed::Paused => chan.receiver_stalled = true,
            InputNeed::Closed => chan.receiver_closed = true,
          }
          trace.push(TraceEvent::new(
            now,
            Some(Side::Server),
            TraceKind::StreamInput(StreamInputTrace::new(
              stream,
              offer_len,
              took.taken(),
              StreamFin::Open,
            )),
          ));
          if took.taken() > 0
            && !chan.ready.is_empty()
            && !chan.receiver_closed
            && !config.max_read_pause.is_zero()
            && rng.chance_percent(config.slow_read_chance_pct)
          {
            let pause = random_duration(&mut rng, Duration::from_nanos(1), config.max_read_pause);
            let until = now.saturating_add(pause);
            chan.read_paused_until = Some(until);
            trace.push(TraceEvent::new(
              now,
              Some(Side::Server),
              TraceKind::ReadPause(ReadPauseTrace::new(until)),
            ));
          }
        }
        MultiAction::InputEnd(Side::Client, stream) => {
          let chan = s2c.get_mut(&stream).expect("stream channel exists");
          let took: Took = client
            .input(C::Instant::from(now), stream, Input::End)
            .into();
          chan.fin_delivered = true;
          match took.need() {
            InputNeed::Ready => {}
            InputNeed::Paused => chan.receiver_stalled = true,
            InputNeed::Closed => chan.receiver_closed = true,
          }
          trace.push(TraceEvent::new(
            now,
            Some(Side::Client),
            TraceKind::StreamInput(StreamInputTrace::new(stream, 0, 0, StreamFin::Fin)),
          ));
        }
        MultiAction::InputEnd(Side::Server, stream) => {
          let chan = c2s.get_mut(&stream).expect("stream channel exists");
          let took: Took = server
            .input(S::Instant::from(now), stream, Input::End)
            .into();
          chan.fin_delivered = true;
          match took.need() {
            InputNeed::Ready => {}
            InputNeed::Paused => chan.receiver_stalled = true,
            InputNeed::Closed => chan.receiver_closed = true,
          }
          trace.push(TraceEvent::new(
            now,
            Some(Side::Server),
            TraceKind::StreamInput(StreamInputTrace::new(stream, 0, 0, StreamFin::Fin)),
          ));
        }
        MultiAction::DeliverReset(Side::Client, stream) => {
          let chan = s2c.get_mut(&stream).expect("stream channel exists");
          let code = chan.reset_scheduled.expect("reset scheduled").1;
          chan.reset_delivered = true;
          chan.clear_buffers();
          let signal = StreamSignal::new(stream, code);
          client.on_reset(C::Instant::from(now), signal);
          trace.push(TraceEvent::new(
            now,
            Some(Side::Client),
            TraceKind::StreamReset(signal),
          ));
        }
        MultiAction::DeliverReset(Side::Server, stream) => {
          let chan = c2s.get_mut(&stream).expect("stream channel exists");
          let code = chan.reset_scheduled.expect("reset scheduled").1;
          chan.reset_delivered = true;
          chan.clear_buffers();
          let signal = StreamSignal::new(stream, code);
          server.on_reset(S::Instant::from(now), signal);
          trace.push(TraceEvent::new(
            now,
            Some(Side::Server),
            TraceKind::StreamReset(signal),
          ));
        }
        MultiAction::DeliverStopSending(Side::Client, stream) => {
          let chan = c2s.get_mut(&stream).expect("stream channel exists");
          let code = chan.stop_scheduled.expect("stop scheduled").1;
          chan.stop_delivered = true;
          let signal = StreamSignal::new(stream, code);
          client.on_stop_sending(C::Instant::from(now), signal);
          trace.push(TraceEvent::new(
            now,
            Some(Side::Client),
            TraceKind::StreamStopSending(signal),
          ));
        }
        MultiAction::DeliverStopSending(Side::Server, stream) => {
          let chan = s2c.get_mut(&stream).expect("stream channel exists");
          let code = chan.stop_scheduled.expect("stop scheduled").1;
          chan.stop_delivered = true;
          let signal = StreamSignal::new(stream, code);
          server.on_stop_sending(S::Instant::from(now), signal);
          trace.push(TraceEvent::new(
            now,
            Some(Side::Server),
            TraceKind::StreamStopSending(signal),
          ));
        }
        MultiAction::End(Side::Client) => {
          let ended: Ended = client
            .end(C::Instant::from(now), C::End::from(EndReason::Orderly))
            .into();
          match ended.status() {
            EndStatus::Done => {
              client_end_done = true;
              client_end_pending = false;
              client_end_retry_ready = false;
            }
            EndStatus::Pending => {
              client_end_pending = true;
              client_end_retry_ready = false;
            }
          }
          trace.push(TraceEvent::new(
            now,
            Some(Side::Client),
            TraceKind::End(EndTrace::new(EndReason::Orderly, ended.status())),
          ));
        }
        MultiAction::End(Side::Server) => {
          let ended: Ended = server
            .end(S::Instant::from(now), S::End::from(EndReason::Orderly))
            .into();
          match ended.status() {
            EndStatus::Done => {
              server_end_done = true;
              server_end_pending = false;
              server_end_retry_ready = false;
            }
            EndStatus::Pending => {
              server_end_pending = true;
              server_end_retry_ready = false;
            }
          }
          trace.push(TraceEvent::new(
            now,
            Some(Side::Server),
            TraceKind::End(EndTrace::new(EndReason::Orderly, ended.status())),
          ));
        }
      }
    }
  }
}

fn schedule_signal(
  rng: &mut Rng,
  now: Instant,
  config: &StreamConfig,
  from: Side,
  action: StreamAction,
  c2s: &mut BTreeMap<StreamId, StreamChannel>,
  s2c: &mut BTreeMap<StreamId, StreamChannel>,
) {
  let at = now.saturating_add(random_duration(rng, config.min_delay, config.max_delay));
  match (from, action) {
    (Side::Client, StreamAction::Reset(signal)) => {
      let chan = c2s
        .entry(signal.stream())
        .or_insert_with(StreamChannel::new);
      if chan.reset_scheduled.is_none() {
        chan.clear_buffers();
        chan.reset_scheduled = Some((at, signal.code()));
      }
    }
    (Side::Server, StreamAction::Reset(signal)) => {
      let chan = s2c
        .entry(signal.stream())
        .or_insert_with(StreamChannel::new);
      if chan.reset_scheduled.is_none() {
        chan.clear_buffers();
        chan.reset_scheduled = Some((at, signal.code()));
      }
    }
    (Side::Client, StreamAction::StopSending(signal)) => {
      let chan = s2c
        .entry(signal.stream())
        .or_insert_with(StreamChannel::new);
      if chan.stop_scheduled.is_none() {
        chan.receiver_closed = true;
        chan.clear_buffers();
        chan.stop_scheduled = Some((at, signal.code()));
      }
    }
    (Side::Server, StreamAction::StopSending(signal)) => {
      let chan = c2s
        .entry(signal.stream())
        .or_insert_with(StreamChannel::new);
      if chan.stop_scheduled.is_none() {
        chan.receiver_closed = true;
        chan.clear_buffers();
        chan.stop_scheduled = Some((at, signal.code()));
      }
    }
  }
}
