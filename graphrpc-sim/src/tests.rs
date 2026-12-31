use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use super::{
  EndReason, EndStatus, Ended, Input, Instant, Left, Machine, MemoryGate, MemoryRefused,
  MemoryRule, MessageConfig, MessageSim, PipeConfig, PipeSim, ProgramAction, Room, Side,
  SimErrorKind, StreamAction, StreamConfig, StreamDirection, StreamId, StreamMachine, StreamSignal,
  StreamSim, Took, TraceKind,
};

// ── Test machine 1: Echo ────────────────────────────────────────────────────────────────────

struct EchoClient {
  to_send: Vec<u8>,
  sent: usize,
  received: Vec<u8>,
  expected_len: usize,
  peer_eof: bool,
  ended_reason: Option<EndReason>,
}

impl EchoClient {
  fn new(payload: Vec<u8>) -> Self {
    let expected_len = payload.len();
    Self {
      to_send: payload,
      sent: 0,
      received: Vec::new(),
      expected_len,
      peer_eof: false,
      ended_reason: None,
    }
  }
}

impl Machine for EchoClient {
  type Instant = Instant;
  type Took = Took;
  type Room<'a> = Room<'a>;
  type Left = Left;
  type End = EndReason;
  type Ended = Ended;

  fn input(&mut self, _now: Instant, input: Input<'_>) -> Self::Took {
    match input {
      Input::Octets(octets) => {
        self.received.extend_from_slice(octets);
        Took::ready(octets.len())
      }
      Input::Border => Took::ready(0),
      Input::End => {
        self.peer_eof = true;
        Took::ready(0)
      }
    }
  }

  fn output(&mut self, _now: Instant, room: &mut Self::Room<'_>) -> Self::Left {
    if self.ended_reason.is_some() || self.sent >= self.to_send.len() {
      return Left::closed(0);
    }
    let n = room.write(&self.to_send[self.sent..]);
    self.sent += n;
    if self.sent >= self.to_send.len() {
      Left::closed(n)
    } else {
      Left::more(n)
    }
  }

  fn due(&self) -> Option<Instant> {
    None
  }

  fn run(&mut self, _now: Instant) {}

  fn end(&mut self, _now: Instant, why: Self::End) -> Self::Ended {
    self.ended_reason = Some(why);
    Ended::done()
  }

  fn is_owed(&self) -> bool {
    if matches!(self.ended_reason, Some(EndReason::Broken)) {
      return false;
    }
    self.received.len() < self.expected_len || !self.peer_eof
  }
}

struct EchoServer {
  pending: VecDeque<u8>,
  peer_eof: bool,
  broken: bool,
  ended_reason: Option<EndReason>,
}

impl EchoServer {
  fn new() -> Self {
    Self {
      pending: VecDeque::new(),
      peer_eof: false,
      broken: false,
      ended_reason: None,
    }
  }
}

impl Machine for EchoServer {
  type Instant = Instant;
  type Took = Took;
  type Room<'a> = Room<'a>;
  type Left = Left;
  type End = EndReason;
  type Ended = Ended;

  fn input(&mut self, _now: Instant, input: Input<'_>) -> Self::Took {
    match input {
      Input::Octets(octets) => {
        self.pending.extend(octets.iter().copied());
        Took::ready(octets.len())
      }
      Input::Border => Took::ready(0),
      Input::End => {
        self.peer_eof = true;
        Took::ready(0)
      }
    }
  }

  fn output(&mut self, _now: Instant, room: &mut Self::Room<'_>) -> Self::Left {
    let mut written = 0;
    while room.remaining() > 0 {
      let Some(b) = self.pending.pop_front() else {
        break;
      };
      written += room.write(&[b]);
    }

    if !self.pending.is_empty() {
      Left::more(written)
    } else if self.peer_eof {
      Left::closed(written)
    } else {
      Left::idle(written)
    }
  }

  fn due(&self) -> Option<Instant> {
    None
  }

  fn run(&mut self, _now: Instant) {}

  fn end(&mut self, _now: Instant, why: Self::End) -> Self::Ended {
    self.ended_reason = Some(why);
    if matches!(why, EndReason::Broken | EndReason::Shutdown) {
      self.broken = true;
      self.pending.clear();
    }
    Ended::done()
  }

  fn is_owed(&self) -> bool {
    !self.broken && !self.pending.is_empty()
  }
}

// ── Test machine 2: Keeps one octet back (caught as a hang) ────────────────────────────────

struct HoldOneServer {
  held: VecDeque<u8>,
}

impl HoldOneServer {
  fn new() -> Self {
    Self {
      held: VecDeque::new(),
    }
  }
}

impl Machine for HoldOneServer {
  type Instant = Instant;
  type Took = Took;
  type Room<'a> = Room<'a>;
  type Left = Left;
  type End = EndReason;
  type Ended = Ended;

  fn input(&mut self, _now: Instant, input: Input<'_>) -> Self::Took {
    match input {
      Input::Octets(octets) => {
        self.held.extend(octets.iter().copied());
        Took::ready(octets.len())
      }
      Input::Border | Input::End => Took::ready(0),
    }
  }

  fn output(&mut self, _now: Instant, room: &mut Self::Room<'_>) -> Self::Left {
    let mut written = 0;
    while self.held.len() > 1 && room.remaining() > 0 {
      if let Some(b) = self.held.pop_front() {
        written += room.write(&[b]);
      }
    }
    if self.held.len() > 1 {
      Left::more(written)
    } else {
      Left::idle(written)
    }
  }

  fn due(&self) -> Option<Instant> {
    None
  }

  fn run(&mut self, _now: Instant) {}

  fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
    Ended::done()
  }

  fn is_owed(&self) -> bool {
    !self.held.is_empty()
  }
}

// ── Test machine 3: Answers differently by incoming piece size ─────────────────────────────

struct ChunkDependentServer {
  pending: VecDeque<u8>,
  peer_eof: bool,
}

impl ChunkDependentServer {
  fn new() -> Self {
    Self {
      pending: VecDeque::new(),
      peer_eof: false,
    }
  }
}

impl Machine for ChunkDependentServer {
  type Instant = Instant;
  type Took = Took;
  type Room<'a> = Room<'a>;
  type Left = Left;
  type End = EndReason;
  type Ended = Ended;

  fn input(&mut self, _now: Instant, input: Input<'_>) -> Self::Took {
    match input {
      Input::Octets(octets) => {
        let marker = (octets.len().min(u8::MAX as usize)) as u8;
        self.pending.push_back(marker);
        self.pending.extend(octets.iter().copied());
        Took::ready(octets.len())
      }
      Input::Border => Took::ready(0),
      Input::End => {
        self.peer_eof = true;
        Took::ready(0)
      }
    }
  }

  fn output(&mut self, _now: Instant, room: &mut Self::Room<'_>) -> Self::Left {
    let mut written = 0;
    while room.remaining() > 0 {
      let Some(b) = self.pending.pop_front() else {
        break;
      };
      written += room.write(&[b]);
    }
    if !self.pending.is_empty() {
      Left::more(written)
    } else if self.peer_eof {
      Left::closed(written)
    } else {
      Left::idle(written)
    }
  }

  fn due(&self) -> Option<Instant> {
    None
  }

  fn run(&mut self, _now: Instant) {}

  fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
    Ended::done()
  }

  fn is_owed(&self) -> bool {
    !self.pending.is_empty()
  }
}

struct CollectingClient {
  to_send: Vec<u8>,
  sent: usize,
  received: Vec<u8>,
  peer_eof: bool,
}

impl CollectingClient {
  fn new(payload: Vec<u8>) -> Self {
    Self {
      to_send: payload,
      sent: 0,
      received: Vec::new(),
      peer_eof: false,
    }
  }
}

impl Machine for CollectingClient {
  type Instant = Instant;
  type Took = Took;
  type Room<'a> = Room<'a>;
  type Left = Left;
  type End = EndReason;
  type Ended = Ended;

  fn input(&mut self, _now: Instant, input: Input<'_>) -> Self::Took {
    match input {
      Input::Octets(octets) => {
        self.received.extend_from_slice(octets);
        Took::ready(octets.len())
      }
      Input::Border => Took::ready(0),
      Input::End => {
        self.peer_eof = true;
        Took::ready(0)
      }
    }
  }

  fn output(&mut self, _now: Instant, room: &mut Self::Room<'_>) -> Self::Left {
    if self.sent >= self.to_send.len() {
      return Left::closed(0);
    }
    let n = room.write(&self.to_send[self.sent..]);
    self.sent += n;
    if self.sent >= self.to_send.len() {
      Left::closed(n)
    } else {
      Left::more(n)
    }
  }

  fn due(&self) -> Option<Instant> {
    None
  }

  fn run(&mut self, _now: Instant) {}

  fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
    Ended::done()
  }

  fn is_owed(&self) -> bool {
    !self.peer_eof
  }
}

// ── Pipe tests: echo, hang, chunk-size divergence, half-close, pacing, end-retry, memory ───

#[test]
fn echo_machine_round_trips_orderly_and_traces_match_for_equal_seeds() {
  let payload: Vec<u8> = (0..512).map(|i| (i % 251) as u8).collect();
  let config = PipeConfig::new()
    .with_max_chunk(37)
    .with_max_write_room(53)
    .with_delay_range(Duration::from_micros(50), Duration::from_millis(3))
    .with_slow_read_chance_pct(25)
    .with_max_read_pause(Duration::from_millis(4));

  for seed in 1u64..=25 {
    let mut c1 = EchoClient::new(payload.clone());
    let mut s1 = EchoServer::new();
    let r1 = PipeSim::run(seed, &config, &mut c1, &mut s1).expect("echo run 1");
    assert_eq!(c1.received, payload);
    assert_eq!(c1.ended_reason, Some(EndReason::Orderly));
    assert_eq!(s1.ended_reason, Some(EndReason::Orderly));
    assert_eq!(r1.client_octets(), payload.len() as u64);
    assert_eq!(r1.server_octets(), payload.len() as u64);
    assert!(
      r1.trace()
        .iter()
        .any(|ev| ev.kind() == TraceKind::HalfClose)
    );

    let mut c2 = EchoClient::new(payload.clone());
    let mut s2 = EchoServer::new();
    let r2 = PipeSim::run(seed, &config, &mut c2, &mut s2).expect("echo run 2");
    assert_eq!(c2.received, payload);
    assert_eq!(r1.trace(), r2.trace());
    assert_eq!(r1, r2);
  }
}

#[test]
fn half_close_allows_reverse_direction_to_continue_before_orderly_end() {
  struct AnswerAfterHalfCloseServer {
    got_eof: bool,
    response: Vec<u8>,
    sent: usize,
    ended: Option<EndReason>,
  }

  impl Machine for AnswerAfterHalfCloseServer {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, input: Input<'_>) -> Self::Took {
      match input {
        Input::Octets(octets) => Took::ready(octets.len()),
        Input::Border => Took::ready(0),
        Input::End => {
          self.got_eof = true;
          Took::ready(0)
        }
      }
    }

    fn output(&mut self, _now: Instant, room: &mut Self::Room<'_>) -> Self::Left {
      if !self.got_eof {
        return Left::idle(0);
      }
      let n = room.write(&self.response[self.sent..]);
      self.sent += n;
      if self.sent >= self.response.len() {
        Left::closed(n)
      } else {
        Left::more(n)
      }
    }

    fn due(&self) -> Option<Instant> {
      None
    }

    fn run(&mut self, _now: Instant) {}

    fn end(&mut self, _now: Instant, why: Self::End) -> Self::Ended {
      self.ended = Some(why);
      Ended::done()
    }

    fn is_owed(&self) -> bool {
      self.sent < self.response.len()
    }
  }

  let response: Vec<u8> = (0..200).map(|i| i as u8).collect();
  let config = PipeConfig::new().with_max_chunk(17).with_max_write_room(23);
  let mut client = CollectingClient::new(b"go".to_vec());
  let mut server = AnswerAfterHalfCloseServer {
    got_eof: false,
    response: response.clone(),
    sent: 0,
    ended: None,
  };

  let report = PipeSim::run(11, &config, &mut client, &mut server).expect("half-close run");
  assert_eq!(client.received, response);
  assert_eq!(server.ended, Some(EndReason::Orderly));
  let half_close_pos = report
    .trace()
    .iter()
    .position(|ev| ev.side() == Some(Side::Server) && ev.kind() == TraceKind::HalfClose)
    .expect("server saw half-close");
  let server_out_pos = report
    .trace()
    .iter()
    .position(|ev| {
      ev.side() == Some(Side::Server) && matches!(ev.kind(), TraceKind::Output(o) if o.octets() > 0)
    })
    .expect("server wrote after half-close");
  assert!(half_close_pos < server_out_pos);
}

#[test]
fn end_may_be_asked_again_after_pending_until_done() {
  struct PendingEndServer {
    inner: EchoServer,
    finish_at: Option<Instant>,
    handler_done: bool,
    end_calls: usize,
  }

  impl Machine for PendingEndServer {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, now: Instant, input: Input<'_>) -> Self::Took {
      self.inner.input(now, input)
    }

    fn output(&mut self, now: Instant, room: &mut Self::Room<'_>) -> Self::Left {
      self.inner.output(now, room)
    }

    fn due(&self) -> Option<Instant> {
      self.finish_at
    }

    fn run(&mut self, now: Instant) {
      if self.finish_at.is_some_and(|t| now >= t) {
        self.finish_at = None;
        self.handler_done = true;
      }
    }

    fn end(&mut self, now: Instant, why: Self::End) -> Self::Ended {
      self.end_calls += 1;
      let _ = self.inner.end(now, why);
      if self.handler_done {
        Ended::done()
      } else {
        self.finish_at = Some(now.saturating_add(Duration::from_millis(10)));
        Ended::pending()
      }
    }

    fn is_owed(&self) -> bool {
      self.inner.is_owed() || !self.handler_done
    }
  }

  let payload = b"mutation-outlives-carrier".to_vec();
  let config = PipeConfig::new().with_delay(Duration::from_millis(1));
  let mut client = EchoClient::new(payload.clone());
  let mut server = PendingEndServer {
    inner: EchoServer::new(),
    finish_at: None,
    handler_done: false,
    end_calls: 0,
  };

  let report = PipeSim::run(7, &config, &mut client, &mut server).expect("pending end completes");
  assert_eq!(client.received, payload);
  assert_eq!(server.end_calls, 2);
  assert!(report.at() >= Instant::from_millis(10));

  let server_ends: Vec<EndStatus> = report
    .trace()
    .iter()
    .filter_map(|ev| match (ev.side(), ev.kind()) {
      (Some(Side::Server), TraceKind::End(e)) => Some(e.status()),
      _ => None,
    })
    .collect();
  assert_eq!(server_ends, vec![EndStatus::Pending, EndStatus::Done]);
}

#[test]
fn pipe_rate_delay_and_max_held_enforce_100mbit_20ms_32kib_budget() {
  let config = PipeConfig::paced(100_000_000, Duration::from_millis(20), 32 * 1024)
    .with_max_chunk(4096)
    .with_max_write_room(8192)
    .with_slow_read_chance_pct(0);

  assert_eq!(config.rate_bytes_per_sec(), Some(12_500_000));
  assert_eq!(config.min_delay(), Duration::from_millis(20));
  assert_eq!(config.max_delay(), Duration::from_millis(20));
  assert_eq!(config.max_held(), Some(32 * 1024));

  let payload: Vec<u8> = (0..131_072).map(|i| (i % 251) as u8).collect();
  let mut client = EchoClient::new(payload.clone());
  let mut server = EchoServer::new();
  let report = PipeSim::run(19, &config, &mut client, &mut server).expect("paced pipe run");

  assert_eq!(client.received, payload);
  // At least one round-trip (40 ms) plus serialization time for 128 KiB at 100 Mbit/s (~10.48 ms).
  assert!(
    report.at() >= Instant::from_millis(50),
    "expected >= 50 ms virtual time, got {}",
    report.at()
  );

  // Verify max_held actively throttles a sender when the receiver pauses reading.
  struct DelayedReaderServer {
    unpause_at: Instant,
    paused: bool,
    inner: EchoServer,
  }

  impl Machine for DelayedReaderServer {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, now: Instant, input: Input<'_>) -> Self::Took {
      if self.paused && now < self.unpause_at {
        return Took::paused(0);
      }
      self.inner.input(now, input)
    }

    fn output(&mut self, now: Instant, room: &mut Self::Room<'_>) -> Self::Left {
      self.inner.output(now, room)
    }

    fn due(&self) -> Option<Instant> {
      if self.paused {
        Some(self.unpause_at)
      } else {
        None
      }
    }

    fn run(&mut self, now: Instant) {
      if now >= self.unpause_at {
        self.paused = false;
      }
    }

    fn end(&mut self, now: Instant, why: Self::End) -> Self::Ended {
      self.inner.end(now, why)
    }

    fn is_owed(&self) -> bool {
      self.inner.is_owed()
    }
  }

  let tiny_cap = PipeConfig::new()
    .with_delay(Duration::ZERO)
    .with_max_write_room(64)
    .with_max_chunk(64)
    .with_max_held(Some(32))
    .with_slow_read_chance_pct(0);
  let small_payload = vec![0x5a; 128];
  let mut c = EchoClient::new(small_payload.clone());
  let mut s = DelayedReaderServer {
    unpause_at: Instant::from_millis(50),
    paused: true,
    inner: EchoServer::new(),
  };
  let rep = PipeSim::run(3, &tiny_cap, &mut c, &mut s).expect("max_held throttled run");
  assert_eq!(c.received, small_payload);

  // Before the server unpauses at 50 ms, client could emit at most 32 octets into c2s.
  let sent_before_unpause: usize = rep
    .trace()
    .iter()
    .filter(|ev| ev.at() < Instant::from_millis(50) && ev.side() == Some(Side::Client))
    .filter_map(|ev| match ev.kind() {
      TraceKind::Output(o) => Some(o.octets()),
      _ => None,
    })
    .sum();
  assert!(
    sent_before_unpause <= 32,
    "pipe held {sent_before_unpause} > 32 octets while receiver was paused"
  );
}

#[test]
fn memory_gate_refuses_kth_request_in_run_with() {
  struct AllocatingEchoServer {
    gate: MemoryGate,
    inner: EchoServer,
    refused: usize,
  }

  impl Machine for AllocatingEchoServer {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, now: Instant, input: Input<'_>) -> Self::Took {
      match input {
        Input::Octets(octets) => {
          if self.gate.ask().is_err() {
            self.refused += 1;
            return Took::closed(0);
          }
          self.inner.input(now, Input::Octets(octets))
        }
        other => self.inner.input(now, other),
      }
    }

    fn output(&mut self, now: Instant, room: &mut Self::Room<'_>) -> Self::Left {
      if self.refused > 0 {
        return Left::idle(0);
      }
      self.inner.output(now, room)
    }

    fn due(&self) -> Option<Instant> {
      None
    }

    fn run(&mut self, _now: Instant) {}

    fn end(&mut self, now: Instant, why: Self::End) -> Self::Ended {
      self.inner.end(now, why)
    }

    fn is_owed(&self) -> bool {
      self.inner.is_owed()
    }
  }

  let payload = b"abcdef0123456789".to_vec();
  let config = PipeConfig::new()
    .with_max_chunk(4)
    .with_max_write_room(4)
    .with_delay(Duration::ZERO)
    .with_slow_read_chance_pct(0);

  let baseline_gate = MemoryGate::unlimited();
  assert_eq!(baseline_gate.rule(), MemoryRule::Unlimited);
  let (c, s, _) = PipeSim::run_with(9, &config, baseline_gate.clone(), |mem| {
    (
      EchoClient::new(payload.clone()),
      AllocatingEchoServer {
        gate: mem,
        inner: EchoServer::new(),
        refused: 0,
      },
    )
  })
  .expect("unlimited memory run");
  assert_eq!(c.received, payload);
  assert_eq!(s.refused, 0);
  let total_asks = baseline_gate.asks();
  assert!(total_asks >= 4);

  // Refusing the k-th asking for memory is caught at every k in 0..total_asks.
  for k in 0..total_asks {
    let gate = MemoryGate::refuse_only(k);
    assert_eq!(gate.rule(), MemoryRule::RefuseOnly(k));
    let res = PipeSim::run_with(9, &config, gate.clone(), |mem| {
      (
        EchoClient::new(payload.clone()),
        AllocatingEchoServer {
          gate: mem,
          inner: EchoServer::new(),
          refused: 0,
        },
      )
    });
    let Err(err) = res else {
      panic!("expected hang");
    };
    assert_eq!(err.kind(), SimErrorKind::Hang);
    assert_eq!(gate.refusals(), 1);
  }

  // Verify RefuseFrom refuses k and every subsequent ask, and reset works cleanly.
  let from_gate = MemoryGate::refuse_from(2);
  assert_eq!(from_gate.rule(), MemoryRule::RefuseFrom(2));
  assert_eq!(from_gate.ask(), Ok(()));
  assert_eq!(from_gate.ask(), Ok(()));
  assert_eq!(from_gate.ask(), Err(MemoryRefused));
  assert_eq!(from_gate.ask(), Err(MemoryRefused));
  assert_eq!(from_gate.asks(), 4);
  assert_eq!(from_gate.refusals(), 2);
  from_gate.reset();
  assert_eq!(from_gate.asks(), 0);
  assert_eq!(from_gate.refusals(), 0);
  assert_eq!(from_gate.ask(), Ok(()));
}

#[test]
fn octet_holder_machine_is_caught_as_hang() {
  let payload = b"keep one octet back".to_vec();
  let config = PipeConfig::new().with_max_chunk(7);

  for seed in 1u64..=10 {
    let mut client = EchoClient::new(payload.clone());
    let mut server = HoldOneServer::new();
    let err = PipeSim::run(seed, &config, &mut client, &mut server).unwrap_err();
    assert_eq!(err.kind(), SimErrorKind::Hang);
    assert_eq!(client.received.len(), payload.len() - 1);
    assert_eq!(server.held.len(), 1);
    assert!(!err.trace().is_empty());
  }
}

#[test]
fn chunk_size_dependent_machine_is_caught_by_comparing_seeds() {
  let payload: Vec<u8> = (0..128).map(|i| (i * 3) as u8).collect();
  let config = PipeConfig::new().with_max_chunk(32).with_max_write_room(64);

  let mut baseline: Option<Vec<u8>> = None;
  let mut saw_difference = false;

  for seed in 1u64..=20 {
    let mut client = CollectingClient::new(payload.clone());
    let mut server = ChunkDependentServer::new();
    PipeSim::run(seed, &config, &mut client, &mut server).expect("chunk-dependent run finishes");

    match &baseline {
      None => baseline = Some(client.received),
      Some(first) if first != &client.received => {
        saw_difference = true;
        break;
      }
      Some(_) => {}
    }
  }

  assert!(
    saw_difference,
    "comparing seeds must expose a machine whose answer depends on piece sizes"
  );
}

#[test]
fn pipe_break_at_exact_octet_notifies_both_sides() {
  let payload = vec![0xab; 100];
  let config = PipeConfig::new()
    .with_max_chunk(16)
    .with_break_after_octets(Some(17));

  let mut client = EchoClient::new(payload);
  let mut server = EchoServer::new();
  let report = PipeSim::run(42, &config, &mut client, &mut server).expect("clean break handling");

  assert_eq!(report.client_octets() + report.server_octets(), 17);
  assert_eq!(client.ended_reason, Some(EndReason::Broken));
  assert_eq!(server.ended_reason, Some(EndReason::Broken));
  assert!(
    report
      .trace()
      .iter()
      .any(|ev| { matches!(ev.kind(), TraceKind::PipeBreak(b) if b.at_octet() == 17) })
  );
}

#[test]
fn seeded_program_steps_drive_take_give_stop_and_idle_deterministically() {
  struct ProgramDrivenClient {
    to_give: usize,
    given: usize,
    pending_out: VecDeque<u8>,
    received_in: VecDeque<u8>,
    taken: usize,
    stopped: bool,
    peer_eof: bool,
    actions_seen: Vec<ProgramAction>,
  }

  impl ProgramDrivenClient {
    fn new(count: usize) -> Self {
      Self {
        to_give: count,
        given: 0,
        pending_out: VecDeque::new(),
        received_in: VecDeque::new(),
        taken: 0,
        stopped: false,
        peer_eof: false,
        actions_seen: Vec::new(),
      }
    }
  }

  impl Machine for ProgramDrivenClient {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, input: Input<'_>) -> Self::Took {
      match input {
        Input::Octets(octets) => {
          self.received_in.extend(octets.iter().copied());
          Took::ready(octets.len())
        }
        Input::Border => Took::ready(0),
        Input::End => {
          self.peer_eof = true;
          Took::ready(0)
        }
      }
    }

    fn output(&mut self, _now: Instant, room: &mut Self::Room<'_>) -> Self::Left {
      let mut written = 0;
      while room.remaining() > 0 {
        let Some(b) = self.pending_out.pop_front() else {
          break;
        };
        written += room.write(&[b]);
      }
      if !self.pending_out.is_empty() {
        Left::more(written)
      } else if self.given >= self.to_give || self.stopped {
        Left::closed(written)
      } else {
        Left::idle(written)
      }
    }

    fn due(&self) -> Option<Instant> {
      None
    }

    fn run(&mut self, _now: Instant) {}

    fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
      self.stopped = true;
      if self.received_in.is_empty() {
        Ended::done()
      } else {
        Ended::pending()
      }
    }

    fn can_program_step(&self) -> bool {
      (!self.stopped && self.given < self.to_give) || !self.received_in.is_empty()
    }

    fn program_step(&mut self, _now: Instant, action: ProgramAction) {
      self.actions_seen.push(action);
      match action {
        ProgramAction::Give if !self.stopped && self.given < self.to_give => {
          self.pending_out.push_back(self.given as u8);
          self.given += 1;
        }
        ProgramAction::Take => {
          if self.received_in.pop_front().is_some() {
            self.taken += 1;
          }
        }
        ProgramAction::Stop if self.given >= 2 => {
          self.stopped = true;
        }
        ProgramAction::Give | ProgramAction::Stop | ProgramAction::Idle => {}
      }
    }

    fn is_owed(&self) -> bool {
      !self.peer_eof || !self.received_in.is_empty()
    }
  }

  let config = PipeConfig::new().with_max_read_pause(Duration::from_millis(2));
  let mut c1 = ProgramDrivenClient::new(8);
  let mut s1 = EchoServer::new();
  let r1 = PipeSim::run(777, &config, &mut c1, &mut s1).expect("program run 1");

  let mut c2 = ProgramDrivenClient::new(8);
  let mut s2 = EchoServer::new();
  let r2 = PipeSim::run(777, &config, &mut c2, &mut s2).expect("program run 2");

  assert_eq!(r1, r2);
  assert_eq!(c1.actions_seen, c2.actions_seen);
  assert_eq!(c1.taken, c1.given);
  assert!(
    r1.trace()
      .iter()
      .any(|ev| matches!(ev.kind(), TraceKind::Program(_)))
  );
}

// ── Timer jump, step limit, and custom associated types (including custom Instant) ─────────

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct CustomInstant(u64);

impl From<Instant> for CustomInstant {
  fn from(value: Instant) -> Self {
    Self(value.as_duration().as_nanos() as u64)
  }
}

impl From<CustomInstant> for Instant {
  fn from(value: CustomInstant) -> Self {
    Instant::from_nanos(value.0)
  }
}

struct CustomTook(usize);
impl From<CustomTook> for Took {
  fn from(value: CustomTook) -> Self {
    Took::ready(value.0)
  }
}

struct CustomRoom<'a>(&'a mut [u8]);
impl<'a> From<&'a mut [u8]> for CustomRoom<'a> {
  fn from(buf: &'a mut [u8]) -> Self {
    Self(buf)
  }
}

struct CustomLeft {
  n: usize,
  done: bool,
}
impl From<CustomLeft> for Left {
  fn from(value: CustomLeft) -> Self {
    if value.done {
      Left::closed(value.n)
    } else if value.n == 0 {
      Left::idle(0)
    } else {
      Left::more(value.n)
    }
  }
}

struct CustomEnd(EndReason);
impl From<EndReason> for CustomEnd {
  fn from(reason: EndReason) -> Self {
    Self(reason)
  }
}

struct CustomEnded;
impl From<CustomEnded> for Ended {
  fn from(_: CustomEnded) -> Self {
    Ended::done()
  }
}

struct CustomTypeMachine {
  wake_at: Option<CustomInstant>,
  fired: bool,
  sent: bool,
  received: Vec<u8>,
  peer_eof: bool,
}

impl Machine for CustomTypeMachine {
  type Instant = CustomInstant;
  type Took = CustomTook;
  type Room<'a> = CustomRoom<'a>;
  type Left = CustomLeft;
  type End = CustomEnd;
  type Ended = CustomEnded;

  fn input(&mut self, _now: CustomInstant, input: Input<'_>) -> Self::Took {
    match input {
      Input::Octets(octets) => {
        self.received.extend_from_slice(octets);
        CustomTook(octets.len())
      }
      Input::Border => CustomTook(0),
      Input::End => {
        self.peer_eof = true;
        CustomTook(0)
      }
    }
  }

  fn output(&mut self, _now: CustomInstant, room: &mut Self::Room<'_>) -> Self::Left {
    if !self.fired {
      return CustomLeft { n: 0, done: false };
    }
    if self.sent {
      return CustomLeft { n: 0, done: true };
    }
    let msg = b"custom";
    let n = msg.len().min(room.0.len());
    room.0[..n].copy_from_slice(&msg[..n]);
    self.sent = n == msg.len();
    CustomLeft { n, done: self.sent }
  }

  fn due(&self) -> Option<CustomInstant> {
    self.wake_at
  }

  fn run(&mut self, now: CustomInstant) {
    if self.wake_at.is_some_and(|t| now >= t) {
      self.wake_at = None;
      self.fired = true;
    }
  }

  fn end(&mut self, _now: CustomInstant, why: Self::End) -> Self::Ended {
    let _ = why.0;
    CustomEnded
  }

  fn is_owed(&self) -> bool {
    self.received.len() < 6 || !self.peer_eof
  }
}

#[test]
fn custom_associated_types_and_virtual_time_jump_to_due() {
  let target = Instant::from_secs(25);
  let config = PipeConfig::new()
    .with_max_write_room(16)
    .with_delay(Duration::ZERO);
  let mut client = CustomTypeMachine {
    wake_at: Some(CustomInstant::from(target)),
    fired: false,
    sent: false,
    received: Vec::new(),
    peer_eof: false,
  };
  let mut server = EchoServer::new();

  let report = PipeSim::run(99, &config, &mut client, &mut server).expect("custom types run");
  assert_eq!(client.received, b"custom");
  assert!(report.at() >= target);
  assert!(
    report
      .trace()
      .iter()
      .any(|ev| { matches!(ev.kind(), TraceKind::TimeJump(j) if j.to() == target) })
  );
}

struct SpinTimerMachine;

impl Machine for SpinTimerMachine {
  type Instant = Instant;
  type Took = Took;
  type Room<'a> = Room<'a>;
  type Left = Left;
  type End = EndReason;
  type Ended = Ended;

  fn input(&mut self, _now: Instant, input: Input<'_>) -> Self::Took {
    match input {
      Input::Octets(octets) => Took::ready(octets.len()),
      Input::Border | Input::End => Took::ready(0),
    }
  }

  fn output(&mut self, _now: Instant, _room: &mut Self::Room<'_>) -> Self::Left {
    Left::idle(0)
  }

  fn due(&self) -> Option<Instant> {
    Some(Instant::ZERO)
  }

  fn run(&mut self, _now: Instant) {}

  fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
    Ended::done()
  }
}

#[test]
fn step_limit_stops_non_terminating_machine() {
  let config = PipeConfig::new().with_max_steps(25);
  let mut a = SpinTimerMachine;
  let mut b = EchoServer::new();

  let err = PipeSim::run(1, &config, &mut a, &mut b).unwrap_err();
  assert_eq!(err.kind(), SimErrorKind::StepLimitExceeded);
  assert_eq!(err.steps(), 25);
}

// ── Second form: QUIC multi-stream (bidi + uni + limit + per-stream window + stop/reset) ───

struct MultiStreamClient {
  outgoing: BTreeMap<StreamId, VecDeque<u8>>,
  received: BTreeMap<StreamId, Vec<u8>>,
  expected: BTreeMap<StreamId, usize>,
  actions: VecDeque<StreamAction>,
  resets_seen: Vec<StreamSignal>,
  stops_seen: Vec<StreamSignal>,
}

impl MultiStreamClient {
  fn new(bidi: &[(StreamId, &[u8])], uni: &[(StreamId, &[u8])]) -> Self {
    let mut outgoing = BTreeMap::new();
    let mut expected = BTreeMap::new();
    for &(id, data) in bidi {
      outgoing.insert(id, VecDeque::from(data.to_vec()));
      expected.insert(id, data.len());
    }
    for &(id, data) in uni {
      outgoing.insert(id, VecDeque::from(data.to_vec()));
    }
    Self {
      outgoing,
      received: BTreeMap::new(),
      expected,
      actions: VecDeque::new(),
      resets_seen: Vec::new(),
      stops_seen: Vec::new(),
    }
  }
}

impl StreamMachine for MultiStreamClient {
  type Instant = Instant;
  type Took = Took;
  type Room<'a> = Room<'a>;
  type Left = Left;
  type End = EndReason;
  type Ended = Ended;

  fn input(&mut self, _now: Instant, stream: StreamId, input: Input<'_>) -> Self::Took {
    match input {
      Input::Octets(octets) => {
        self
          .received
          .entry(stream)
          .or_default()
          .extend_from_slice(octets);
        Took::ready(octets.len())
      }
      Input::Border | Input::End => Took::ready(0),
    }
  }

  fn output(&mut self, _now: Instant, stream: StreamId, room: &mut Self::Room<'_>) -> Self::Left {
    let Some(queue) = self.outgoing.get_mut(&stream) else {
      return Left::closed(0);
    };
    let mut written = 0;
    while room.remaining() > 0 {
      let Some(b) = queue.pop_front() else {
        break;
      };
      written += room.write(&[b]);
    }
    if queue.is_empty() {
      self.outgoing.remove(&stream);
      Left::closed(written)
    } else {
      Left::more(written)
    }
  }

  fn writable_streams(&self, out: &mut Vec<StreamId>) {
    out.extend(self.outgoing.keys().copied());
  }

  fn poll_action(&mut self) -> Option<StreamAction> {
    self.actions.pop_front()
  }

  fn on_reset(&mut self, _now: Instant, signal: StreamSignal) {
    self.resets_seen.push(signal);
    self.expected.remove(&signal.stream());
  }

  fn on_stop_sending(&mut self, _now: Instant, signal: StreamSignal) {
    self.stops_seen.push(signal);
    self.outgoing.remove(&signal.stream());
  }

  fn due(&self) -> Option<Instant> {
    None
  }

  fn run(&mut self, _now: Instant) {}

  fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
    Ended::done()
  }

  fn is_owed(&self) -> bool {
    !self.outgoing.is_empty()
      || self
        .expected
        .iter()
        .any(|(id, &want)| self.received.get(id).map_or(0, Vec::len) < want)
  }
}

struct MultiStreamEchoServer {
  outgoing: BTreeMap<StreamId, VecDeque<u8>>,
  uni_received: BTreeMap<StreamId, Vec<u8>>,
  fin_received: BTreeMap<StreamId, bool>,
  fin_sent: BTreeSet<StreamId>,
  actions: VecDeque<StreamAction>,
  reset_stream_on_input: Option<(StreamId, u64)>,
  pause_stream_until: Option<(StreamId, Instant)>,
}

impl MultiStreamEchoServer {
  fn new() -> Self {
    Self {
      outgoing: BTreeMap::new(),
      uni_received: BTreeMap::new(),
      fin_received: BTreeMap::new(),
      fin_sent: BTreeSet::new(),
      actions: VecDeque::new(),
      reset_stream_on_input: None,
      pause_stream_until: None,
    }
  }
}

impl StreamMachine for MultiStreamEchoServer {
  type Instant = Instant;
  type Took = Took;
  type Room<'a> = Room<'a>;
  type Left = Left;
  type End = EndReason;
  type Ended = Ended;

  fn input(&mut self, now: Instant, stream: StreamId, input: Input<'_>) -> Self::Took {
    if let Some((paused_stream, until)) = self.pause_stream_until
      && paused_stream == stream
      && now < until
    {
      return Took::paused(0);
    }

    if let Some((target, code)) = self.reset_stream_on_input
      && target == stream
    {
      self.reset_stream_on_input = None;
      self
        .actions
        .push_back(StreamAction::StopSending(StreamSignal::new(stream, code)));
      if stream.is_bidi() {
        self
          .actions
          .push_back(StreamAction::Reset(StreamSignal::new(stream, code)));
      }
      return match input {
        Input::Octets(octets) => Took::closed(octets.len()),
        Input::Border | Input::End => Took::closed(0),
      };
    }

    match input {
      Input::Octets(octets) => {
        if stream.is_uni() {
          self
            .uni_received
            .entry(stream)
            .or_default()
            .extend_from_slice(octets);
          return Took::ready(octets.len());
        }
        self
          .outgoing
          .entry(stream)
          .or_default()
          .extend(octets.iter().copied());
        Took::ready(octets.len())
      }
      Input::Border => Took::ready(0),
      Input::End => {
        if stream.is_bidi() {
          self.fin_received.insert(stream, true);
        }
        Took::ready(0)
      }
    }
  }

  fn output(&mut self, _now: Instant, stream: StreamId, room: &mut Self::Room<'_>) -> Self::Left {
    let fin_seen = self.fin_received.get(&stream).copied().unwrap_or(false);
    let is_server_uni = stream.is_uni() && stream.initiator() == Side::Server;
    let Some(queue) = self.outgoing.get_mut(&stream) else {
      return if fin_seen || is_server_uni {
        self.fin_sent.insert(stream);
        Left::closed(0)
      } else {
        Left::idle(0)
      };
    };

    let mut written = 0;
    while room.remaining() > 0 {
      let Some(b) = queue.pop_front() else {
        break;
      };
      written += room.write(&[b]);
    }

    if !queue.is_empty() {
      Left::more(written)
    } else if fin_seen || is_server_uni {
      self.outgoing.remove(&stream);
      self.fin_sent.insert(stream);
      Left::closed(written)
    } else {
      Left::idle(written)
    }
  }

  fn writable_streams(&self, out: &mut Vec<StreamId>) {
    for (&stream, queue) in &self.outgoing {
      if self.fin_sent.contains(&stream) {
        continue;
      }
      let is_server_uni = stream.is_uni() && stream.initiator() == Side::Server;
      if !queue.is_empty()
        || is_server_uni
        || self.fin_received.get(&stream).copied().unwrap_or(false)
      {
        out.push(stream);
      }
    }
    for (&stream, &fin) in &self.fin_received {
      if fin && !self.fin_sent.contains(&stream) && !self.outgoing.contains_key(&stream) {
        out.push(stream);
      }
    }
  }

  fn poll_action(&mut self) -> Option<StreamAction> {
    self.actions.pop_front()
  }

  fn due(&self) -> Option<Instant> {
    self.pause_stream_until.map(|(_, until)| until)
  }

  fn run(&mut self, now: Instant) {
    if let Some((_, until)) = self.pause_stream_until
      && now >= until
    {
      self.pause_stream_until = None;
    }
  }

  fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
    Ended::done()
  }

  fn is_owed(&self) -> bool {
    self.outgoing.values().any(|q| !q.is_empty())
  }
}

#[test]
fn multi_stream_supports_bidi_and_uni_streams_with_limit_stop_and_reset() {
  let b0 = StreamId::client_bidi(0);
  let b1 = StreamId::client_bidi(1);
  let b2 = StreamId::client_bidi(2);
  let u0 = StreamId::client_uni(0);
  let su0 = StreamId::server_uni(0);

  assert_eq!(b0.direction(), StreamDirection::Bidi);
  assert_eq!(u0.direction(), StreamDirection::Uni);
  assert_eq!(u0.initiator(), Side::Client);
  assert!(u0.can_send(Side::Client));
  assert!(!u0.can_send(Side::Server));
  assert!(su0.can_send(Side::Server));
  assert!(!su0.can_send(Side::Client));

  let s0: Vec<u8> = (0..120).map(|i| i as u8).collect();
  let s1: Vec<u8> = (0..80).map(|i| (i + 100) as u8).collect();
  let s2: Vec<u8> = (0..60).map(|i| (255 - i) as u8).collect();
  let su: Vec<u8> = b"one-way-topic-or-blob-payload".to_vec();
  let srv_push: Vec<u8> = b"server-opened-one-way-stream".to_vec();

  let config = StreamConfig::new()
    .with_max_chunk(19)
    .with_max_write_room(29)
    .with_delay_range(Duration::from_micros(10), Duration::from_millis(5))
    .with_slow_read_chance_pct(30)
    .with_max_read_pause(Duration::from_millis(4))
    .with_max_open_streams(Some(2));

  // Determinism with bidi + client uni + server uni streams under a 2-stream limit.
  let mut c1 = MultiStreamClient::new(&[(b0, &s0), (b1, &s1), (b2, &s2)], &[(u0, &su)]);
  c1.expected.insert(su0, srv_push.len());
  let mut srv1 = MultiStreamEchoServer::new();
  srv1.outgoing.insert(su0, VecDeque::from(srv_push.clone()));
  let r1 = StreamSim::run(123, &config, &mut c1, &mut srv1).expect("multi-stream run 1");

  let mut c2 = MultiStreamClient::new(&[(b0, &s0), (b1, &s1), (b2, &s2)], &[(u0, &su)]);
  c2.expected.insert(su0, srv_push.len());
  let mut srv2 = MultiStreamEchoServer::new();
  srv2.outgoing.insert(su0, VecDeque::from(srv_push.clone()));
  let r2 = StreamSim::run(123, &config, &mut c2, &mut srv2).expect("multi-stream run 2");

  assert_eq!(r1, r2);
  assert_eq!(c1.received.get(&b0).unwrap(), &s0);
  assert_eq!(c1.received.get(&b1).unwrap(), &s1);
  assert_eq!(c1.received.get(&b2).unwrap(), &s2);
  assert_eq!(c1.received.get(&su0).unwrap(), &srv_push);
  assert_eq!(srv1.uni_received.get(&u0).unwrap(), &su);

  // Stop + reset on b1 with a 64-bit QUIC code leaves b0, b2, and u0 intact.
  let code64 = (1u64 << 40) + 77;
  let mut c3 = MultiStreamClient::new(&[(b0, &s0), (b1, &s1), (b2, &s2)], &[(u0, &su)]);
  let mut srv3 = MultiStreamEchoServer::new();
  srv3.reset_stream_on_input = Some((b1, code64));
  let r3 = StreamSim::run(55, &config, &mut c3, &mut srv3).expect("multi-stream reset run");

  assert_eq!(c3.received.get(&b0).unwrap(), &s0);
  assert_eq!(c3.received.get(&b2).unwrap(), &s2);
  assert_eq!(srv3.uni_received.get(&u0).unwrap(), &su);
  assert_eq!(c3.resets_seen, vec![StreamSignal::new(b1, code64)]);
  assert_eq!(c3.stops_seen, vec![StreamSignal::new(b1, code64)]);
  assert!(r3.trace().iter().any(|ev| {
    matches!(ev.kind(), TraceKind::StreamReset(sig) if sig == StreamSignal::new(b1, code64))
  }));
}

#[test]
fn multi_stream_window_holds_back_sender_on_not_yet_without_blocking_other_streams() {
  let b0 = StreamId::client_bidi(0);
  let b1 = StreamId::client_bidi(1);
  let s0: Vec<u8> = (0..256).map(|i| (i % 251) as u8).collect();
  let s1: Vec<u8> = (0..64).map(|i| (255 - i) as u8).collect();
  let unpause_at = Instant::from_millis(50);

  let config = StreamConfig::new()
    .with_max_chunk(16)
    .with_max_write_room(32)
    .with_delay_range(Duration::ZERO, Duration::ZERO)
    .with_slow_read_chance_pct(0)
    .with_stream_window(Some(32));
  assert_eq!(config.stream_window(), Some(32));

  let mut client = MultiStreamClient::new(&[(b0, &s0), (b1, &s1)], &[]);
  let mut server = MultiStreamEchoServer::new();
  server.pause_stream_until = Some((b0, unpause_at));

  let report = StreamSim::run(21, &config, &mut client, &mut server).expect("windowed stream run");
  assert_eq!(client.received.get(&b0).unwrap(), &s0);
  assert_eq!(client.received.get(&b1).unwrap(), &s1);

  // While server returned InputNeed::Paused ("not yet") on b0 before 50 ms, b0's 32-octet window
  // held the client back to at most 32 octets, whereas b1 transferred all 64 octets freely.
  let b0_sent_before_unpause: usize = report
    .trace()
    .iter()
    .filter(|ev| ev.at() < unpause_at && ev.side() == Some(Side::Client))
    .filter_map(|ev| match ev.kind() {
      TraceKind::StreamOutput(o) if o.stream() == b0 => Some(o.octets()),
      _ => None,
    })
    .sum();
  let b1_recv_before_unpause: usize = report
    .trace()
    .iter()
    .filter(|ev| ev.at() < unpause_at && ev.side() == Some(Side::Client))
    .filter_map(|ev| match ev.kind() {
      TraceKind::StreamInput(i) if i.stream() == b1 => Some(i.taken()),
      _ => None,
    })
    .sum();
  assert!(
    b0_sent_before_unpause <= 32,
    "paused stream b0 sent {b0_sent_before_unpause} > 32 window octets"
  );
  assert_eq!(
    b1_recv_before_unpause,
    s1.len(),
    "sibling stream b1 must complete while b0 is backpressured"
  );
}

#[test]
fn multi_stream_independence_allows_stream_to_overtake_paused_stream() {
  let b0 = StreamId::client_bidi(0);
  let b1 = StreamId::client_bidi(1);
  let s0 = vec![0x11; 64];
  let s1 = vec![0x22; 16];
  let config = StreamConfig::new()
    .with_max_chunk(8)
    .with_max_write_room(8)
    .with_delay_range(Duration::from_millis(1), Duration::from_millis(5))
    .with_slow_read_chance_pct(50)
    .with_max_read_pause(Duration::from_millis(20));

  let mut saw_interleaving = false;
  for seed in 1u64..=15 {
    let mut c = MultiStreamClient::new(&[(b0, &s0), (b1, &s1)], &[]);
    let mut s = MultiStreamEchoServer::new();
    let report = StreamSim::run(seed, &config, &mut c, &mut s).expect("interleaved run");
    assert_eq!(c.received.get(&b0).unwrap(), &s0);
    assert_eq!(c.received.get(&b1).unwrap(), &s1);

    let first_b1 = report
      .trace()
      .iter()
      .position(|ev| matches!(ev.kind(), TraceKind::StreamInput(t) if t.stream() == b1));
    let last_b0 = report
      .trace()
      .iter()
      .rposition(|ev| matches!(ev.kind(), TraceKind::StreamInput(t) if t.stream() == b0));
    if let (Some(f1), Some(l0)) = (first_b1, last_b0)
      && f1 < l0
    {
      saw_interleaving = true;
      break;
    }
  }

  assert!(
    saw_interleaving,
    "independent streams must progress concurrently without head-of-line blocking"
  );
}

// ── Third form: WebSocket message-bordered simulator ───────────────────────────────────────

struct MessageEchoClient {
  to_send: VecDeque<Vec<u8>>,
  current_in: Vec<u8>,
  received: Vec<Vec<u8>>,
  expected_count: usize,
  peer_eof: bool,
  ended: Option<EndReason>,
}

impl MessageEchoClient {
  fn new(messages: Vec<Vec<u8>>) -> Self {
    let expected_count = messages.len();
    Self {
      to_send: VecDeque::from(messages),
      current_in: Vec::new(),
      received: Vec::new(),
      expected_count,
      peer_eof: false,
      ended: None,
    }
  }
}

impl Machine for MessageEchoClient {
  type Instant = Instant;
  type Took = Took;
  type Room<'a> = Room<'a>;
  type Left = Left;
  type End = EndReason;
  type Ended = Ended;

  fn input(&mut self, _now: Instant, input: Input<'_>) -> Self::Took {
    match input {
      Input::Octets(octets) => {
        self.current_in.extend_from_slice(octets);
        Took::ready(octets.len())
      }
      Input::Border => {
        let msg = core::mem::take(&mut self.current_in);
        self.received.push(msg);
        Took::ready(0)
      }
      Input::End => {
        self.peer_eof = true;
        Took::ready(0)
      }
    }
  }

  fn output(&mut self, _now: Instant, room: &mut Self::Room<'_>) -> Self::Left {
    if self.ended.is_some() {
      return Left::closed(0);
    }
    let Some(msg) = self.to_send.pop_front() else {
      return Left::closed(0);
    };
    let n = room.write(&msg);
    assert_eq!(n, msg.len());
    if self.to_send.is_empty() {
      Left::closed(n)
    } else {
      Left::more(n)
    }
  }

  fn due(&self) -> Option<Instant> {
    None
  }

  fn run(&mut self, _now: Instant) {}

  fn end(&mut self, _now: Instant, why: Self::End) -> Self::Ended {
    self.ended = Some(why);
    Ended::done()
  }

  fn is_owed(&self) -> bool {
    if matches!(self.ended, Some(EndReason::Broken)) {
      return false;
    }
    self.received.len() < self.expected_count || !self.peer_eof
  }
}

struct MessageEchoServer {
  current_in: Vec<u8>,
  pending: VecDeque<Vec<u8>>,
  max_take_per_call: usize,
  peer_eof: bool,
  ended: Option<EndReason>,
}

impl MessageEchoServer {
  fn new(max_take_per_call: usize) -> Self {
    Self {
      current_in: Vec::new(),
      pending: VecDeque::new(),
      max_take_per_call,
      peer_eof: false,
      ended: None,
    }
  }
}

impl Machine for MessageEchoServer {
  type Instant = Instant;
  type Took = Took;
  type Room<'a> = Room<'a>;
  type Left = Left;
  type End = EndReason;
  type Ended = Ended;

  fn input(&mut self, _now: Instant, input: Input<'_>) -> Self::Took {
    match input {
      Input::Octets(octets) => {
        let take = octets.len().min(self.max_take_per_call);
        self.current_in.extend_from_slice(&octets[..take]);
        Took::ready(take)
      }
      Input::Border => {
        let msg = core::mem::take(&mut self.current_in);
        self.pending.push_back(msg);
        Took::ready(0)
      }
      Input::End => {
        self.peer_eof = true;
        Took::ready(0)
      }
    }
  }

  fn output(&mut self, _now: Instant, room: &mut Self::Room<'_>) -> Self::Left {
    if self.ended.is_some() {
      return Left::closed(0);
    }
    let Some(msg) = self.pending.pop_front() else {
      return if self.peer_eof {
        Left::closed(0)
      } else {
        Left::idle(0)
      };
    };
    let n = room.write(&msg);
    assert_eq!(n, msg.len());
    if !self.pending.is_empty() {
      Left::more(n)
    } else if self.peer_eof {
      Left::closed(n)
    } else {
      Left::idle(n)
    }
  }

  fn due(&self) -> Option<Instant> {
    None
  }

  fn run(&mut self, _now: Instant) {}

  fn end(&mut self, _now: Instant, why: Self::End) -> Self::Ended {
    self.ended = Some(why);
    if matches!(why, EndReason::Broken | EndReason::Shutdown) {
      self.pending.clear();
    }
    Ended::done()
  }

  fn is_owed(&self) -> bool {
    !matches!(self.ended, Some(EndReason::Broken)) && !self.pending.is_empty()
  }
}

#[test]
fn message_sim_preserves_exact_websocket_message_boundaries_with_border_events() {
  let msgs = vec![b"first-message".to_vec(), vec![0x42; 512], b"last".to_vec()];
  let config = MessageConfig::new()
    .with_delay_range(Duration::from_micros(50), Duration::from_millis(2))
    .with_slow_read_chance_pct(35)
    .with_max_read_pause(Duration::from_millis(3));

  // Server reads at most 64 octets per Input::Octets call, proving Input::Border is delivered
  // strictly once per message after all octets of that message are consumed.
  let mut c1 = MessageEchoClient::new(msgs.clone());
  let mut s1 = MessageEchoServer::new(64);
  let r1 = MessageSim::run(314, &config, &mut c1, &mut s1).expect("message sim 1");
  assert_eq!(c1.received, msgs);
  assert_eq!(c1.ended, Some(EndReason::Orderly));
  assert_eq!(s1.ended, Some(EndReason::Orderly));

  let client_borders = r1
    .trace()
    .iter()
    .filter(|ev| ev.side() == Some(Side::Client) && ev.kind() == TraceKind::MessageBorder)
    .count();
  let server_borders = r1
    .trace()
    .iter()
    .filter(|ev| ev.side() == Some(Side::Server) && ev.kind() == TraceKind::MessageBorder)
    .count();
  assert_eq!(client_borders, msgs.len());
  assert_eq!(server_borders, msgs.len());

  let mut c2 = MessageEchoClient::new(msgs.clone());
  let mut s2 = MessageEchoServer::new(64);
  let r2 = MessageSim::run(314, &config, &mut c2, &mut s2).expect("message sim 2");
  assert_eq!(r1, r2);

  // Breaking after 2 transmitted messages notifies both sides cleanly.
  let break_cfg = config.with_break_after_messages(Some(2));
  let mut c3 = MessageEchoClient::new(msgs);
  let mut s3 = MessageEchoServer::new(usize::MAX);
  let r3 = MessageSim::run(314, &break_cfg, &mut c3, &mut s3).expect("message break");
  assert_eq!(c3.ended, Some(EndReason::Broken));
  assert_eq!(s3.ended, Some(EndReason::Broken));
  assert!(
    r3.trace()
      .iter()
      .any(|ev| { matches!(ev.kind(), TraceKind::MessageBreak(b) if b.at_message() == 2) })
  );
}

// ── Duration as Machine::Instant and Output-driven InputNeed::Paused recovery ───────────────

struct DurationBackpressureServer {
  pending: VecDeque<u8>,
  max_pending: usize,
  peer_eof: bool,
  paused_count: usize,
  last_seen: Duration,
}

impl DurationBackpressureServer {
  fn new(max_pending: usize) -> Self {
    Self {
      pending: VecDeque::new(),
      max_pending,
      peer_eof: false,
      paused_count: 0,
      last_seen: Duration::ZERO,
    }
  }
}

impl Machine for DurationBackpressureServer {
  type Instant = Duration;
  type Took = Took;
  type Room<'a> = Room<'a>;
  type Left = Left;
  type End = EndReason;
  type Ended = Ended;

  fn input(&mut self, now: Duration, input: Input<'_>) -> Self::Took {
    self.last_seen = now;
    match input {
      Input::Octets(octets) => {
        if self.pending.len() >= self.max_pending {
          self.paused_count += 1;
          return Took::paused(0);
        }
        let room = self.max_pending - self.pending.len();
        let take = octets.len().min(room);
        self.pending.extend(octets[..take].iter().copied());
        if self.pending.len() >= self.max_pending {
          self.paused_count += 1;
          Took::paused(take)
        } else {
          Took::ready(take)
        }
      }
      Input::Border => Took::ready(0),
      Input::End => {
        self.peer_eof = true;
        Took::ready(0)
      }
    }
  }

  fn output(&mut self, now: Duration, room: &mut Self::Room<'_>) -> Self::Left {
    self.last_seen = now;
    let mut written = 0;
    while room.remaining() > 0 {
      let Some(b) = self.pending.pop_front() else {
        break;
      };
      written += room.write(&[b]);
    }
    if !self.pending.is_empty() {
      Left::more(written)
    } else if self.peer_eof {
      Left::closed(written)
    } else {
      Left::idle(written)
    }
  }

  fn due(&self) -> Option<Duration> {
    None
  }

  fn run(&mut self, _now: Duration) {}

  fn end(&mut self, now: Duration, _why: Self::End) -> Self::Ended {
    self.last_seen = now;
    Ended::done()
  }

  fn is_owed(&self) -> bool {
    !self.pending.is_empty()
  }
}

#[test]
fn pipe_output_clears_input_pause_and_accepts_duration_instant() {
  let payload: Vec<u8> = (0u8..=255).cycle().take(512).collect();
  let cfg = PipeConfig::new()
    .with_max_chunk(32)
    .with_max_write_room(16)
    .with_delay_range(Duration::from_micros(10), Duration::from_micros(50))
    .with_slow_read_chance_pct(0);

  let mut client = EchoClient::new(payload.clone());
  let mut server = DurationBackpressureServer::new(16);
  let report = PipeSim::run(2026, &cfg, &mut client, &mut server).expect("output clears pause");

  assert_eq!(client.received, payload);
  assert!(
    server.paused_count > 0,
    "server should hit InputNeed::Paused and recover purely via output"
  );
  assert!(
    report
      .at()
      .checked_duration_since(Instant::from(server.last_seen))
      .is_some()
  );
  assert_eq!(
    Instant::from_millis(5).checked_duration_since(Instant::from_millis(10)),
    None
  );
}

// ── Regression tests: break while stalled, InputNeed::Closed, Paused vs need-more ─────────

struct FourByteReader {
  received: Vec<u8>,
  peer_eof: bool,
  ended: Option<EndReason>,
  pause_after_first: bool,
  paused_once: bool,
}

impl FourByteReader {
  fn new(pause_after_first: bool) -> Self {
    Self {
      received: Vec::new(),
      peer_eof: false,
      ended: None,
      pause_after_first,
      paused_once: false,
    }
  }
}

impl Machine for FourByteReader {
  type Instant = Instant;
  type Took = Took;
  type Room<'a> = Room<'a>;
  type Left = Left;
  type End = EndReason;
  type Ended = Ended;

  fn input(&mut self, _now: Instant, input: Input<'_>) -> Self::Took {
    match input {
      Input::Octets(octets) => {
        if self.pause_after_first && !self.paused_once {
          self.paused_once = true;
          let n = octets.len().min(2);
          self.received.extend_from_slice(&octets[..n]);
          return Took::paused(n);
        }
        if octets.len() < 4 {
          return Took::ready(0);
        }
        let take = (octets.len() / 4) * 4;
        self.received.extend_from_slice(&octets[..take]);
        Took::ready(take)
      }
      Input::Border => Took::ready(0),
      Input::End => {
        self.peer_eof = true;
        Took::ready(0)
      }
    }
  }

  fn output(&mut self, _now: Instant, _room: &mut Self::Room<'_>) -> Self::Left {
    if self.peer_eof {
      Left::closed(0)
    } else {
      Left::idle(0)
    }
  }

  fn due(&self) -> Option<Instant> {
    None
  }

  fn run(&mut self, _now: Instant) {}

  fn end(&mut self, _now: Instant, why: Self::End) -> Self::Ended {
    self.ended = Some(why);
    Ended::done()
  }

  fn is_owed(&self) -> bool {
    false
  }
}

#[test]
fn break_reports_hang_when_ready_bytes_or_pause_remain_untaken() {
  // 1) Pipe breaks mid-frame (6 octets sent, reader requires 4-octet frames -> 2 ready octets
  //    left untaken). Because ready octets are not discarded on break, the simulator reports Hang.
  let pipe_cfg = PipeConfig::new()
    .with_max_chunk(8)
    .with_max_write_room(8)
    .with_delay_range(Duration::from_micros(10), Duration::from_micros(50))
    .with_break_after_octets(Some(6));

  let mut c1 = EchoClient::new(vec![0xab; 16]);
  let mut s1 = FourByteReader::new(false);
  let err1 = PipeSim::run(11, &pipe_cfg, &mut c1, &mut s1).unwrap_err();
  assert_eq!(err1.kind(), SimErrorKind::Hang);
  assert_eq!(c1.ended_reason, Some(EndReason::Broken));
  assert_eq!(s1.ended, Some(EndReason::Broken));
  assert_eq!(s1.received.len(), 4);
  assert!(
    err1
      .trace()
      .iter()
      .any(|ev| matches!(ev.kind(), TraceKind::PipeBreak(b) if b.at_octet() == 6))
  );

  // 2) Pipe breaks while receiver is explicitly InputNeed::Paused with unread ready octets.
  let mut c2 = EchoClient::new(vec![0xcd; 16]);
  let mut s2 = FourByteReader::new(true);
  let err2 = PipeSim::run(12, &pipe_cfg, &mut c2, &mut s2).unwrap_err();
  assert_eq!(err2.kind(), SimErrorKind::Hang);
  assert_eq!(c2.ended_reason, Some(EndReason::Broken));
  assert_eq!(s2.ended, Some(EndReason::Broken));
  assert!(
    err2
      .trace()
      .iter()
      .any(|ev| matches!(ev.kind(), TraceKind::PipeBreak(b) if b.at_octet() == 6))
  );

  // 3) MessageSim breaks while receiver is InputNeed::Paused with unread message octets.
  let msg_cfg = MessageConfig::new()
    .with_delay_range(Duration::from_micros(10), Duration::from_micros(50))
    .with_break_after_messages(Some(1));
  let mut c3 = MessageEchoClient::new(vec![b"abcdef".to_vec(), b"ghijkl".to_vec()]);
  let mut s3 = FourByteReader::new(true);
  let err3 = MessageSim::run(13, &msg_cfg, &mut c3, &mut s3).unwrap_err();
  assert_eq!(err3.kind(), SimErrorKind::Hang);
  assert_eq!(c3.ended, Some(EndReason::Broken));
  assert_eq!(s3.ended, Some(EndReason::Broken));
  assert!(
    err3
      .trace()
      .iter()
      .any(|ev| matches!(ev.kind(), TraceKind::MessageBreak(b) if b.at_message() == 1))
  );
}

struct RejectAndAwayServer {
  rejected: bool,
  away: Vec<u8>,
  away_sent: usize,
  ended: Option<EndReason>,
}

impl RejectAndAwayServer {
  fn new(away: Vec<u8>) -> Self {
    Self {
      rejected: false,
      away,
      away_sent: 0,
      ended: None,
    }
  }
}

impl Machine for RejectAndAwayServer {
  type Instant = Instant;
  type Took = Took;
  type Room<'a> = Room<'a>;
  type Left = Left;
  type End = EndReason;
  type Ended = Ended;

  fn input(&mut self, _now: Instant, input: Input<'_>) -> Self::Took {
    match input {
      Input::Octets(_) => {
        self.rejected = true;
        Took::closed(0)
      }
      Input::Border | Input::End => Took::closed(0),
    }
  }

  fn output(&mut self, _now: Instant, room: &mut Self::Room<'_>) -> Self::Left {
    if !self.rejected {
      return Left::idle(0);
    }
    if self.away_sent >= self.away.len() {
      return Left::closed(0);
    }
    let n = room.write(&self.away[self.away_sent..]);
    self.away_sent += n;
    if self.away_sent >= self.away.len() {
      Left::closed(n)
    } else {
      Left::more(n)
    }
  }

  fn due(&self) -> Option<Instant> {
    None
  }

  fn run(&mut self, _now: Instant) {}

  fn end(&mut self, _now: Instant, why: Self::End) -> Self::Ended {
    self.ended = Some(why);
    Ended::done()
  }

  fn is_owed(&self) -> bool {
    self.rejected && self.away_sent < self.away.len()
  }
}

#[test]
fn input_closed_allows_away_write_and_orderly_end_without_hang() {
  let away = b"AWAY".to_vec();

  // PipeSim: server returns Took::closed(0) while client still has octets, then writes AWAY.
  let pipe_cfg = PipeConfig::new()
    .with_max_chunk(8)
    .with_max_write_room(8)
    .with_delay_range(Duration::from_micros(50), Duration::from_millis(1));
  let mut pc = EchoClient::new(vec![0x55; 64]);
  pc.expected_len = away.len();
  let mut ps = RejectAndAwayServer::new(away.clone());
  PipeSim::run(21, &pipe_cfg, &mut pc, &mut ps).expect("pipe closed input with AWAY");
  assert_eq!(pc.received, away);
  assert_eq!(pc.ended_reason, Some(EndReason::Orderly));
  assert_eq!(ps.ended, Some(EndReason::Orderly));

  // MessageSim: same protocol-error AWAY sequence with unread messages remaining.
  let msg_cfg =
    MessageConfig::new().with_delay_range(Duration::from_micros(50), Duration::from_millis(1));
  let mut mc = MessageEchoClient::new(vec![b"bad-1".to_vec(), b"bad-2".to_vec()]);
  mc.expected_count = 1;
  let mut ms = RejectAndAwayServer::new(away.clone());
  MessageSim::run(22, &msg_cfg, &mut mc, &mut ms).expect("message closed input with AWAY");
  assert_eq!(mc.received, vec![away]);
  assert_eq!(mc.ended, Some(EndReason::Orderly));
  assert_eq!(ms.ended, Some(EndReason::Orderly));
}

struct TimedPauseServer {
  unpause_at: Instant,
  paused: bool,
  early_input_while_paused: bool,
  received: Vec<u8>,
  peer_eof: bool,
  ended: Option<EndReason>,
}

impl TimedPauseServer {
  fn new(unpause_at: Instant) -> Self {
    Self {
      unpause_at,
      paused: false,
      early_input_while_paused: false,
      received: Vec::new(),
      peer_eof: false,
      ended: None,
    }
  }
}

impl Machine for TimedPauseServer {
  type Instant = Instant;
  type Took = Took;
  type Room<'a> = Room<'a>;
  type Left = Left;
  type End = EndReason;
  type Ended = Ended;

  fn input(&mut self, now: Instant, input: Input<'_>) -> Self::Took {
    match input {
      Input::Octets(octets) => {
        if self.paused && now < self.unpause_at {
          self.early_input_while_paused = true;
        }
        if !self.paused && now < self.unpause_at {
          self.paused = true;
          self.received.extend_from_slice(octets);
          return Took::paused(octets.len());
        }
        self.received.extend_from_slice(octets);
        Took::ready(octets.len())
      }
      Input::Border => Took::ready(0),
      Input::End => {
        self.peer_eof = true;
        Took::ready(0)
      }
    }
  }

  fn output(&mut self, _now: Instant, _room: &mut Self::Room<'_>) -> Self::Left {
    if self.peer_eof {
      Left::closed(0)
    } else {
      Left::idle(0)
    }
  }

  fn due(&self) -> Option<Instant> {
    if self.paused {
      Some(self.unpause_at)
    } else {
      None
    }
  }

  fn run(&mut self, now: Instant) {
    if now >= self.unpause_at {
      self.paused = false;
    }
  }

  fn end(&mut self, _now: Instant, why: Self::End) -> Self::Ended {
    self.ended = Some(why);
    Ended::done()
  }

  fn is_owed(&self) -> bool {
    !self.peer_eof
  }
}

#[test]
fn input_paused_not_woken_early_by_in_flight_delivery_under_delay() {
  let unpause_at = Instant::from_millis(50);

  // PipeSim with delay > 0: second chunk arrives while receiver is Paused; must wait until 50ms.
  let pipe_cfg = PipeConfig::new()
    .with_max_chunk(8)
    .with_max_write_room(8)
    .with_delay_range(Duration::from_millis(1), Duration::from_millis(5))
    .with_slow_read_chance_pct(0);
  let payload = vec![0x77; 48];
  let mut pc = EchoClient::new(payload.clone());
  pc.expected_len = 0;
  let mut ps = TimedPauseServer::new(unpause_at);
  PipeSim::run(31, &pipe_cfg, &mut pc, &mut ps).expect("pipe pause stays paused under delay");
  assert!(!ps.early_input_while_paused);
  assert_eq!(ps.received, payload);
  assert_eq!(ps.ended, Some(EndReason::Orderly));

  // MessageSim with delay > 0: later messages arriving must not wake a Paused receiver early.
  let msg_cfg = MessageConfig::new()
    .with_delay_range(Duration::from_millis(1), Duration::from_millis(5))
    .with_slow_read_chance_pct(0);
  let msgs = vec![b"one".to_vec(), b"two".to_vec(), b"three".to_vec()];
  let mut mc = MessageEchoClient::new(msgs);
  mc.expected_count = 0;
  let mut ms = TimedPauseServer::new(unpause_at);
  MessageSim::run(32, &msg_cfg, &mut mc, &mut ms).expect("message pause stays paused under delay");
  assert!(!ms.early_input_while_paused);
  assert_eq!(ms.received, b"onetwothree");
  assert_eq!(ms.ended, Some(EndReason::Orderly));
}

struct MinFourStreamEcho {
  pending: BTreeMap<StreamId, VecDeque<u8>>,
  fin_in: BTreeMap<StreamId, bool>,
  fin_sent: BTreeSet<StreamId>,
}

impl MinFourStreamEcho {
  fn new() -> Self {
    Self {
      pending: BTreeMap::new(),
      fin_in: BTreeMap::new(),
      fin_sent: BTreeSet::new(),
    }
  }
}

impl StreamMachine for MinFourStreamEcho {
  type Instant = Instant;
  type Took = Took;
  type Room<'a> = Room<'a>;
  type Left = Left;
  type End = EndReason;
  type Ended = Ended;

  fn input(&mut self, _now: Instant, stream: StreamId, input: Input<'_>) -> Self::Took {
    match input {
      Input::Octets(octets) => {
        if octets.len() < 4 {
          return Took::ready(0);
        }
        let take = (octets.len() / 4) * 4;
        self
          .pending
          .entry(stream)
          .or_default()
          .extend(octets[..take].iter().copied());
        Took::ready(take)
      }
      Input::Border => Took::ready(0),
      Input::End => {
        self.fin_in.insert(stream, true);
        Took::ready(0)
      }
    }
  }

  fn output(&mut self, _now: Instant, stream: StreamId, room: &mut Self::Room<'_>) -> Self::Left {
    let buf = self.pending.entry(stream).or_default();
    let mut written = 0;
    while room.remaining() > 0 {
      let Some(b) = buf.pop_front() else {
        break;
      };
      written += room.write(&[b]);
    }
    if !buf.is_empty() {
      Left::more(written)
    } else if self.fin_in.get(&stream).copied().unwrap_or(false) {
      self.fin_sent.insert(stream);
      Left::closed(written)
    } else {
      Left::idle(written)
    }
  }

  fn writable_streams(&self, out: &mut Vec<StreamId>) {
    for (&id, buf) in &self.pending {
      if self.fin_sent.contains(&id) {
        continue;
      }
      if !buf.is_empty() || self.fin_in.get(&id).copied().unwrap_or(false) {
        out.push(id);
      }
    }
    for (&id, &done) in &self.fin_in {
      if done && !self.fin_sent.contains(&id) && !self.pending.contains_key(&id) {
        out.push(id);
      }
    }
  }

  fn due(&self) -> Option<Instant> {
    None
  }

  fn run(&mut self, _now: Instant) {}

  fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
    Ended::done()
  }

  fn is_owed(&self) -> bool {
    self.pending.values().any(|b| !b.is_empty())
  }
}

#[test]
fn min_offer_needed_advances_past_truncated_ready_zero_in_pipe_and_streams() {
  // PipeSim: server requires >= 4 octets per input call; client sends 32 octets in one write.
  let pipe_cfg = PipeConfig::new()
    .with_max_chunk(16)
    .with_max_write_room(32)
    .with_delay_range(Duration::ZERO, Duration::from_micros(50))
    .with_slow_read_chance_pct(0);
  let payload: Vec<u8> = (0u8..32).collect();

  for seed in 0..50u64 {
    let mut c = EchoClient::new(payload.clone());
    c.expected_len = 0;
    let mut s = FourByteReader::new(false);
    PipeSim::run(seed, &pipe_cfg, &mut c, &mut s).expect("pipe advances past truncated ready(0)");
    assert_eq!(s.received, payload);
  }

  // StreamSim: server requires >= 4 octets per input call; client sends 32 octets on bidi stream.
  let stream_cfg = StreamConfig::new()
    .with_max_chunk(16)
    .with_max_write_room(32)
    .with_delay_range(Duration::ZERO, Duration::from_micros(50))
    .with_slow_read_chance_pct(0);
  let s0 = StreamId::client_bidi(0);

  for seed in 0..50u64 {
    let mut c = MultiStreamClient::new(&[(s0, &payload)], &[]);
    let mut s = MinFourStreamEcho::new();
    StreamSim::run(seed, &stream_cfg, &mut c, &mut s)
      .expect("stream advances past truncated ready(0)");
    assert_eq!(c.received.get(&s0), Some(&payload));
  }
}

// ── Carrier invariant pairs (broken machine caught vs. mended machine passes) ──────────────

struct IdlePeer;

impl Machine for IdlePeer {
  type Instant = Instant;
  type Took = Took;
  type Room<'a> = Room<'a>;
  type Left = Left;
  type End = EndReason;
  type Ended = Ended;

  fn input(&mut self, _now: Instant, input: Input<'_>) -> Self::Took {
    match input {
      Input::Octets(b) => Took::ready(b.len()),
      Input::Border | Input::End => Took::ready(0),
    }
  }

  fn output(&mut self, _now: Instant, _room: &mut Self::Room<'_>) -> Self::Left {
    Left::idle(0)
  }

  fn due(&self) -> Option<Instant> {
    None
  }

  fn run(&mut self, _now: Instant) {}

  fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
    Ended::done()
  }
}

struct IdleStreamPeer {
  resets: Vec<StreamSignal>,
  ends: Vec<(StreamId, Instant)>,
}

impl IdleStreamPeer {
  fn new() -> Self {
    Self {
      resets: Vec::new(),
      ends: Vec::new(),
    }
  }
}

impl StreamMachine for IdleStreamPeer {
  type Instant = Instant;
  type Took = Took;
  type Room<'a> = Room<'a>;
  type Left = Left;
  type End = EndReason;
  type Ended = Ended;

  fn input(&mut self, now: Instant, stream: StreamId, input: Input<'_>) -> Self::Took {
    match input {
      Input::Octets(b) => Took::ready(b.len()),
      Input::Border => Took::ready(0),
      Input::End => {
        self.ends.push((stream, now));
        Took::ready(0)
      }
    }
  }

  fn output(&mut self, _now: Instant, _stream: StreamId, _room: &mut Self::Room<'_>) -> Self::Left {
    Left::idle(0)
  }

  fn writable_streams(&self, _out: &mut Vec<StreamId>) {}

  fn on_reset(&mut self, _now: Instant, signal: StreamSignal) {
    self.resets.push(signal);
  }

  fn due(&self) -> Option<Instant> {
    None
  }

  fn run(&mut self, _now: Instant) {}

  fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
    Ended::done()
  }
}

#[test]
fn pipe_break_retains_ready_byte_pair() {
  struct OneByteSender {
    sent: bool,
  }

  impl Machine for OneByteSender {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, input: Input<'_>) -> Self::Took {
      match input {
        Input::Octets(b) => Took::ready(b.len()),
        Input::Border | Input::End => Took::ready(0),
      }
    }

    fn output(&mut self, _now: Instant, room: &mut Self::Room<'_>) -> Self::Left {
      if self.sent {
        return Left::idle(0);
      }
      self.sent = true;
      let n = room.write(&[0x42]);
      Left::idle(n)
    }

    fn due(&self) -> Option<Instant> {
      None
    }

    fn run(&mut self, _now: Instant) {}

    fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
      Ended::done()
    }
  }

  struct SelectiveReceiver {
    consume: bool,
  }

  impl Machine for SelectiveReceiver {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, input: Input<'_>) -> Self::Took {
      match input {
        Input::Octets(b) if self.consume => Took::ready(b.len()),
        Input::Octets(_) => Took::ready(0),
        Input::Border | Input::End => Took::ready(0),
      }
    }

    fn output(&mut self, _now: Instant, _room: &mut Self::Room<'_>) -> Self::Left {
      Left::idle(0)
    }

    fn due(&self) -> Option<Instant> {
      None
    }

    fn run(&mut self, _now: Instant) {}

    fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
      Ended::done()
    }
  }

  let cfg = PipeConfig::new()
    .with_delay(Duration::ZERO)
    .with_slow_read_chance_pct(0)
    .with_break_after_octets(Some(1));

  // Broken: leaves an already-ready byte untaken when the pipe breaks.
  let mut c_bad = OneByteSender { sent: false };
  let mut s_bad = SelectiveReceiver { consume: false };
  let err = PipeSim::run(5, &cfg, &mut c_bad, &mut s_bad).unwrap_err();
  assert_eq!(err.kind(), SimErrorKind::Hang);
  assert_eq!(err.seed(), 5);

  // Mended: takes the ready byte before the pipe breaks.
  let mut c_ok = OneByteSender { sent: false };
  let mut s_ok = SelectiveReceiver { consume: true };
  PipeSim::run(5, &cfg, &mut c_ok, &mut s_ok).expect("mended receiver consumes ready byte");
}

#[test]
fn message_break_retains_pending_border_pair() {
  struct OneMessageSender {
    sent: bool,
  }

  impl Machine for OneMessageSender {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, input: Input<'_>) -> Self::Took {
      match input {
        Input::Octets(b) => Took::ready(b.len()),
        Input::Border | Input::End => Took::ready(0),
      }
    }

    fn output(&mut self, _now: Instant, room: &mut Self::Room<'_>) -> Self::Left {
      if self.sent {
        return Left::idle(0);
      }
      self.sent = true;
      let n = room.write(&[0x99]);
      Left::idle(n)
    }

    fn due(&self) -> Option<Instant> {
      None
    }

    fn run(&mut self, _now: Instant) {}

    fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
      Ended::done()
    }
  }

  struct BorderPauseReceiver {
    pause_before_border: bool,
    saw_border: bool,
  }

  impl Machine for BorderPauseReceiver {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, input: Input<'_>) -> Self::Took {
      match input {
        Input::Octets(b) => {
          if self.pause_before_border {
            Took::paused(b.len())
          } else {
            Took::ready(b.len())
          }
        }
        Input::Border => {
          self.saw_border = true;
          Took::ready(0)
        }
        Input::End => Took::ready(0),
      }
    }

    fn output(&mut self, _now: Instant, _room: &mut Self::Room<'_>) -> Self::Left {
      Left::idle(0)
    }

    fn due(&self) -> Option<Instant> {
      None
    }

    fn run(&mut self, _now: Instant) {}

    fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
      Ended::done()
    }
  }

  let cfg = MessageConfig::new()
    .with_delay_range(Duration::ZERO, Duration::ZERO)
    .with_slow_read_chance_pct(0)
    .with_break_after_messages(Some(1));

  // Broken: pauses right after message octets, leaving Input::Border undelivered at break.
  let mut c_bad = OneMessageSender { sent: false };
  let mut s_bad = BorderPauseReceiver {
    pause_before_border: true,
    saw_border: false,
  };
  let err = MessageSim::run(6, &cfg, &mut c_bad, &mut s_bad).unwrap_err();
  assert_eq!(err.kind(), SimErrorKind::Hang);
  assert!(!s_bad.saw_border);

  // Mended: remains ready and consumes Input::Border before the break finishes.
  let mut c_ok = OneMessageSender { sent: false };
  let mut s_ok = BorderPauseReceiver {
    pause_before_border: false,
    saw_border: false,
  };
  MessageSim::run(6, &cfg, &mut c_ok, &mut s_ok).expect("mended receiver accepts border");
  assert!(s_ok.saw_border);
}

#[test]
fn pause_holds_back_eof_on_pipe_and_messages_pair() {
  struct ClosingOneByteClient {
    sent: bool,
  }

  impl Machine for ClosingOneByteClient {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, input: Input<'_>) -> Self::Took {
      match input {
        Input::Octets(b) => Took::ready(b.len()),
        Input::Border | Input::End => Took::ready(0),
      }
    }

    fn output(&mut self, _now: Instant, room: &mut Self::Room<'_>) -> Self::Left {
      if self.sent {
        return Left::closed(0);
      }
      self.sent = true;
      let n = room.write(&[0x01]);
      Left::closed(n)
    }

    fn due(&self) -> Option<Instant> {
      None
    }

    fn run(&mut self, _now: Instant) {}

    fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
      Ended::done()
    }
  }

  struct PauseBeforeEofServer {
    pause_on_border: bool,
    resume_after: Option<Duration>,
    wake_at: Option<Instant>,
    paused: bool,
    eof_at: Option<Instant>,
  }

  impl Machine for PauseBeforeEofServer {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, now: Instant, input: Input<'_>) -> Self::Took {
      match input {
        Input::Octets(b) if !self.pause_on_border => {
          self.paused = true;
          if let Some(d) = self.resume_after {
            self.wake_at = Some(now.saturating_add(d));
          }
          Took::paused(b.len())
        }
        Input::Octets(b) => Took::ready(b.len()),
        Input::Border if self.pause_on_border => {
          self.paused = true;
          if let Some(d) = self.resume_after {
            self.wake_at = Some(now.saturating_add(d));
          }
          Took::paused(0)
        }
        Input::Border => Took::ready(0),
        Input::End => {
          self.eof_at = Some(now);
          Took::ready(0)
        }
      }
    }

    fn output(&mut self, _now: Instant, _room: &mut Self::Room<'_>) -> Self::Left {
      Left::closed(0)
    }

    fn due(&self) -> Option<Instant> {
      self.wake_at
    }

    fn run(&mut self, now: Instant) {
      if self.wake_at.is_some_and(|t| now >= t) {
        self.wake_at = None;
        self.paused = false;
      }
    }

    fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
      Ended::done()
    }
  }

  let pipe_cfg = PipeConfig::new()
    .with_delay(Duration::from_millis(1))
    .with_slow_read_chance_pct(0);

  // Pipe broken: pauses on byte without ever resuming -> Input::End withheld -> Hang.
  let mut pc_bad = ClosingOneByteClient { sent: false };
  let mut ps_bad = PauseBeforeEofServer {
    pause_on_border: false,
    resume_after: None,
    wake_at: None,
    paused: false,
    eof_at: None,
  };
  let err = PipeSim::run(10, &pipe_cfg, &mut pc_bad, &mut ps_bad).unwrap_err();
  assert_eq!(err.kind(), SimErrorKind::Hang);
  assert_eq!(ps_bad.eof_at, None);

  // Pipe mended: releases pause via timer 2 ms later -> Input::End delivered only at >= 3 ms.
  let mut pc_ok = ClosingOneByteClient { sent: false };
  let mut ps_ok = PauseBeforeEofServer {
    pause_on_border: false,
    resume_after: Some(Duration::from_millis(2)),
    wake_at: None,
    paused: false,
    eof_at: None,
  };
  PipeSim::run(10, &pipe_cfg, &mut pc_ok, &mut ps_ok).expect("pipe delivers EOF after unpause");
  assert_eq!(ps_ok.eof_at, Some(Instant::from_millis(3)));

  let msg_cfg = MessageConfig::new()
    .with_delay_range(Duration::from_millis(1), Duration::from_millis(1))
    .with_slow_read_chance_pct(0);

  // Messages broken: pauses on Input::Border without resuming -> Input::End withheld -> Hang.
  let mut mc_bad = ClosingOneByteClient { sent: false };
  let mut ms_bad = PauseBeforeEofServer {
    pause_on_border: true,
    resume_after: None,
    wake_at: None,
    paused: false,
    eof_at: None,
  };
  let merr = MessageSim::run(10, &msg_cfg, &mut mc_bad, &mut ms_bad).unwrap_err();
  assert_eq!(merr.kind(), SimErrorKind::Hang);
  assert_eq!(ms_bad.eof_at, None);

  // Messages mended: releases pause via timer -> Input::End delivered strictly after unpause.
  let mut mc_ok = ClosingOneByteClient { sent: false };
  let mut ms_ok = PauseBeforeEofServer {
    pause_on_border: true,
    resume_after: Some(Duration::from_millis(2)),
    wake_at: None,
    paused: false,
    eof_at: None,
  };
  MessageSim::run(10, &msg_cfg, &mut mc_ok, &mut ms_ok)
    .expect("messages deliver EOF after unpause");
  assert_eq!(ms_ok.eof_at, Some(Instant::from_millis(3)));
}

#[test]
fn stream_reset_respects_max_open_streams_pair() {
  struct ResetOnlyClient {
    pending: Option<StreamAction>,
  }

  impl StreamMachine for ResetOnlyClient {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, _stream: StreamId, _input: Input<'_>) -> Self::Took {
      Took::ready(0)
    }

    fn output(
      &mut self,
      _now: Instant,
      _stream: StreamId,
      _room: &mut Self::Room<'_>,
    ) -> Self::Left {
      Left::idle(0)
    }

    fn writable_streams(&self, _out: &mut Vec<StreamId>) {}

    fn poll_action(&mut self) -> Option<StreamAction> {
      self.pending.take()
    }

    fn due(&self) -> Option<Instant> {
      None
    }

    fn run(&mut self, _now: Instant) {}

    fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
      Ended::done()
    }
  }

  let sig = StreamSignal::new(StreamId::client_uni(0), 7);

  // Broken: client opens client_uni(0) via Reset while max_open_streams = Some(0) -> waits -> Hang.
  let zero_cfg = StreamConfig::new()
    .with_delay_range(Duration::ZERO, Duration::ZERO)
    .with_max_open_streams(Some(0));
  let mut c_bad = ResetOnlyClient {
    pending: Some(StreamAction::Reset(sig)),
  };
  let mut s_bad = IdleStreamPeer::new();
  let err = StreamSim::run(1, &zero_cfg, &mut c_bad, &mut s_bad).unwrap_err();
  assert_eq!(err.kind(), SimErrorKind::Hang);
  assert!(s_bad.resets.is_empty());

  // Mended: limit allows 1 open stream -> reset delivered to server cleanly.
  let one_cfg = zero_cfg.with_max_open_streams(Some(1));
  let mut c_ok = ResetOnlyClient {
    pending: Some(StreamAction::Reset(sig)),
  };
  let mut s_ok = IdleStreamPeer::new();
  StreamSim::run(1, &one_cfg, &mut c_ok, &mut s_ok).expect("reset within limit succeeds");
  assert_eq!(s_ok.resets, vec![sig]);

  // Broken: StopSending opening client_bidi(0) while max_open_streams = Some(0) waits -> Hang.
  let bidi_sig = StreamSignal::new(StreamId::client_bidi(0), 7);
  let mut c_stop = ResetOnlyClient {
    pending: Some(StreamAction::StopSending(bidi_sig)),
  };
  let mut s_stop = IdleStreamPeer::new();
  assert_eq!(
    StreamSim::run(1, &zero_cfg, &mut c_stop, &mut s_stop)
      .unwrap_err()
      .kind(),
    SimErrorKind::Hang
  );

  // Broken: client cannot StopSending on its own one-way send stream client_uni(0).
  let mut c_wrong_dir = ResetOnlyClient {
    pending: Some(StreamAction::StopSending(sig)),
  };
  let mut s_wrong_dir = IdleStreamPeer::new();
  assert_eq!(
    StreamSim::run(1, &one_cfg, &mut c_wrong_dir, &mut s_wrong_dir)
      .unwrap_err()
      .kind(),
    SimErrorKind::InvalidProgress
  );
}

#[test]
fn non_initiator_cannot_write_unopened_bidi_stream_pair() {
  struct ServerWritesClientBidi {
    wait_for_client: bool,
    seen_client: bool,
    sent: bool,
  }

  impl StreamMachine for ServerWritesClientBidi {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, stream: StreamId, input: Input<'_>) -> Self::Took {
      if stream == StreamId::client_bidi(0) {
        self.seen_client = true;
      }
      match input {
        Input::Octets(b) => Took::ready(b.len()),
        Input::Border | Input::End => Took::ready(0),
      }
    }

    fn output(
      &mut self,
      _now: Instant,
      _stream: StreamId,
      room: &mut Self::Room<'_>,
    ) -> Self::Left {
      self.sent = true;
      let n = room.write(b"hi");
      Left::closed(n)
    }

    fn writable_streams(&self, out: &mut Vec<StreamId>) {
      if !self.sent && (!self.wait_for_client || self.seen_client) {
        out.push(StreamId::client_bidi(0));
      }
    }

    fn due(&self) -> Option<Instant> {
      None
    }

    fn run(&mut self, _now: Instant) {}

    fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
      Ended::done()
    }
  }

  let cfg = StreamConfig::new().with_delay_range(Duration::ZERO, Duration::ZERO);

  // Broken: server writes on client_bidi(0) before client has ever opened it.
  let mut c_bad = IdleStreamPeer::new();
  let mut s_bad = ServerWritesClientBidi {
    wait_for_client: false,
    seen_client: false,
    sent: false,
  };
  let err = StreamSim::run(2, &cfg, &mut c_bad, &mut s_bad).unwrap_err();
  assert_eq!(err.kind(), SimErrorKind::InvalidProgress);

  // Mended: client opens client_bidi(0) first, server replies only after observing it.
  let mut c_ok = MultiStreamClient::new(&[(StreamId::client_bidi(0), b"go")], &[]);
  let mut s_ok = ServerWritesClientBidi {
    wait_for_client: true,
    seen_client: false,
    sent: false,
  };
  StreamSim::run(2, &cfg, &mut c_ok, &mut s_ok).expect("server responds on opened bidi stream");
  assert_eq!(
    c_ok.received.get(&StreamId::client_bidi(0)),
    Some(&b"hi".to_vec())
  );
}

#[test]
fn delayed_reset_after_fin_rejected_pair() {
  struct WriteThenResetClient {
    send_fin_before_reset: bool,
    wrote: bool,
    queued_reset: Option<StreamAction>,
  }

  impl StreamMachine for WriteThenResetClient {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, _stream: StreamId, _input: Input<'_>) -> Self::Took {
      Took::ready(0)
    }

    fn output(&mut self, _now: Instant, stream: StreamId, room: &mut Self::Room<'_>) -> Self::Left {
      self.wrote = true;
      self.queued_reset = Some(StreamAction::Reset(StreamSignal::new(stream, 9)));
      let n = room.write(&[0xaa]);
      if self.send_fin_before_reset {
        Left::closed(n)
      } else {
        Left::idle(n)
      }
    }

    fn writable_streams(&self, out: &mut Vec<StreamId>) {
      if !self.wrote {
        out.push(StreamId::client_uni(0));
      }
    }

    fn poll_action(&mut self) -> Option<StreamAction> {
      self.queued_reset.take()
    }

    fn due(&self) -> Option<Instant> {
      None
    }

    fn run(&mut self, _now: Instant) {}

    fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
      Ended::done()
    }
  }

  let cfg =
    StreamConfig::new().with_delay_range(Duration::from_millis(1), Duration::from_millis(1));

  // Broken: sends Left::closed(1) (FIN) and then emits Reset on the next poll.
  let mut c_bad = WriteThenResetClient {
    send_fin_before_reset: true,
    wrote: false,
    queued_reset: None,
  };
  let mut s_bad = IdleStreamPeer::new();
  let err = StreamSim::run(3, &cfg, &mut c_bad, &mut s_bad).unwrap_err();
  assert_eq!(err.kind(), SimErrorKind::InvalidProgress);
  assert!(s_bad.ends.is_empty());
  assert!(s_bad.resets.is_empty());

  // Mended: sends Left::idle(1) without FIN, then resets -> server gets on_reset, no FIN.
  let mut c_ok = WriteThenResetClient {
    send_fin_before_reset: false,
    wrote: false,
    queued_reset: None,
  };
  let mut s_ok = IdleStreamPeer::new();
  StreamSim::run(3, &cfg, &mut c_ok, &mut s_ok).expect("reset before FIN delivers cleanly");
  assert!(s_ok.ends.is_empty());
  assert_eq!(
    s_ok.resets,
    vec![StreamSignal::new(StreamId::client_uni(0), 9)]
  );
}

#[test]
fn memory_gate_uses_u64_counters_above_u32_max() {
  let big = u64::from(u32::MAX) + 1;
  let gate = MemoryGate::refuse_only(big);
  assert_eq!(gate.rule(), MemoryRule::RefuseOnly(big));
  assert_eq!(gate.ask(), Ok(()));
  assert_eq!(gate.asks(), 1u64);
  assert_eq!(gate.refusals(), 0u64);
}

#[test]
fn permanently_blocked_stream_writer_reports_hang_pair() {
  struct SingleUniWriter {
    sent: bool,
  }

  impl StreamMachine for SingleUniWriter {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, _stream: StreamId, _input: Input<'_>) -> Self::Took {
      Took::ready(0)
    }

    fn output(
      &mut self,
      _now: Instant,
      _stream: StreamId,
      room: &mut Self::Room<'_>,
    ) -> Self::Left {
      self.sent = true;
      let n = room.write(b"x");
      Left::closed(n)
    }

    fn writable_streams(&self, out: &mut Vec<StreamId>) {
      if !self.sent {
        out.push(StreamId::client_uni(0));
      }
    }

    fn due(&self) -> Option<Instant> {
      None
    }

    fn run(&mut self, _now: Instant) {}

    fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
      Ended::done()
    }
  }

  // Broken: max_open_streams = Some(0) blocks client_uni(0) permanently -> Hang.
  let blocked_cfg = StreamConfig::new()
    .with_delay_range(Duration::ZERO, Duration::ZERO)
    .with_max_open_streams(Some(0));
  let mut c_bad = SingleUniWriter { sent: false };
  let mut s_bad = IdleStreamPeer::new();
  let err = StreamSim::run(4, &blocked_cfg, &mut c_bad, &mut s_bad).unwrap_err();
  assert_eq!(err.kind(), SimErrorKind::Hang);
  assert!(!c_bad.sent);

  // Mended: max_open_streams = Some(1) permits client_uni(0) -> Ok.
  let open_cfg = blocked_cfg.with_max_open_streams(Some(1));
  let mut c_ok = SingleUniWriter { sent: false };
  let mut s_ok = IdleStreamPeer::new();
  StreamSim::run(4, &open_cfg, &mut c_ok, &mut s_ok).expect("unblocked writer succeeds");
  assert!(c_ok.sent);
}

#[test]
fn activity_after_done_rejected_across_all_three_carriers_pair() {
  struct PostDoneTimerMachine {
    return_done_with_timer: bool,
    timer: Option<Instant>,
    run_calls: usize,
    done_ready: bool,
  }

  impl PostDoneTimerMachine {
    fn new(return_done_with_timer: bool) -> Self {
      Self {
        return_done_with_timer,
        timer: None,
        run_calls: 0,
        done_ready: false,
      }
    }
  }

  impl Machine for PostDoneTimerMachine {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, _input: Input<'_>) -> Self::Took {
      Took::ready(0)
    }

    fn output(&mut self, _now: Instant, _room: &mut Self::Room<'_>) -> Self::Left {
      Left::idle(0)
    }

    fn due(&self) -> Option<Instant> {
      self.timer
    }

    fn run(&mut self, _now: Instant) {
      self.run_calls += 1;
      self.timer = None;
      self.done_ready = true;
    }

    fn end(&mut self, now: Instant, _why: Self::End) -> Self::Ended {
      if self.return_done_with_timer {
        self.timer = Some(now.saturating_add(Duration::from_millis(1)));
        return Ended::done();
      }
      if self.done_ready {
        Ended::done()
      } else {
        self.timer = Some(now.saturating_add(Duration::from_millis(1)));
        Ended::pending()
      }
    }
  }

  impl StreamMachine for PostDoneTimerMachine {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, _stream: StreamId, _input: Input<'_>) -> Self::Took {
      Took::ready(0)
    }

    fn output(
      &mut self,
      _now: Instant,
      _stream: StreamId,
      _room: &mut Self::Room<'_>,
    ) -> Self::Left {
      Left::idle(0)
    }

    fn writable_streams(&self, _out: &mut Vec<StreamId>) {}

    fn due(&self) -> Option<Instant> {
      self.timer
    }

    fn run(&mut self, _now: Instant) {
      self.run_calls += 1;
      self.timer = None;
      self.done_ready = true;
    }

    fn end(&mut self, now: Instant, _why: Self::End) -> Self::Ended {
      if self.return_done_with_timer {
        self.timer = Some(now.saturating_add(Duration::from_millis(1)));
        return Ended::done();
      }
      if self.done_ready {
        Ended::done()
      } else {
        self.timer = Some(now.saturating_add(Duration::from_millis(1)));
        Ended::pending()
      }
    }
  }

  // 1) PipeSim: after Done, neither due() nor run() is called; pending->done runs timer once.
  let pipe_cfg = PipeConfig::new().with_break_after_octets(Some(0));
  let mut pc_done = PostDoneTimerMachine::new(true);
  let mut ps_done = IdlePeer;
  PipeSim::run(71, &pipe_cfg, &mut pc_done, &mut ps_done).expect("pipe stops asking after Done");
  assert_eq!(pc_done.run_calls, 0);

  let mut pc_ok = PostDoneTimerMachine::new(false);
  let mut ps_ok = IdlePeer;
  PipeSim::run(71, &pipe_cfg, &mut pc_ok, &mut ps_ok).expect("mended pipe pending->done");
  assert_eq!(pc_ok.run_calls, 1);

  // 2) MessageSim: after Done, neither due() nor run() is called; pending->done runs timer once.
  let msg_cfg = MessageConfig::new().with_break_after_messages(Some(0));
  let mut mc_done = PostDoneTimerMachine::new(true);
  let mut ms_done = IdlePeer;
  MessageSim::run(72, &msg_cfg, &mut mc_done, &mut ms_done)
    .expect("messages stop asking after Done");
  assert_eq!(mc_done.run_calls, 0);

  let mut mc_ok = PostDoneTimerMachine::new(false);
  let mut ms_ok = IdlePeer;
  MessageSim::run(72, &msg_cfg, &mut mc_ok, &mut ms_ok).expect("mended message pending->done");
  assert_eq!(mc_ok.run_calls, 1);

  // 3) StreamSim: after Done, neither due() nor run() is called; pending->done runs timer once.
  let stream_cfg = StreamConfig::new();
  let mut sc_done = PostDoneTimerMachine::new(true);
  let mut ss_done = IdleStreamPeer::new();
  StreamSim::run(73, &stream_cfg, &mut sc_done, &mut ss_done)
    .expect("streams stop asking after Done");
  assert_eq!(sc_done.run_calls, 0);

  let mut sc_ok = PostDoneTimerMachine::new(false);
  let mut ss_ok = IdleStreamPeer::new();
  StreamSim::run(73, &stream_cfg, &mut sc_ok, &mut ss_ok).expect("mended stream pending->done");
  assert_eq!(sc_ok.run_calls, 1);

  // 4) StreamSim rejects a writable stream still advertised after Done; poll_action is never
  //    called after Done.
  struct PostDoneStreamActivity {
    emit_stream: bool,
    poll_after_done: bool,
    ended: bool,
  }

  impl StreamMachine for PostDoneStreamActivity {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, _stream: StreamId, _input: Input<'_>) -> Self::Took {
      Took::ready(0)
    }

    fn output(
      &mut self,
      _now: Instant,
      _stream: StreamId,
      _room: &mut Self::Room<'_>,
    ) -> Self::Left {
      Left::idle(0)
    }

    fn writable_streams(&self, out: &mut Vec<StreamId>) {
      if self.ended && self.emit_stream {
        out.push(StreamId::client_uni(0));
      }
    }

    fn poll_action(&mut self) -> Option<StreamAction> {
      if self.ended {
        self.poll_after_done = true;
      }
      None
    }

    fn due(&self) -> Option<Instant> {
      None
    }

    fn run(&mut self, _now: Instant) {}

    fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
      self.ended = true;
      Ended::done()
    }
  }

  let mut st_bad = PostDoneStreamActivity {
    emit_stream: true,
    poll_after_done: false,
    ended: false,
  };
  let mut st_peer = IdleStreamPeer::new();
  assert_eq!(
    StreamSim::run(74, &stream_cfg, &mut st_bad, &mut st_peer)
      .unwrap_err()
      .kind(),
    SimErrorKind::InvalidProgress
  );
  assert!(!st_bad.poll_after_done);

  let mut st_ok = PostDoneStreamActivity {
    emit_stream: false,
    poll_after_done: false,
    ended: false,
  };
  let mut st_ok_peer = IdleStreamPeer::new();
  StreamSim::run(75, &stream_cfg, &mut st_ok, &mut st_ok_peer)
    .expect("finished stream machine is not polled after Done");
  assert!(!st_ok.poll_after_done);
}

#[test]
fn impossible_taken_count_on_border_or_end_rejected_pair() {
  struct BadTakeServer {
    take_on_border: usize,
    take_on_end: usize,
  }

  impl Machine for BadTakeServer {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, input: Input<'_>) -> Self::Took {
      match input {
        Input::Octets(b) => Took::ready(b.len()),
        Input::Border => Took::ready(self.take_on_border),
        Input::End => Took::ready(self.take_on_end),
      }
    }

    fn output(&mut self, _now: Instant, _room: &mut Self::Room<'_>) -> Self::Left {
      Left::closed(0)
    }

    fn due(&self) -> Option<Instant> {
      None
    }

    fn run(&mut self, _now: Instant) {}

    fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
      Ended::done()
    }
  }

  impl StreamMachine for BadTakeServer {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, _stream: StreamId, input: Input<'_>) -> Self::Took {
      match input {
        Input::Octets(b) => Took::ready(b.len()),
        Input::Border => Took::ready(self.take_on_border),
        Input::End => Took::ready(self.take_on_end),
      }
    }

    fn output(
      &mut self,
      _now: Instant,
      _stream: StreamId,
      _room: &mut Self::Room<'_>,
    ) -> Self::Left {
      Left::idle(0)
    }

    fn writable_streams(&self, _out: &mut Vec<StreamId>) {}

    fn due(&self) -> Option<Instant> {
      None
    }

    fn run(&mut self, _now: Instant) {}

    fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
      Ended::done()
    }
  }

  // Pipe Input::End with taken = 1 -> InvalidProgress; taken = 0 -> Ok.
  let pipe_cfg = PipeConfig::new().with_delay(Duration::ZERO);
  let mut pc1 = EchoClient::new(b"a".to_vec());
  pc1.expected_len = 0;
  let mut ps1 = BadTakeServer {
    take_on_border: 0,
    take_on_end: 1,
  };
  assert_eq!(
    PipeSim::run(8, &pipe_cfg, &mut pc1, &mut ps1)
      .unwrap_err()
      .kind(),
    SimErrorKind::InvalidProgress
  );
  let mut pc2 = EchoClient::new(b"a".to_vec());
  pc2.expected_len = 0;
  let mut ps2 = BadTakeServer {
    take_on_border: 0,
    take_on_end: 0,
  };
  PipeSim::run(8, &pipe_cfg, &mut pc2, &mut ps2).expect("pipe taken=0 on End passes");

  // Messages Input::Border with taken = 1 and Input::End with taken = 1 -> InvalidProgress; 0 -> Ok.
  let msg_cfg = MessageConfig::new().with_delay_range(Duration::ZERO, Duration::ZERO);
  let mut mc1 = MessageEchoClient::new(vec![b"a".to_vec()]);
  mc1.expected_count = 0;
  let mut ms1 = BadTakeServer {
    take_on_border: 1,
    take_on_end: 0,
  };
  assert_eq!(
    MessageSim::run(8, &msg_cfg, &mut mc1, &mut ms1)
      .unwrap_err()
      .kind(),
    SimErrorKind::InvalidProgress
  );
  let mut mc2 = MessageEchoClient::new(vec![b"a".to_vec()]);
  mc2.expected_count = 0;
  let mut ms2 = BadTakeServer {
    take_on_border: 0,
    take_on_end: 1,
  };
  assert_eq!(
    MessageSim::run(8, &msg_cfg, &mut mc2, &mut ms2)
      .unwrap_err()
      .kind(),
    SimErrorKind::InvalidProgress
  );
  let mut mc3 = MessageEchoClient::new(vec![b"a".to_vec()]);
  mc3.expected_count = 0;
  let mut ms3 = BadTakeServer {
    take_on_border: 0,
    take_on_end: 0,
  };
  MessageSim::run(8, &msg_cfg, &mut mc3, &mut ms3).expect("messages taken=0 passes");

  // Streams Input::End with taken = 1 -> InvalidProgress; taken = 0 -> Ok.
  let stream_cfg = StreamConfig::new().with_delay_range(Duration::ZERO, Duration::ZERO);
  let mut sc1 = MultiStreamClient::new(&[], &[(StreamId::client_uni(0), b"a")]);
  let mut ss1 = BadTakeServer {
    take_on_border: 0,
    take_on_end: 1,
  };
  assert_eq!(
    StreamSim::run(8, &stream_cfg, &mut sc1, &mut ss1)
      .unwrap_err()
      .kind(),
    SimErrorKind::InvalidProgress
  );
  let mut sc2 = MultiStreamClient::new(&[], &[(StreamId::client_uni(0), b"a")]);
  let mut ss2 = BadTakeServer {
    take_on_border: 0,
    take_on_end: 0,
  };
  StreamSim::run(8, &stream_cfg, &mut sc2, &mut ss2).expect("streams taken=0 on End passes");
}

#[test]
fn stream_shutdown_never_drops_pending_reset_pair() {
  struct ResetDuringShutdownClient {
    queue_in_end: bool,
    wrote: bool,
    action: Option<StreamAction>,
    timer: Option<Instant>,
    end_ready: bool,
  }

  impl StreamMachine for ResetDuringShutdownClient {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, _stream: StreamId, _input: Input<'_>) -> Self::Took {
      Took::ready(0)
    }

    fn output(&mut self, _now: Instant, stream: StreamId, room: &mut Self::Room<'_>) -> Self::Left {
      self.wrote = true;
      if !self.queue_in_end {
        self.action = Some(StreamAction::Reset(StreamSignal::new(stream, 5)));
      }
      let n = room.write(&[0x55]);
      Left::idle(n)
    }

    fn writable_streams(&self, out: &mut Vec<StreamId>) {
      if !self.wrote {
        out.push(StreamId::client_uni(0));
      }
    }

    fn poll_action(&mut self) -> Option<StreamAction> {
      self.action.take()
    }

    fn due(&self) -> Option<Instant> {
      self.timer
    }

    fn run(&mut self, _now: Instant) {
      self.timer = None;
      self.end_ready = true;
    }

    fn end(&mut self, now: Instant, _why: Self::End) -> Self::Ended {
      if !self.queue_in_end || self.end_ready {
        return Ended::done();
      }
      if self.timer.is_none() {
        self.action = Some(StreamAction::Reset(StreamSignal::new(
          StreamId::client_uni(0),
          5,
        )));
        self.timer = Some(now.saturating_add(Duration::from_millis(1)));
      }
      Ended::pending()
    }
  }

  let cfg = StreamConfig::new().with_delay_range(Duration::ZERO, Duration::ZERO);

  // Broken: queues Reset only inside end(Orderly) after carrier entered shutdown -> Hang.
  let mut c_bad = ResetDuringShutdownClient {
    queue_in_end: true,
    wrote: false,
    action: None,
    timer: None,
    end_ready: false,
  };
  let mut s_bad = IdleStreamPeer::new();
  let err = StreamSim::run(9, &cfg, &mut c_bad, &mut s_bad).unwrap_err();
  assert_eq!(err.kind(), SimErrorKind::Hang);

  // Mended: queues Reset while connection is open -> server notified before shutdown -> Ok.
  let mut c_ok = ResetDuringShutdownClient {
    queue_in_end: false,
    wrote: false,
    action: None,
    timer: None,
    end_ready: false,
  };
  let mut s_ok = IdleStreamPeer::new();
  StreamSim::run(9, &cfg, &mut c_ok, &mut s_ok).expect("reset before shutdown delivered");
  assert_eq!(
    s_ok.resets,
    vec![StreamSignal::new(StreamId::client_uni(0), 5)]
  );
}

#[test]
fn long_delays_above_u64_nanos_preserve_event_order() {
  struct TimedOrderServer {
    timer_at: Instant,
    fired: bool,
    timer_fired_at: Option<Instant>,
    byte_arrived_at: Option<Instant>,
  }

  impl Machine for TimedOrderServer {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, now: Instant, input: Input<'_>) -> Self::Took {
      match input {
        Input::Octets(b) => {
          self.byte_arrived_at = Some(now);
          Took::ready(b.len())
        }
        Input::Border | Input::End => Took::ready(0),
      }
    }

    fn output(&mut self, _now: Instant, _room: &mut Self::Room<'_>) -> Self::Left {
      Left::closed(0)
    }

    fn due(&self) -> Option<Instant> {
      if self.fired {
        None
      } else {
        Some(self.timer_at)
      }
    }

    fn run(&mut self, now: Instant) {
      self.fired = true;
      self.timer_fired_at = Some(now);
    }

    fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
      Ended::done()
    }
  }

  let timer_at = Instant::from_secs(19_000_000_000);
  let min_delay = Duration::from_secs(20_000_000_000);
  let max_delay = Duration::from_secs(20_000_000_001);

  let cfg = PipeConfig::new()
    .with_delay_range(min_delay, max_delay)
    .with_slow_read_chance_pct(0);
  let mut c = EchoClient::new(vec![0x7f]);
  c.expected_len = 0;
  let mut s = TimedOrderServer {
    timer_at,
    fired: false,
    timer_fired_at: None,
    byte_arrived_at: None,
  };
  PipeSim::run(15, &cfg, &mut c, &mut s).expect("long delay pipe run");
  assert_eq!(s.timer_fired_at, Some(timer_at));
  let arrived = s.byte_arrived_at.expect("byte arrived");
  assert!(
    arrived >= Instant::from_secs(20_000_000_000),
    "expected arrival >= 20B s, got {arrived}"
  );
  assert!(s.timer_fired_at.unwrap() < arrived);
}

#[test]
fn unbounded_poll_action_hits_step_limit_pair() {
  struct EndlessResetClient {
    endless: bool,
    seq: u64,
  }

  impl StreamMachine for EndlessResetClient {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, _stream: StreamId, _input: Input<'_>) -> Self::Took {
      Took::ready(0)
    }

    fn output(
      &mut self,
      _now: Instant,
      _stream: StreamId,
      _room: &mut Self::Room<'_>,
    ) -> Self::Left {
      Left::idle(0)
    }

    fn writable_streams(&self, _out: &mut Vec<StreamId>) {}

    fn poll_action(&mut self) -> Option<StreamAction> {
      if !self.endless && self.seq >= 1 {
        return None;
      }
      let id = StreamId::client_uni(self.seq);
      self.seq += 1;
      Some(StreamAction::Reset(StreamSignal::new(id, 1)))
    }

    fn due(&self) -> Option<Instant> {
      None
    }

    fn run(&mut self, _now: Instant) {}

    fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
      Ended::done()
    }
  }

  // Broken: endless poll_action() stops cleanly at max_steps = 1.
  let tight_cfg = StreamConfig::new().with_max_steps(1);
  let mut c_bad = EndlessResetClient {
    endless: true,
    seq: 0,
  };
  let mut s_bad = IdleStreamPeer::new();
  let err = StreamSim::run(16, &tight_cfg, &mut c_bad, &mut s_bad).unwrap_err();
  assert_eq!(err.kind(), SimErrorKind::StepLimitExceeded);
  assert_eq!(err.steps(), 1);

  // Mended: emits a single reset and terminates cleanly.
  let ok_cfg = StreamConfig::new().with_delay_range(Duration::ZERO, Duration::ZERO);
  let mut c_ok = EndlessResetClient {
    endless: false,
    seq: 0,
  };
  let mut s_ok = IdleStreamPeer::new();
  StreamSim::run(16, &ok_cfg, &mut c_ok, &mut s_ok).expect("finite reset completes");
  assert_eq!(s_ok.resets.len(), 1);
}

#[test]
fn extreme_buffer_config_values_do_not_panic() {
  let payload = b"bounded".to_vec();

  let pipe_cfg = PipeConfig::new()
    .with_max_chunk(usize::MAX)
    .with_max_write_room(usize::MAX)
    .with_delay(Duration::ZERO);
  let mut pc = EchoClient::new(payload.clone());
  let mut ps = EchoServer::new();
  PipeSim::run(17, &pipe_cfg, &mut pc, &mut ps).expect("extreme pipe config succeeds");
  assert_eq!(pc.received, payload);

  let msg_cfg = MessageConfig::new()
    .with_max_message_len(usize::MAX)
    .with_delay_range(Duration::ZERO, Duration::ZERO);
  let mut mc = MessageEchoClient::new(vec![payload.clone()]);
  let mut ms = MessageEchoServer::new(usize::MAX);
  MessageSim::run(17, &msg_cfg, &mut mc, &mut ms).expect("extreme message config succeeds");
  assert_eq!(mc.received, vec![payload.clone()]);

  let stream_cfg = StreamConfig::new()
    .with_max_chunk(usize::MAX)
    .with_max_write_room(usize::MAX)
    .with_delay_range(Duration::ZERO, Duration::ZERO);
  let s0 = StreamId::client_bidi(0);
  let mut sc = MultiStreamClient::new(&[(s0, &payload)], &[]);
  let mut ss = MultiStreamEchoServer::new();
  StreamSim::run(17, &stream_cfg, &mut sc, &mut ss).expect("extreme stream config succeeds");
  assert_eq!(sc.received.get(&s0), Some(&payload));
}

// ── Simulator hooks: check after every step, run_twice digest check, run_seeds marks ───────

#[test]
fn check_hook_stops_immediately_with_seed_and_step_across_all_carriers() {
  struct InvariantBreakServer {
    octets_seen: usize,
    fail_after: usize,
  }

  impl Machine for InvariantBreakServer {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, input: Input<'_>) -> Self::Took {
      match input {
        Input::Octets(b) => {
          self.octets_seen += b.len();
          Took::ready(b.len())
        }
        Input::Border | Input::End => Took::ready(0),
      }
    }

    fn output(&mut self, _now: Instant, _room: &mut Self::Room<'_>) -> Self::Left {
      Left::closed(0)
    }

    fn due(&self) -> Option<Instant> {
      None
    }

    fn run(&mut self, _now: Instant) {}

    fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
      Ended::done()
    }

    fn check(&self) -> Result<(), String> {
      if self.octets_seen >= self.fail_after {
        return Err(format!("count {} exceeded limit", self.octets_seen));
      }
      Ok(())
    }
  }

  impl StreamMachine for InvariantBreakServer {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, _stream: StreamId, input: Input<'_>) -> Self::Took {
      match input {
        Input::Octets(b) => {
          self.octets_seen += b.len();
          Took::ready(b.len())
        }
        Input::Border | Input::End => Took::ready(0),
      }
    }

    fn output(
      &mut self,
      _now: Instant,
      _stream: StreamId,
      _room: &mut Self::Room<'_>,
    ) -> Self::Left {
      Left::idle(0)
    }

    fn writable_streams(&self, _out: &mut Vec<StreamId>) {}

    fn due(&self) -> Option<Instant> {
      None
    }

    fn run(&mut self, _now: Instant) {}

    fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
      Ended::done()
    }

    fn check(&self) -> Result<(), String> {
      if self.octets_seen >= self.fail_after {
        return Err(format!("count {} exceeded limit", self.octets_seen));
      }
      Ok(())
    }
  }

  // PipeSim stops right on the step that violates server.check().
  let pipe_cfg = PipeConfig::new()
    .with_delay(Duration::ZERO)
    .with_max_chunk(2)
    .with_max_write_room(2);
  let mut pc = EchoClient::new(b"abcdef".to_vec());
  pc.expected_len = 0;
  let mut ps = InvariantBreakServer {
    octets_seen: 0,
    fail_after: 2,
  };
  let perr = PipeSim::run(404, &pipe_cfg, &mut pc, &mut ps).unwrap_err();
  assert_eq!(perr.kind(), SimErrorKind::InvariantViolated);
  assert_eq!(perr.seed(), 404);
  assert!(perr.steps() >= 1);
  assert!(
    perr
      .detail()
      .is_some_and(|d| d.contains("server invariant failed"))
  );
  assert!(perr.to_string().contains("seed 404"));

  // MessageSim stops right on the step that violates server.check().
  let msg_cfg = MessageConfig::new().with_delay_range(Duration::ZERO, Duration::ZERO);
  let mut mc = MessageEchoClient::new(vec![b"ab".to_vec(), b"cd".to_vec()]);
  mc.expected_count = 0;
  let mut ms = InvariantBreakServer {
    octets_seen: 0,
    fail_after: 2,
  };
  let merr = MessageSim::run(405, &msg_cfg, &mut mc, &mut ms).unwrap_err();
  assert_eq!(merr.kind(), SimErrorKind::InvariantViolated);
  assert_eq!(merr.seed(), 405);
  assert!(merr.steps() >= 1);

  // StreamSim stops right on the step that violates server.check().
  let stream_cfg = StreamConfig::new().with_delay_range(Duration::ZERO, Duration::ZERO);
  let mut sc = MultiStreamClient::new(&[], &[(StreamId::client_uni(0), b"abcd")]);
  let mut ss = InvariantBreakServer {
    octets_seen: 0,
    fail_after: 2,
  };
  let serr = StreamSim::run(406, &stream_cfg, &mut sc, &mut ss).unwrap_err();
  assert_eq!(serr.kind(), SimErrorKind::InvariantViolated);
  assert_eq!(serr.seed(), 406);
  assert!(serr.steps() >= 1);
}

#[test]
fn run_twice_compares_digests_and_catches_divergence_across_all_carriers() {
  struct DigestServer {
    digest_value: u64,
    marks_value: u128,
    received: usize,
    peer_eof: bool,
  }

  impl Machine for DigestServer {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, input: Input<'_>) -> Self::Took {
      match input {
        Input::Octets(b) => {
          self.received += b.len();
          Took::ready(b.len())
        }
        Input::Border => Took::ready(0),
        Input::End => {
          self.peer_eof = true;
          Took::ready(0)
        }
      }
    }

    fn output(&mut self, _now: Instant, _room: &mut Self::Room<'_>) -> Self::Left {
      if self.peer_eof {
        Left::closed(0)
      } else {
        Left::idle(0)
      }
    }

    fn due(&self) -> Option<Instant> {
      None
    }

    fn run(&mut self, _now: Instant) {}

    fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
      Ended::done()
    }

    fn digest(&self) -> u64 {
      self.digest_value ^ (self.received as u64)
    }

    fn marks(&self) -> u128 {
      self.marks_value
    }
  }

  impl StreamMachine for DigestServer {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, _stream: StreamId, input: Input<'_>) -> Self::Took {
      match input {
        Input::Octets(b) => {
          self.received += b.len();
          Took::ready(b.len())
        }
        Input::Border | Input::End => Took::ready(0),
      }
    }

    fn output(
      &mut self,
      _now: Instant,
      _stream: StreamId,
      _room: &mut Self::Room<'_>,
    ) -> Self::Left {
      Left::idle(0)
    }

    fn writable_streams(&self, _out: &mut Vec<StreamId>) {}

    fn due(&self) -> Option<Instant> {
      None
    }

    fn run(&mut self, _now: Instant) {}

    fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
      Ended::done()
    }

    fn digest(&self) -> u64 {
      self.digest_value ^ (self.received as u64)
    }

    fn marks(&self) -> u128 {
      self.marks_value
    }
  }

  // Deterministic run_twice succeeds and reports non-zero digest.
  let pipe_cfg = PipeConfig::new().with_delay(Duration::ZERO);
  let ok_pipe = PipeSim::run_twice(501, &pipe_cfg, || {
    let mut c = EchoClient::new(b"hello".to_vec());
    c.expected_len = 0;
    let s = DigestServer {
      digest_value: 0x1234_5678,
      marks_value: 1 << 2,
      received: 0,
      peer_eof: false,
    };
    (c, s)
  })
  .expect("deterministic pipe run_twice succeeds");
  assert_eq!(ok_pipe.server_digest(), 0x1234_5678 ^ 5);
  assert_eq!(ok_pipe.marks(), 1 << 2);

  // Divergent digest on second run is caught as NonDeterministic on PipeSim.
  let mut run_idx = 0u64;
  let pipe_err = PipeSim::run_twice(502, &pipe_cfg, || {
    run_idx += 1;
    let mut c = EchoClient::new(b"hello".to_vec());
    c.expected_len = 0;
    let s = DigestServer {
      digest_value: run_idx,
      marks_value: 0,
      received: 0,
      peer_eof: false,
    };
    (c, s)
  })
  .unwrap_err();
  assert_eq!(pipe_err.kind(), SimErrorKind::NonDeterministic);
  assert_eq!(pipe_err.seed(), 502);

  // MessageSim run_twice catches divergent digests too.
  let msg_cfg = MessageConfig::new().with_delay_range(Duration::ZERO, Duration::ZERO);
  let mut msg_idx = 0u64;
  let msg_err = MessageSim::run_twice(503, &msg_cfg, || {
    msg_idx += 1;
    let mut c = MessageEchoClient::new(vec![b"hello".to_vec()]);
    c.expected_count = 0;
    let s = DigestServer {
      digest_value: msg_idx,
      marks_value: 0,
      received: 0,
      peer_eof: false,
    };
    (c, s)
  })
  .unwrap_err();
  assert_eq!(msg_err.kind(), SimErrorKind::NonDeterministic);
  assert_eq!(msg_err.seed(), 503);

  // StreamSim run_twice passes when deterministic and catches divergent digests.
  let stream_cfg = StreamConfig::new().with_delay_range(Duration::ZERO, Duration::ZERO);
  StreamSim::run_twice(504, &stream_cfg, || {
    let c = MultiStreamClient::new(&[], &[(StreamId::client_uni(0), b"hello")]);
    let s = DigestServer {
      digest_value: 0xfeed_face,
      marks_value: 1 << 5,
      received: 0,
      peer_eof: false,
    };
    (c, s)
  })
  .expect("deterministic stream run_twice succeeds");

  let mut stream_idx = 0u64;
  let stream_err = StreamSim::run_twice(505, &stream_cfg, || {
    stream_idx += 1;
    let c = MultiStreamClient::new(&[], &[(StreamId::client_uni(0), b"hello")]);
    let s = DigestServer {
      digest_value: stream_idx,
      marks_value: 0,
      received: 0,
      peer_eof: false,
    };
    (c, s)
  })
  .unwrap_err();
  assert_eq!(stream_err.kind(), SimErrorKind::NonDeterministic);
  assert_eq!(stream_err.seed(), 505);
}

#[test]
fn run_seeds_summary_reports_which_marks_were_never_set() {
  const MARK_SMALL_CHUNK: u128 = 1 << 0;
  const MARK_BIG_CHUNK: u128 = 1 << 1;
  const MARK_NEVER_HIT: u128 = 1 << 2;
  const MARK_NAMES: &[&str] = &["small_chunk", "big_chunk", "never_hit"];

  struct MarkedServer {
    marks: u128,
    peer_eof: bool,
  }

  impl Machine for MarkedServer {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, input: Input<'_>) -> Self::Took {
      match input {
        Input::Octets(b) => {
          if b.len() <= 2 {
            self.marks |= MARK_SMALL_CHUNK;
          } else {
            self.marks |= MARK_BIG_CHUNK;
          }
          Took::ready(b.len())
        }
        Input::Border => Took::ready(0),
        Input::End => {
          self.peer_eof = true;
          Took::ready(0)
        }
      }
    }

    fn output(&mut self, _now: Instant, _room: &mut Self::Room<'_>) -> Self::Left {
      if self.peer_eof {
        Left::closed(0)
      } else {
        Left::idle(0)
      }
    }

    fn due(&self) -> Option<Instant> {
      None
    }

    fn run(&mut self, _now: Instant) {}

    fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
      Ended::done()
    }

    fn marks(&self) -> u128 {
      self.marks
    }
  }

  impl StreamMachine for MarkedServer {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, _stream: StreamId, input: Input<'_>) -> Self::Took {
      match input {
        Input::Octets(b) => {
          if b.len() <= 2 {
            self.marks |= MARK_SMALL_CHUNK;
          } else {
            self.marks |= MARK_BIG_CHUNK;
          }
          Took::ready(b.len())
        }
        Input::Border | Input::End => Took::ready(0),
      }
    }

    fn output(
      &mut self,
      _now: Instant,
      _stream: StreamId,
      _room: &mut Self::Room<'_>,
    ) -> Self::Left {
      Left::idle(0)
    }

    fn writable_streams(&self, _out: &mut Vec<StreamId>) {}

    fn due(&self) -> Option<Instant> {
      None
    }

    fn run(&mut self, _now: Instant) {}

    fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
      Ended::done()
    }

    fn marks(&self) -> u128 {
      self.marks
    }
  }

  let expected_all = MARK_SMALL_CHUNK | MARK_BIG_CHUNK | MARK_NEVER_HIT;
  let pipe_cfg = PipeConfig::new()
    .with_delay(Duration::ZERO)
    .with_max_chunk(8)
    .with_max_write_room(8);

  let summary = PipeSim::run_seeds(1u64..=20, &pipe_cfg, expected_all, |_seed| {
    let mut c = EchoClient::new(b"0123456789abcdef".to_vec());
    c.expected_len = 0;
    let s = MarkedServer {
      marks: 0,
      peer_eof: false,
    };
    (c, s)
  })
  .expect("pipe seed sweep completes");
  assert_eq!(summary.seeds_run(), 20);
  assert!(!summary.all_marks_hit());
  assert_eq!(summary.missing_marks(), MARK_NEVER_HIT);
  assert_eq!(summary.missing_mark_bits(), vec![2]);
  assert_eq!(summary.missing_mark_names(MARK_NAMES), vec!["never_hit"]);
  assert!(summary.to_string().contains("missing mark bits [2]"));

  let covered = PipeSim::run_seeds(
    1u64..=20,
    &pipe_cfg,
    MARK_SMALL_CHUNK | MARK_BIG_CHUNK,
    |_seed| {
      let mut c = EchoClient::new(b"0123456789abcdef".to_vec());
      c.expected_len = 0;
      let s = MarkedServer {
        marks: 0,
        peer_eof: false,
      };
      (c, s)
    },
  )
  .expect("pipe seed sweep hits expected marks");
  assert!(covered.all_marks_hit());
  assert_eq!(covered.missing_marks(), 0);
  assert!(covered.missing_mark_bits().is_empty());

  // MessageSim sweep: 1-byte and 4-byte messages hit both chunk marks; bit 2 stays missing.
  let msg_cfg = MessageConfig::new().with_delay_range(Duration::ZERO, Duration::ZERO);
  let msg_summary = MessageSim::run_seeds(1u64..=5, &msg_cfg, expected_all, |_seed| {
    let mut c = MessageEchoClient::new(vec![b"x".to_vec(), b"wxyz".to_vec()]);
    c.expected_count = 0;
    let s = MarkedServer {
      marks: 0,
      peer_eof: false,
    };
    (c, s)
  })
  .expect("message seed sweep completes");
  assert_eq!(msg_summary.seeds_run(), 5);
  assert_eq!(msg_summary.missing_marks(), MARK_NEVER_HIT);

  // StreamSim sweep: hits small and big chunks across 20 seeds; bit 2 stays missing.
  let stream_cfg = StreamConfig::new()
    .with_delay_range(Duration::ZERO, Duration::ZERO)
    .with_max_chunk(8)
    .with_max_write_room(8);
  let stream_summary = StreamSim::run_seeds(1u64..=20, &stream_cfg, expected_all, |_seed| {
    let c = MultiStreamClient::new(&[], &[(StreamId::client_uni(0), b"0123456789abcdef")]);
    let s = MarkedServer {
      marks: 0,
      peer_eof: false,
    };
    (c, s)
  })
  .expect("stream seed sweep completes");
  assert_eq!(stream_summary.seeds_run(), 20);
  assert_eq!(stream_summary.missing_marks(), MARK_NEVER_HIT);
}

// ── Unified hold clearing, post-Done silence/output probe, stream close & signal credit ────

#[test]
fn done_asks_nothing_and_end_probe_catches_post_done_output_pair() {
  struct StrictDoneMachine {
    done: bool,
    emit_output_after_done: bool,
  }

  impl Machine for StrictDoneMachine {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, _input: Input<'_>) -> Self::Took {
      assert!(!self.done, "input called after Done");
      Took::ready(0)
    }

    fn output(&mut self, _now: Instant, room: &mut Self::Room<'_>) -> Self::Left {
      if self.done && self.emit_output_after_done {
        let n = room.write(&[0xee]);
        return Left::idle(n);
      }
      Left::idle(0)
    }

    fn due(&self) -> Option<Instant> {
      assert!(!self.done, "due called after Done");
      None
    }

    fn run(&mut self, _now: Instant) {
      assert!(!self.done, "run called after Done");
    }

    fn can_program_step(&self) -> bool {
      assert!(!self.done, "can_program_step called after Done");
      false
    }

    fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
      assert!(!self.done, "end called twice after Done");
      self.done = true;
      Ended::done()
    }
  }

  impl StreamMachine for StrictDoneMachine {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, _stream: StreamId, _input: Input<'_>) -> Self::Took {
      assert!(!self.done, "stream input called after Done");
      Took::ready(0)
    }

    fn output(
      &mut self,
      _now: Instant,
      _stream: StreamId,
      _room: &mut Self::Room<'_>,
    ) -> Self::Left {
      assert!(!self.done, "stream output called after Done");
      Left::idle(0)
    }

    fn writable_streams(&self, out: &mut Vec<StreamId>) {
      if self.done && self.emit_output_after_done {
        out.push(StreamId::client_uni(0));
      }
    }

    fn poll_action(&mut self) -> Option<StreamAction> {
      assert!(!self.done, "poll_action called after Done");
      None
    }

    fn due(&self) -> Option<Instant> {
      assert!(!self.done, "due called after Done");
      None
    }

    fn run(&mut self, _now: Instant) {
      assert!(!self.done, "run called after Done");
    }

    fn can_program_step(&self) -> bool {
      assert!(!self.done, "can_program_step called after Done");
      false
    }

    fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
      assert!(!self.done, "end called twice after Done");
      self.done = true;
      Ended::done()
    }
  }

  // PipeSim: right machine asks nothing after Done and succeeds; broken machine producing 1 byte
  // via output() after Done is caught as InvalidProgress.
  let pipe_cfg = PipeConfig::new().with_break_after_octets(Some(0));
  let mut pc_ok = StrictDoneMachine {
    done: false,
    emit_output_after_done: false,
  };
  let mut ps_ok = StrictDoneMachine {
    done: false,
    emit_output_after_done: false,
  };
  PipeSim::run(101, &pipe_cfg, &mut pc_ok, &mut ps_ok).expect("pipe strict Done passes");

  let mut pc_bad = StrictDoneMachine {
    done: false,
    emit_output_after_done: true,
  };
  let mut ps_bad = IdlePeer;
  let perr = PipeSim::run(101, &pipe_cfg, &mut pc_bad, &mut ps_bad).unwrap_err();
  assert_eq!(perr.kind(), SimErrorKind::InvalidProgress);
  assert_eq!(perr.seed(), 101);

  // MessageSim: right passes, broken post-Done output caught as InvalidProgress.
  let msg_cfg = MessageConfig::new().with_break_after_messages(Some(0));
  let mut mc_ok = StrictDoneMachine {
    done: false,
    emit_output_after_done: false,
  };
  let mut ms_ok = StrictDoneMachine {
    done: false,
    emit_output_after_done: false,
  };
  MessageSim::run(102, &msg_cfg, &mut mc_ok, &mut ms_ok).expect("message strict Done passes");

  let mut mc_bad = StrictDoneMachine {
    done: false,
    emit_output_after_done: true,
  };
  let mut ms_bad = IdlePeer;
  let merr = MessageSim::run(102, &msg_cfg, &mut mc_bad, &mut ms_bad).unwrap_err();
  assert_eq!(merr.kind(), SimErrorKind::InvalidProgress);
  assert_eq!(merr.seed(), 102);

  // StreamSim: right asks nothing after Done and passes; broken advertising stream after Done
  // is caught as InvalidProgress.
  let stream_cfg = StreamConfig::new();
  let mut sc_ok = StrictDoneMachine {
    done: false,
    emit_output_after_done: false,
  };
  let mut ss_ok = StrictDoneMachine {
    done: false,
    emit_output_after_done: false,
  };
  StreamSim::run(103, &stream_cfg, &mut sc_ok, &mut ss_ok).expect("stream strict Done passes");

  let mut sc_bad = StrictDoneMachine {
    done: false,
    emit_output_after_done: true,
  };
  let mut ss_bad = IdleStreamPeer::new();
  let serr = StreamSim::run(103, &stream_cfg, &mut sc_bad, &mut ss_bad).unwrap_err();
  assert_eq!(serr.kind(), SimErrorKind::InvalidProgress);
  assert_eq!(serr.seed(), 103);
}

#[test]
fn input_paused_zero_wakes_idle_output_on_pipe_and_messages_pair() {
  struct PauseThenReplyServer {
    queue_reply: bool,
    reply_pending: bool,
    reply_sent: bool,
    consumed: bool,
    peer_eof: bool,
  }

  impl Machine for PauseThenReplyServer {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, input: Input<'_>) -> Self::Took {
      match input {
        Input::Octets(b) => {
          if !self.reply_sent {
            if self.queue_reply {
              self.reply_pending = true;
            }
            return Took::paused(0);
          }
          self.consumed = true;
          Took::ready(b.len())
        }
        Input::Border => Took::ready(0),
        Input::End => {
          self.peer_eof = true;
          Took::ready(0)
        }
      }
    }

    fn output(&mut self, _now: Instant, room: &mut Self::Room<'_>) -> Self::Left {
      if self.reply_pending {
        self.reply_pending = false;
        self.reply_sent = true;
        let n = room.write(&[0x5a]);
        return Left::idle(n);
      }
      if self.peer_eof {
        Left::closed(0)
      } else {
        Left::idle(0)
      }
    }

    fn due(&self) -> Option<Instant> {
      None
    }

    fn run(&mut self, _now: Instant) {}

    fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
      Ended::done()
    }
  }

  // PipeSim seed 0: server returns Left::idle(0) first, then on client octet queues reply and
  // returns Took::paused(0); output wakes, writes reply, input resumes and finishes cleanly.
  let pipe_cfg = PipeConfig::new();
  let mut pc_ok = EchoClient::new(vec![0x11]);
  pc_ok.expected_len = 1;
  let mut ps_ok = PauseThenReplyServer {
    queue_reply: true,
    reply_pending: false,
    reply_sent: false,
    consumed: false,
    peer_eof: false,
  };
  PipeSim::run(0, &pipe_cfg, &mut pc_ok, &mut ps_ok)
    .expect("pipe output wakes after Took::paused(0)");
  assert!(ps_ok.consumed);
  assert_eq!(pc_ok.received, vec![0x5a]);

  // Broken pipe server pauses without queueing any reply -> Hang.
  let mut pc_bad = EchoClient::new(vec![0x11]);
  pc_bad.expected_len = 0;
  let mut ps_bad = PauseThenReplyServer {
    queue_reply: false,
    reply_pending: false,
    reply_sent: false,
    consumed: false,
    peer_eof: false,
  };
  assert_eq!(
    PipeSim::run(0, &pipe_cfg, &mut pc_bad, &mut ps_bad)
      .unwrap_err()
      .kind(),
    SimErrorKind::Hang
  );

  // MessageSim seed 0: same pattern succeeds for right machine and hangs for broken machine.
  let msg_cfg = MessageConfig::new();
  let mut mc_ok = MessageEchoClient::new(vec![vec![0x11]]);
  mc_ok.expected_count = 1;
  let mut ms_ok = PauseThenReplyServer {
    queue_reply: true,
    reply_pending: false,
    reply_sent: false,
    consumed: false,
    peer_eof: false,
  };
  MessageSim::run(0, &msg_cfg, &mut mc_ok, &mut ms_ok)
    .expect("message output wakes after Took::paused(0)");
  assert!(ms_ok.consumed);
  assert_eq!(mc_ok.received, vec![vec![0x5a]]);

  let mut mc_bad = MessageEchoClient::new(vec![vec![0x11]]);
  mc_bad.expected_count = 0;
  let mut ms_bad = PauseThenReplyServer {
    queue_reply: false,
    reply_pending: false,
    reply_sent: false,
    consumed: false,
    peer_eof: false,
  };
  assert_eq!(
    MessageSim::run(0, &msg_cfg, &mut mc_bad, &mut ms_bad)
      .unwrap_err()
      .kind(),
    SimErrorKind::Hang
  );
}

#[test]
fn stream_output_clears_receiver_pause_so_peer_fin_delivers_pair() {
  struct PauseAndReplyStreamServer {
    send_reply: bool,
    need_reply: bool,
    replied: bool,
    saw_fin: bool,
  }

  impl StreamMachine for PauseAndReplyStreamServer {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, _stream: StreamId, input: Input<'_>) -> Self::Took {
      match input {
        Input::Octets(b) => {
          if self.send_reply {
            self.need_reply = true;
          }
          Took::paused(b.len())
        }
        Input::Border => Took::ready(0),
        Input::End => {
          self.saw_fin = true;
          Took::ready(0)
        }
      }
    }

    fn output(
      &mut self,
      _now: Instant,
      _stream: StreamId,
      room: &mut Self::Room<'_>,
    ) -> Self::Left {
      self.need_reply = false;
      self.replied = true;
      let n = room.write(&[0x77]);
      Left::closed(n)
    }

    fn writable_streams(&self, out: &mut Vec<StreamId>) {
      if self.need_reply && !self.replied {
        out.push(StreamId::client_bidi(0));
      }
    }

    fn due(&self) -> Option<Instant> {
      None
    }

    fn run(&mut self, _now: Instant) {}

    fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
      Ended::done()
    }
  }

  let cfg = StreamConfig::new().with_delay_range(Duration::ZERO, Duration::ZERO);
  let b0 = StreamId::client_bidi(0);

  // Right: server pauses on client octet, writes reply, and output clears stall so FIN arrives.
  let mut c_ok = MultiStreamClient::new(&[(b0, &[0x22])], &[]);
  let mut s_ok = PauseAndReplyStreamServer {
    send_reply: true,
    need_reply: false,
    replied: false,
    saw_fin: false,
  };
  let rep = StreamSim::run(1, &cfg, &mut c_ok, &mut s_ok)
    .expect("stream output clears receiver pause for FIN");
  assert!(s_ok.saw_fin);
  assert_eq!(rep.open_streams(), 0);

  // Broken: server pauses and never writes or runs -> FIN remains blocked -> Hang.
  let mut c_bad = MultiStreamClient::new(&[(b0, &[0x22])], &[]);
  let mut s_bad = PauseAndReplyStreamServer {
    send_reply: false,
    need_reply: false,
    replied: false,
    saw_fin: false,
  };
  assert_eq!(
    StreamSim::run(1, &cfg, &mut c_bad, &mut s_bad)
      .unwrap_err()
      .kind(),
    SimErrorKind::Hang
  );
  assert!(!s_bad.saw_fin);
}

#[test]
fn reader_closed_stream_frees_open_limit_slot_pair() {
  struct CloseOnFirstStreamServer {
    close_first: bool,
    seen: usize,
  }

  impl StreamMachine for CloseOnFirstStreamServer {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, stream: StreamId, input: Input<'_>) -> Self::Took {
      match input {
        Input::Octets(b) => {
          self.seen += 1;
          if stream == StreamId::client_uni(0) {
            if self.close_first {
              Took::closed(b.len())
            } else {
              Took::paused(b.len())
            }
          } else {
            Took::ready(b.len())
          }
        }
        Input::Border | Input::End => Took::ready(0),
      }
    }

    fn output(
      &mut self,
      _now: Instant,
      _stream: StreamId,
      _room: &mut Self::Room<'_>,
    ) -> Self::Left {
      Left::idle(0)
    }

    fn writable_streams(&self, _out: &mut Vec<StreamId>) {}

    fn due(&self) -> Option<Instant> {
      None
    }

    fn run(&mut self, _now: Instant) {}

    fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
      Ended::done()
    }
  }

  let cfg = StreamConfig::new()
    .with_delay_range(Duration::ZERO, Duration::ZERO)
    .with_max_open_streams(Some(1));
  let u0 = StreamId::client_uni(0);
  let u1 = StreamId::client_uni(1);

  // Right: server closes first uni stream with Took::closed(1), freeing slot for second stream.
  let mut c_ok = MultiStreamClient::new(&[], &[(u0, &[1]), (u1, &[2])]);
  let mut s_ok = CloseOnFirstStreamServer {
    close_first: true,
    seen: 0,
  };
  let rep = StreamSim::run(2, &cfg, &mut c_ok, &mut s_ok)
    .expect("Took::closed frees max_open_streams slot");
  assert_eq!(s_ok.seen, 2);
  assert_eq!(rep.open_streams(), 0);

  // Broken: server pauses first uni stream without closing or resuming -> second stream blocked.
  let mut c_bad = MultiStreamClient::new(&[], &[(u0, &[1]), (u1, &[2])]);
  let mut s_bad = CloseOnFirstStreamServer {
    close_first: false,
    seen: 0,
  };
  assert_eq!(
    StreamSim::run(2, &cfg, &mut c_bad, &mut s_bad)
      .unwrap_err()
      .kind(),
    SimErrorKind::Hang
  );
}

#[test]
fn queued_signals_wait_for_open_stream_credit_pair() {
  struct TwoResetClient {
    actions: VecDeque<StreamAction>,
  }

  impl StreamMachine for TwoResetClient {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, _stream: StreamId, _input: Input<'_>) -> Self::Took {
      Took::ready(0)
    }

    fn output(
      &mut self,
      _now: Instant,
      _stream: StreamId,
      _room: &mut Self::Room<'_>,
    ) -> Self::Left {
      Left::idle(0)
    }

    fn writable_streams(&self, _out: &mut Vec<StreamId>) {}

    fn poll_action(&mut self) -> Option<StreamAction> {
      self.actions.pop_front()
    }

    fn due(&self) -> Option<Instant> {
      None
    }

    fn run(&mut self, _now: Instant) {}

    fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
      Ended::done()
    }
  }

  let s0 = StreamSignal::new(StreamId::client_uni(0), 1);
  let s1 = StreamSignal::new(StreamId::client_uni(1), 2);

  // Right: with max_open_streams = Some(1), second reset waits until first reset delivers.
  let one_cfg = StreamConfig::new()
    .with_delay_range(Duration::ZERO, Duration::ZERO)
    .with_max_open_streams(Some(1));
  let mut c_ok = TwoResetClient {
    actions: VecDeque::from([StreamAction::Reset(s0), StreamAction::Reset(s1)]),
  };
  let mut s_ok = IdleStreamPeer::new();
  StreamSim::run(3, &one_cfg, &mut c_ok, &mut s_ok)
    .expect("second reset waits for open-stream credit");
  assert_eq!(s_ok.resets, vec![s0, s1]);

  // Broken: with max_open_streams = Some(0), waiting resets never gain credit -> Hang.
  let zero_cfg = one_cfg.with_max_open_streams(Some(0));
  let mut c_bad = TwoResetClient {
    actions: VecDeque::from([StreamAction::Reset(s0), StreamAction::Reset(s1)]),
  };
  let mut s_bad = IdleStreamPeer::new();
  assert_eq!(
    StreamSim::run(3, &zero_cfg, &mut c_bad, &mut s_bad)
      .unwrap_err()
      .kind(),
    SimErrorKind::Hang
  );
  assert!(s_bad.resets.is_empty());
}

#[test]
fn report_counts_streams_left_open_without_fin() {
  struct OpenIdleStreamClient {
    close_with_fin: bool,
    sent: bool,
  }

  impl StreamMachine for OpenIdleStreamClient {
    type Instant = Instant;
    type Took = Took;
    type Room<'a> = Room<'a>;
    type Left = Left;
    type End = EndReason;
    type Ended = Ended;

    fn input(&mut self, _now: Instant, _stream: StreamId, _input: Input<'_>) -> Self::Took {
      Took::ready(0)
    }

    fn output(
      &mut self,
      _now: Instant,
      _stream: StreamId,
      room: &mut Self::Room<'_>,
    ) -> Self::Left {
      self.sent = true;
      let n = room.write(&[0x33]);
      if self.close_with_fin {
        Left::closed(n)
      } else {
        Left::idle(n)
      }
    }

    fn writable_streams(&self, out: &mut Vec<StreamId>) {
      if !self.sent {
        out.push(StreamId::client_uni(0));
      }
    }

    fn due(&self) -> Option<Instant> {
      None
    }

    fn run(&mut self, _now: Instant) {}

    fn end(&mut self, _now: Instant, _why: Self::End) -> Self::Ended {
      Ended::done()
    }
  }

  let cfg = StreamConfig::new().with_delay_range(Duration::ZERO, Duration::ZERO);

  // Open without FIN: run succeeds and SimReport records 1 open stream.
  let mut c_open = OpenIdleStreamClient {
    close_with_fin: false,
    sent: false,
  };
  let mut s_open = IdleStreamPeer::new();
  let r_open = StreamSim::run(4, &cfg, &mut c_open, &mut s_open).expect("open stream allowed");
  assert_eq!(r_open.open_streams(), 1);

  // Closed with FIN: run succeeds and SimReport records 0 open streams.
  let mut c_closed = OpenIdleStreamClient {
    close_with_fin: true,
    sent: false,
  };
  let mut s_closed = IdleStreamPeer::new();
  let r_closed =
    StreamSim::run(4, &cfg, &mut c_closed, &mut s_closed).expect("closed stream completes");
  assert_eq!(r_closed.open_streams(), 0);
}
