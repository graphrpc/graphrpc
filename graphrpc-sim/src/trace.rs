//! Deterministic simulation traces, reports, and error types.

use core::fmt;

use crate::{
  EndReason, EndStatus, InputNeed, Instant, OutputNeed, ProgramAction, Side, StreamFin, StreamId,
};

/// Details of a [`TraceKind::Output`] event on a pipe.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct OutputTrace {
  octets: usize,
  need: OutputNeed,
}

impl OutputTrace {
  /// Creates an [`OutputTrace`].
  pub const fn new(octets: usize, need: OutputNeed) -> Self {
    Self { octets, need }
  }

  /// Returns the number of octets written.
  pub const fn octets(self) -> usize {
    self.octets
  }

  /// Returns the reported [`OutputNeed`].
  pub const fn need(self) -> OutputNeed {
    self.need
  }
}

/// Details of a [`TraceKind::Input`] event on a pipe.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct InputTrace {
  offered: usize,
  taken: usize,
  need: InputNeed,
}

impl InputTrace {
  /// Creates an [`InputTrace`].
  pub const fn new(offered: usize, taken: usize, need: InputNeed) -> Self {
    Self {
      offered,
      taken,
      need,
    }
  }

  /// Returns how many octets were offered to `input`.
  pub const fn offered(self) -> usize {
    self.offered
  }

  /// Returns how many octets `input` consumed.
  pub const fn taken(self) -> usize {
    self.taken
  }

  /// Returns the reported [`InputNeed`].
  pub const fn need(self) -> InputNeed {
    self.need
  }
}

/// Details of a [`TraceKind::Program`] step driven from the simulation seed.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct ProgramTrace {
  action: ProgramAction,
}

impl ProgramTrace {
  /// Creates a [`ProgramTrace`].
  pub const fn new(action: ProgramAction) -> Self {
    Self { action }
  }

  /// Returns the [`ProgramAction`] drawn by the simulator.
  pub const fn action(self) -> ProgramAction {
    self.action
  }
}

/// Details of a [`TraceKind::TimeJump`] event.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct TimeJumpTrace {
  from: Instant,
  to: Instant,
}

impl TimeJumpTrace {
  /// Creates a [`TimeJumpTrace`].
  pub const fn new(from: Instant, to: Instant) -> Self {
    Self { from, to }
  }

  /// Returns the timestamp before the jump.
  pub const fn from(self) -> Instant {
    self.from
  }

  /// Returns the timestamp after the jump.
  pub const fn to(self) -> Instant {
    self.to
  }
}

/// Details of a [`TraceKind::ReadPause`] event.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct ReadPauseTrace {
  until: Instant,
}

impl ReadPauseTrace {
  /// Creates a [`ReadPauseTrace`].
  pub const fn new(until: Instant) -> Self {
    Self { until }
  }

  /// Returns the timestamp until which reading is paused.
  pub const fn until(self) -> Instant {
    self.until
  }
}

/// Details of a [`TraceKind::PipeBreak`] event.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct PipeBreakTrace {
  at_octet: u64,
}

impl PipeBreakTrace {
  /// Creates a [`PipeBreakTrace`].
  pub const fn new(at_octet: u64) -> Self {
    Self { at_octet }
  }

  /// Returns the total transmitted octet offset at which the pipe broke.
  pub const fn at_octet(self) -> u64 {
    self.at_octet
  }
}

/// Details of a [`TraceKind::MessageBreak`] event.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct MessageBreakTrace {
  at_message: usize,
}

impl MessageBreakTrace {
  /// Creates a [`MessageBreakTrace`].
  pub const fn new(at_message: usize) -> Self {
    Self { at_message }
  }

  /// Returns the total transmitted message count at which the carrier broke.
  pub const fn at_message(self) -> usize {
    self.at_message
  }
}

/// Details of a [`TraceKind::MessageOutput`] or [`TraceKind::MessageInput`] event.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct MessageTrace {
  octets: usize,
}

impl MessageTrace {
  /// Creates a [`MessageTrace`].
  pub const fn new(octets: usize) -> Self {
    Self { octets }
  }

  /// Returns the length in octets of the message.
  pub const fn octets(self) -> usize {
    self.octets
  }
}

/// Details of a [`TraceKind::End`] event.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct EndTrace {
  reason: EndReason,
  status: EndStatus,
}

impl EndTrace {
  /// Creates an [`EndTrace`].
  pub const fn new(reason: EndReason, status: EndStatus) -> Self {
    Self { reason, status }
  }

  /// Returns the [`EndReason`] passed to `end`.
  pub const fn reason(self) -> EndReason {
    self.reason
  }

  /// Returns the [`EndStatus`] returned by `end`.
  pub const fn status(self) -> EndStatus {
    self.status
  }
}

/// Details of a [`TraceKind::StreamOutput`] event.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct StreamOutputTrace {
  stream: StreamId,
  octets: usize,
  fin: StreamFin,
}

impl StreamOutputTrace {
  /// Creates a [`StreamOutputTrace`].
  pub const fn new(stream: StreamId, octets: usize, fin: StreamFin) -> Self {
    Self {
      stream,
      octets,
      fin,
    }
  }

  /// Returns the stream identifier.
  pub const fn stream(self) -> StreamId {
    self.stream
  }

  /// Returns the number of octets written.
  pub const fn octets(self) -> usize {
    self.octets
  }

  /// Returns whether the stream's send side closed with this write.
  pub const fn fin(self) -> StreamFin {
    self.fin
  }
}

/// Details of a [`TraceKind::StreamInput`] event.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct StreamInputTrace {
  stream: StreamId,
  offered: usize,
  taken: usize,
  fin: StreamFin,
}

impl StreamInputTrace {
  /// Creates a [`StreamInputTrace`].
  pub const fn new(stream: StreamId, offered: usize, taken: usize, fin: StreamFin) -> Self {
    Self {
      stream,
      offered,
      taken,
      fin,
    }
  }

  /// Returns the stream identifier.
  pub const fn stream(self) -> StreamId {
    self.stream
  }

  /// Returns how many octets were offered.
  pub const fn offered(self) -> usize {
    self.offered
  }

  /// Returns how many octets were consumed.
  pub const fn taken(self) -> usize {
    self.taken
  }

  /// Returns whether the stream's peer FIN was delivered with this input.
  pub const fn fin(self) -> StreamFin {
    self.fin
  }
}

/// Stream identifier and numeric code carried by `RESET_STREAM` and `STOP_SENDING`.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct StreamSignal {
  stream: StreamId,
  code: u64,
}

impl StreamSignal {
  /// Creates a [`StreamSignal`] for `stream` with application error `code`.
  pub const fn new(stream: StreamId, code: u64) -> Self {
    Self { stream, code }
  }

  /// Returns the stream identifier.
  pub const fn stream(self) -> StreamId {
    self.stream
  }

  /// Returns the numeric code.
  pub const fn code(self) -> u64 {
    self.code
  }
}

/// Kind of event recorded in a simulation trace.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum TraceKind {
  /// Output pulled from a pipe machine.
  Output(OutputTrace),
  /// Input delivered to a pipe machine.
  Input(InputTrace),
  /// Peer half-close EOF delivered via [`Input::End`](crate::Input::End) while the reverse
  /// direction stays open.
  HalfClose,
  /// Timer or self-scheduled `run` call executed.
  Run,
  /// Seed-drawn program action (`Take`, `Give`, `Stop`, or `Idle`) executed.
  Program(ProgramTrace),
  /// Virtual clock jumped forward to the next scheduled event.
  TimeJump(TimeJumpTrace),
  /// A peer's read side paused until a future virtual timestamp.
  ReadPause(ReadPauseTrace),
  /// The pipe broke at a specific octet offset.
  PipeBreak(PipeBreakTrace),
  /// Carrier end notification delivered to a machine (may repeat while pending).
  End(EndTrace),
  /// Whole message pulled from a message-bordered machine.
  MessageOutput(MessageTrace),
  /// Octets of a message delivered to a message-bordered machine.
  MessageInput(MessageTrace),
  /// Message boundary ([`Input::Border`](crate::Input::Border)) delivered to a message-bordered
  /// machine.
  MessageBorder,
  /// Message-bordered carrier broke after a specific message count.
  MessageBreak(MessageBreakTrace),
  /// Output pulled from a multi-stream machine on one stream.
  StreamOutput(StreamOutputTrace),
  /// Input delivered to a multi-stream machine on one stream.
  StreamInput(StreamInputTrace),
  /// Stream reset (`RESET_STREAM`) delivered to a peer.
  StreamReset(StreamSignal),
  /// Stream stop-sending (`STOP_SENDING`) delivered to a peer.
  StreamStopSending(StreamSignal),
}

/// One recorded step in a deterministic simulation run.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct TraceEvent {
  at: Instant,
  side: Option<Side>,
  kind: TraceKind,
}

impl TraceEvent {
  /// Creates a [`TraceEvent`] attributed to `side` (or `None` for global events such as time
  /// jumps).
  pub const fn new(at: Instant, side: Option<Side>, kind: TraceKind) -> Self {
    Self { at, side, kind }
  }

  /// Returns the virtual timestamp when the event occurred.
  pub const fn at(self) -> Instant {
    self.at
  }

  /// Returns which [`Side`] the event belongs to, if any.
  pub const fn side(self) -> Option<Side> {
    self.side
  }

  /// Returns the [`TraceKind`] of this event.
  pub const fn kind(self) -> TraceKind {
    self.kind
  }
}

/// Classification of a simulation failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum SimErrorKind {
  /// No action or future timer remains while work or octets are still owed.
  Hang,
  /// The simulation reached its configured maximum step count without finishing.
  StepLimitExceeded,
  /// A machine violated the carrier contract (out-of-bounds count, activity after `Done`, or
  /// illegal stream operation).
  InvalidProgress,
  /// A machine's `check` hook reported a broken state invariant.
  InvariantViolated,
  /// Two runs of the same seed produced different traces, marks, or final state digests.
  NonDeterministic,
}

/// Error returned when a simulation hangs, hits its step limit, or observes a machine violation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SimError {
  kind: SimErrorKind,
  seed: u64,
  at: Instant,
  steps: usize,
  detail: Option<String>,
  trace: Vec<TraceEvent>,
}

impl SimError {
  /// Creates a [`SimError`] capturing the failure kind, seed, timestamp, step count, and trace.
  pub fn new(
    kind: SimErrorKind,
    seed: u64,
    at: Instant,
    steps: usize,
    trace: Vec<TraceEvent>,
  ) -> Self {
    Self {
      kind,
      seed,
      at,
      steps,
      detail: None,
      trace,
    }
  }

  /// Creates a [`SimError`] with an explicit diagnostic detail describing what failed.
  pub fn with_detail(
    kind: SimErrorKind,
    seed: u64,
    at: Instant,
    steps: usize,
    detail: impl Into<String>,
    trace: Vec<TraceEvent>,
  ) -> Self {
    Self {
      kind,
      seed,
      at,
      steps,
      detail: Some(detail.into()),
      trace,
    }
  }

  /// Returns the [`SimErrorKind`].
  pub const fn kind(&self) -> SimErrorKind {
    self.kind
  }

  /// Returns the seed of the simulation run that failed.
  pub const fn seed(&self) -> u64 {
    self.seed
  }

  /// Returns the virtual timestamp when the simulation stopped.
  pub const fn at(&self) -> Instant {
    self.at
  }

  /// Returns the number of steps executed before stopping.
  pub const fn steps(&self) -> usize {
    self.steps
  }

  /// Returns the human-readable failure detail, if any.
  pub fn detail(&self) -> Option<&str> {
    self.detail.as_deref()
  }

  /// Returns the recorded trace events up to the failure.
  pub fn trace(&self) -> &[TraceEvent] {
    &self.trace
  }
}

impl fmt::Display for SimError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let reason = match self.kind {
      SimErrorKind::Hang => "simulation hung while progress was still owed",
      SimErrorKind::StepLimitExceeded => "simulation exceeded maximum step count",
      SimErrorKind::InvalidProgress => "machine violated carrier contract",
      SimErrorKind::InvariantViolated => "machine invariant check failed",
      SimErrorKind::NonDeterministic => "simulation produced non-deterministic results",
    };
    match &self.detail {
      Some(detail) => write!(
        f,
        "{reason} ({detail}) for seed {} at {} after {} steps",
        self.seed, self.at, self.steps
      ),
      None => write!(
        f,
        "{reason} for seed {} at {} after {} steps",
        self.seed, self.at, self.steps
      ),
    }
  }
}

impl core::error::Error for SimError {}

const fn combine_digests(client: u64, server: u64) -> u64 {
  let x = client
    .wrapping_mul(0x9e37_79b9_7f4a_7c15)
    .wrapping_add(server.rotate_left(31))
    ^ 0xbf58_476d_1ce4_e5b9;
  let y = (x ^ (x >> 30)).wrapping_mul(0x94d0_49bb_1331_11eb);
  y ^ (y >> 31)
}

/// Summary of a completed simulation run.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SimReport {
  at: Instant,
  steps: usize,
  client_octets: u64,
  server_octets: u64,
  open_streams: usize,
  client_digest: u64,
  server_digest: u64,
  client_marks: u128,
  server_marks: u128,
  trace: Vec<TraceEvent>,
}

impl SimReport {
  /// Creates a [`SimReport`].
  pub fn new(
    at: Instant,
    steps: usize,
    client_octets: u64,
    server_octets: u64,
    trace: Vec<TraceEvent>,
  ) -> Self {
    Self {
      at,
      steps,
      client_octets,
      server_octets,
      open_streams: 0,
      client_digest: 0,
      server_digest: 0,
      client_marks: 0,
      server_marks: 0,
      trace,
    }
  }

  /// Sets how many streams remained open (without an end or reset) when the run completed.
  #[must_use]
  pub const fn with_open_streams(mut self, open_streams: usize) -> Self {
    self.open_streams = open_streams;
    self
  }

  /// Attaches final peer state digests and reached mark bitmasks to this report.
  #[must_use]
  pub const fn with_observations(
    mut self,
    client_digest: u64,
    server_digest: u64,
    client_marks: u128,
    server_marks: u128,
  ) -> Self {
    self.client_digest = client_digest;
    self.server_digest = server_digest;
    self.client_marks = client_marks;
    self.server_marks = server_marks;
    self
  }

  /// Returns the final virtual timestamp of the run.
  pub const fn at(&self) -> Instant {
    self.at
  }

  /// Returns the number of steps executed.
  pub const fn steps(&self) -> usize {
    self.steps
  }

  /// Returns total octets sent by the client side.
  pub const fn client_octets(&self) -> u64 {
    self.client_octets
  }

  /// Returns total octets sent by the server side.
  pub const fn server_octets(&self) -> u64 {
    self.server_octets
  }

  /// Returns how many streams remained open (without a FIN, reset, or reader close) at run end.
  pub const fn open_streams(&self) -> usize {
    self.open_streams
  }

  /// Returns the final 64-bit state digest reported by the client machine.
  pub const fn client_digest(&self) -> u64 {
    self.client_digest
  }

  /// Returns the final 64-bit state digest reported by the server machine.
  pub const fn server_digest(&self) -> u64 {
    self.server_digest
  }

  /// Returns a combined deterministic 64-bit digest over both peer digests.
  pub const fn digest(&self) -> u64 {
    combine_digests(self.client_digest, self.server_digest)
  }

  /// Returns the mark bitmask reported by the client machine.
  pub const fn client_marks(&self) -> u128 {
    self.client_marks
  }

  /// Returns the mark bitmask reported by the server machine.
  pub const fn server_marks(&self) -> u128 {
    self.server_marks
  }

  /// Returns the union of marks reported by both peers (`client_marks | server_marks`).
  pub const fn marks(&self) -> u128 {
    self.client_marks | self.server_marks
  }

  /// Returns the deterministic trace of events recorded during the run.
  pub fn trace(&self) -> &[TraceEvent] {
    &self.trace
  }
}

/// Coverage summary across a multi-seed simulation sweep, reporting which expected marks were
/// never set.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SweepSummary {
  seeds_run: usize,
  marks_seen: u128,
  expected_marks: u128,
}

impl SweepSummary {
  /// Creates a [`SweepSummary`] for `seeds_run` runs observing `marks_seen` against
  /// `expected_marks`.
  pub const fn new(seeds_run: usize, marks_seen: u128, expected_marks: u128) -> Self {
    Self {
      seeds_run,
      marks_seen,
      expected_marks,
    }
  }

  /// Returns how many seeds ran to completion.
  pub const fn seeds_run(&self) -> usize {
    self.seeds_run
  }

  /// Returns the union of all marks observed across every run.
  pub const fn marks_seen(&self) -> u128 {
    self.marks_seen
  }

  /// Returns the bitmask of marks expected to be reached.
  pub const fn expected_marks(&self) -> u128 {
    self.expected_marks
  }

  /// Returns the bitmask of expected marks that were never set (`expected_marks & !marks_seen`).
  pub const fn missing_marks(&self) -> u128 {
    self.expected_marks & !self.marks_seen
  }

  /// Returns `true` if every bit in `expected_marks` was set in at least one run.
  pub const fn all_marks_hit(&self) -> bool {
    self.missing_marks() == 0
  }

  /// Returns the sorted bit positions (`0..128`) of expected marks that were never set.
  pub fn missing_mark_bits(&self) -> Vec<u32> {
    let mut missing = self.missing_marks();
    let mut bits = Vec::new();
    while missing != 0 {
      let bit = missing.trailing_zeros();
      bits.push(bit);
      missing &= missing - 1;
    }
    bits
  }

  /// Returns the names from `mark_names` (indexed by bit position `0..128`) corresponding to
  /// expected marks that were never set.
  pub fn missing_mark_names<'a>(&self, mark_names: &'a [&'a str]) -> Vec<&'a str> {
    self
      .missing_mark_bits()
      .into_iter()
      .filter_map(|bit| mark_names.get(bit as usize).copied())
      .collect()
  }
}

impl fmt::Display for SweepSummary {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let missing = self.missing_mark_bits();
    if missing.is_empty() {
      write!(
        f,
        "ran {} seeds; all expected marks hit ({:#034x})",
        self.seeds_run, self.marks_seen
      )
    } else {
      write!(
        f,
        "ran {} seeds; missing mark bits {:?} (seen {:#034x}, expected {:#034x})",
        self.seeds_run, missing, self.marks_seen, self.expected_marks
      )
    }
  }
}
