//! Shared carrier invariants enforced across [`PipeSim`](crate::PipeSim),
//! [`MessageSim`](crate::MessageSim), and [`StreamSim`](crate::StreamSim).
//!
//! Structural rules shared across all three carriers:
//!
//! 1. **Nothing owed on either side ([`owed_reason`]):** a run succeeds only when every
//!    outstanding carrier obligation (in-flight or ready octets, pending borders or EOFs, paused
//!    receivers, streams or signals held back by open limits, undelivered resets/stops, or
//!    unfinished `end` calls) and every peer obligation (`is_owed`) has been discharged.
//! 2. **Every call invalidates prior holds ([`PeerHold::on_machine_call`]):** a peer's "idle",
//!    "paused", and short-offer marks hold only until the next call into that machine that can
//!    change its state.
//! 3. **Done means done ([`reject_post_done_output`]):** once a peer returns
//!    [`EndStatus::Done`](crate::EndStatus::Done), the loop asks it nothing further (`due`,
//!    `can_program_step`, `poll_action`, `input`, `run`, `program_step`, `end`); once, at the end
//!    of a run, the harness probes whether `output` still produces anything and fails with
//!    [`SimErrorKind::InvalidProgress`] if so.
//! 4. **Bounded buffers and full-range delays ([`alloc_scratch`], [`random_duration`]):** buffer
//!    capacities are clamped/checked without panicking and delay sampling covers the full
//!    [`Duration`] range without `u64` nanosecond truncation.

use core::time::Duration;

use crate::{
  Left, OutputNeed, ProgramAction, Rng, Side, SimError, SimErrorKind, SimReport, TraceEvent,
};

/// Maximum scratch buffer size allocated by a simulator (16 MiB).
///
/// Larger user-configured chunk, message, or write-room limits are clamped to this ceiling so
/// configuration values such as `usize::MAX` cannot panic with capacity overflow before step 0.
pub(crate) const MAX_SCRATCH_LEN: usize = 16 * 1024 * 1024;

/// Clamps a configured scratch buffer size into `1..=MAX_SCRATCH_LEN` and allocates it with
/// fallible reservation so extreme configurations never panic.
pub(crate) fn alloc_scratch(requested: usize) -> Result<Vec<u8>, &'static str> {
  let len = requested.clamp(1, MAX_SCRATCH_LEN);
  let mut buf = Vec::new();
  buf
    .try_reserve_exact(len)
    .map_err(|_| "failed to allocate simulator scratch buffer")?;
  buf.resize(len, 0);
  Ok(buf)
}

/// Snapshot of remaining carrier and peer obligations checked before any run may return `Ok`.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Obligations {
  pub client_owed: bool,
  pub server_owed: bool,
  pub client_end_done: bool,
  pub server_end_done: bool,
  pub client_end_pending: bool,
  pub server_end_pending: bool,
  pub client_paused: bool,
  pub server_paused: bool,
  pub octets_in_flight: bool,
  pub octets_ready: bool,
  pub border_pending: bool,
  pub eof_pending: bool,
  pub blocked_streams: bool,
  pub signals_pending: bool,
}

/// Rule 1: returns `Some(reason)` if any peer or carrier obligation remains, or `None` when a run
/// is genuinely clean and may succeed.
pub(crate) fn owed_reason(o: &Obligations) -> Option<&'static str> {
  if o.octets_in_flight {
    return Some("octets remain in flight");
  }
  if o.octets_ready {
    return Some("ready octets were not taken by the receiver");
  }
  if o.border_pending {
    return Some("a message border was not delivered");
  }
  if o.eof_pending {
    return Some("peer end (EOF/FIN) was not delivered");
  }
  if o.signals_pending {
    return Some("a stream reset or stop-sending signal was not delivered");
  }
  if o.blocked_streams {
    return Some("an offered stream remained blocked by stream limits or windows");
  }
  if o.client_paused {
    return Some("client paused input and never resumed");
  }
  if o.server_paused {
    return Some("server paused input and never resumed");
  }
  if o.client_end_pending {
    return Some("client end() remained pending");
  }
  if o.server_end_pending {
    return Some("server end() remained pending");
  }
  if !o.client_end_done {
    return Some("client never completed end()");
  }
  if !o.server_end_done {
    return Some("server never completed end()");
  }
  if o.client_owed {
    return Some("client still owes work");
  }
  if o.server_owed {
    return Some("server still owes work");
  }
  None
}

/// Per-peer hold state ("idle", "paused", short-offer threshold, and `end()` retry readiness)
/// shared across carriers so every call into a machine clears prior holds through one function.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct PeerHold {
  pub output_idle: bool,
  pub input_paused: bool,
  pub min_offer_needed: usize,
  pub need_more: bool,
  pub end_retry_ready: bool,
}

impl PeerHold {
  /// Clears prior "idle", "paused", and short-offer holds whenever a call enters the machine, and
  /// marks a pending `end()` eligible for retry.
  pub(crate) fn on_machine_call(&mut self, end_pending: bool) {
    self.output_idle = false;
    self.input_paused = false;
    self.min_offer_needed = 0;
    self.need_more = false;
    if end_pending {
      self.end_retry_ready = true;
    }
  }
}

/// Checks the single end-of-run output probe for a peer that already returned `EndStatus::Done`.
///
/// Any produced octets or [`OutputNeed::More`] (on pipe/message carriers), or any advertised
/// writable stream (on multi-stream carriers), fails with [`SimErrorKind::InvalidProgress`].
pub(crate) fn reject_post_done_output(
  side: Side,
  still_producing: bool,
  seed: u64,
  at: crate::Instant,
  steps: usize,
  trace: &[TraceEvent],
) -> Result<(), SimError> {
  if !still_producing {
    return Ok(());
  }

  let who = match side {
    Side::Client => "client",
    Side::Server => "server",
  };
  Err(SimError::with_detail(
    SimErrorKind::InvalidProgress,
    seed,
    at,
    steps,
    format!("{who} still produced output after returning Done"),
    trace.to_vec(),
  ))
}

/// Returns `true` if a [`Left`] result from the end-of-run `output` probe still produces work.
pub(crate) const fn left_still_produces(left: Left) -> bool {
  left.written() > 0 || matches!(left.need(), OutputNeed::More)
}

/// Runs both peers' `check` hooks after a step, stopping immediately with seed and step on any
/// broken invariant.
pub(crate) fn check_machines(
  client_check: Result<(), String>,
  server_check: Result<(), String>,
  seed: u64,
  at: crate::Instant,
  steps: usize,
  trace: &[TraceEvent],
) -> Result<(), SimError> {
  if let Err(msg) = client_check {
    return Err(SimError::with_detail(
      SimErrorKind::InvariantViolated,
      seed,
      at,
      steps,
      format!("client invariant failed: {msg}"),
      trace.to_vec(),
    ));
  }
  if let Err(msg) = server_check {
    return Err(SimError::with_detail(
      SimErrorKind::InvariantViolated,
      seed,
      at,
      steps,
      format!("server invariant failed: {msg}"),
      trace.to_vec(),
    ));
  }
  Ok(())
}

/// Compares two completed runs of the same `seed` for identical state digests, marks, and traces.
pub(crate) fn compare_runs(
  seed: u64,
  first: SimReport,
  second: SimReport,
) -> Result<SimReport, SimError> {
  if first.client_digest() != second.client_digest()
    || first.server_digest() != second.server_digest()
  {
    return Err(SimError::with_detail(
      SimErrorKind::NonDeterministic,
      seed,
      first.at(),
      first.steps(),
      format!(
        "state digest mismatch: run 1=({:#018x}, {:#018x}), run 2=({:#018x}, {:#018x})",
        first.client_digest(),
        first.server_digest(),
        second.client_digest(),
        second.server_digest(),
      ),
      first.trace().to_vec(),
    ));
  }
  if first.marks() != second.marks() {
    return Err(SimError::with_detail(
      SimErrorKind::NonDeterministic,
      seed,
      first.at(),
      first.steps(),
      format!(
        "marks mismatch: run 1={:#034x}, run 2={:#034x}",
        first.marks(),
        second.marks(),
      ),
      first.trace().to_vec(),
    ));
  }
  if first.trace() != second.trace() {
    return Err(SimError::with_detail(
      SimErrorKind::NonDeterministic,
      seed,
      first.at(),
      first.steps(),
      "trace mismatch between repeated runs of the same seed",
      first.trace().to_vec(),
    ));
  }
  Ok(first)
}

/// Draws one of the four seed-driven program steps uniformly.
pub(crate) fn draw_program_action(rng: &mut Rng) -> ProgramAction {
  match rng.next_u64() % 4 {
    0 => ProgramAction::Take,
    1 => ProgramAction::Give,
    2 => ProgramAction::Stop,
    _ => ProgramAction::Idle,
  }
}

/// Converts a nanosecond count in `u128` into a [`Duration`], saturating at [`Duration::MAX`].
pub(crate) fn duration_from_nanos_u128(nanos: u128) -> Duration {
  let secs = nanos / 1_000_000_000;
  let subsec_nanos = (nanos % 1_000_000_000) as u32;
  match u64::try_from(secs) {
    Ok(s) => Duration::new(s, subsec_nanos),
    Err(_) => Duration::MAX,
  }
}

/// Samples a deterministic [`Duration`] uniformly in the inclusive range `min..=max` without
/// `u64` nanosecond truncation (supports arbitrary `Duration` values up to `Duration::MAX`).
pub(crate) fn random_duration(rng: &mut Rng, min: Duration, max: Duration) -> Duration {
  if max <= min {
    return min;
  }

  let min_ns = min.as_nanos();
  let max_ns = max.as_nanos();
  let span = max_ns - min_ns;
  let offset = random_u128_inclusive(rng, span);
  duration_from_nanos_u128(min_ns + offset)
}

fn random_u128_inclusive(rng: &mut Rng, span: u128) -> u128 {
  let hi = u128::from(rng.next_u64());
  let lo = u128::from(rng.next_u64());
  let raw = (hi << 64) | lo;
  if span == u128::MAX {
    raw
  } else {
    raw % (span + 1)
  }
}
