//! Five-call sans-I/O loop guest trait, input events, seeded program steps, and default outcome
//! types.

use crate::Instant;

/// Which peer in a two-machine simulation performed an event.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub enum Side {
  /// The initiating peer.
  Client,
  /// The responding peer.
  Server,
}

/// Incoming carrier event offered to [`Machine::input`] and [`StreamMachine::input`](crate::StreamMachine::input).
///
/// The end of the peer's outgoing octets is delivered as [`Input::End`], not through
/// [`Machine::end`].
#[derive(Debug)]
pub enum Input<'a> {
  /// Non-empty incoming octets from the peer.
  Octets(&'a mut [u8]),
  /// Message boundary on a message-bordered carrier (such as WebSocket).
  Border,
  /// Peer cleanly ended its sending direction (half-close EOF or stream FIN).
  End,
}

/// Input readiness reported by a machine after receiving an [`Input`] event.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum InputNeed {
  /// The machine can accept more incoming events.
  Ready,
  /// The machine is backpressured ("not yet") and wants input paused until state advances.
  Paused,
  /// The machine will accept no further incoming events.
  Closed,
}

/// Output readiness reported by a machine after writing outgoing octets.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum OutputNeed {
  /// More outgoing octets are ready to be pulled immediately.
  More,
  /// No more outgoing octets are ready until input, timers, or program steps arrive.
  Idle,
  /// This peer has finished writing in its outgoing direction (half-close / FIN).
  Closed,
}

/// Carrier-level reason passed to [`Machine::end`] and
/// [`StreamMachine::end`](crate::StreamMachine::end).
///
/// Peer half-close is delivered via [`Input::End`], never as an [`EndReason`].
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum EndReason {
  /// Both directions of the carrier ended cleanly (orderly close).
  Orderly,
  /// The carrier broke before clean completion.
  Broken,
  /// The local loop asked the machine to shut down.
  Shutdown,
}

/// Completion state returned by [`Machine::end`].
///
/// When [`EndStatus::Pending`] is returned, the simulator may call `end` again after further
/// `run`, `program_step`, or timer progress until [`EndStatus::Done`] is reported.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum EndStatus {
  /// The machine is completely finished and may be dropped.
  Done,
  /// The machine still has pending work (such as running handlers) before finishing.
  Pending,
}

/// Program-level step drawn from the simulation seed alongside transport I/O and timers.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum ProgramAction {
  /// Take an available item or event from the machine.
  Take,
  /// Give an item or open new work into the machine.
  Give,
  /// Stop or cancel in-flight work.
  Stop,
  /// Do nothing for a while (modeling a slow or stalled program).
  Idle,
}

/// Default result of [`Machine::input`], reporting consumed octets and input readiness.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct Took {
  taken: usize,
  need: InputNeed,
}

impl Took {
  /// Reports `taken` octets consumed while remaining [`InputNeed::Ready`].
  pub const fn ready(taken: usize) -> Self {
    Self {
      taken,
      need: InputNeed::Ready,
    }
  }

  /// Reports `taken` octets consumed and pauses input ([`InputNeed::Paused`]).
  pub const fn paused(taken: usize) -> Self {
    Self {
      taken,
      need: InputNeed::Paused,
    }
  }

  /// Reports `taken` octets consumed and closes further input ([`InputNeed::Closed`]).
  pub const fn closed(taken: usize) -> Self {
    Self {
      taken,
      need: InputNeed::Closed,
    }
  }

  /// Creates a [`Took`] with an explicit `taken` count and [`InputNeed`].
  pub const fn new(taken: usize, need: InputNeed) -> Self {
    Self { taken, need }
  }

  /// Returns how many octets were consumed from the offered slice.
  pub const fn taken(self) -> usize {
    self.taken
  }

  /// Returns the machine's input readiness after this call.
  pub const fn need(self) -> InputNeed {
    self.need
  }
}

/// Default output buffer slice passed to [`Machine::output`].
#[derive(Debug)]
pub struct Room<'a> {
  buf: &'a mut [u8],
  written: usize,
}

impl<'a> Room<'a> {
  /// Wraps `buf` as an empty output room.
  pub fn new(buf: &'a mut [u8]) -> Self {
    Self { buf, written: 0 }
  }
}

impl Room<'_> {
  /// Copies as many octets from `src` as fit in the remaining room and returns the count copied.
  pub fn write(&mut self, src: &[u8]) -> usize {
    let n = src.len().min(self.remaining());
    self.buf[self.written..self.written + n].copy_from_slice(&src[..n]);
    self.written += n;
    n
  }

  /// Returns the unwritten tail slice of this room for in-place encoding.
  pub fn spare_mut(&mut self) -> &mut [u8] {
    &mut self.buf[self.written..]
  }

  /// Advances the written cursor by `count` octets after writing into [`Room::spare_mut`].
  ///
  /// # Panics
  ///
  /// Panics if `count > self.remaining()`.
  pub fn advance(&mut self, count: usize) {
    assert!(count <= self.remaining(), "advance exceeds room capacity");
    self.written += count;
  }

  /// Returns the octets written into this room so far.
  pub fn written(&self) -> &[u8] {
    &self.buf[..self.written]
  }

  /// Returns the number of octets written so far.
  pub const fn written_len(&self) -> usize {
    self.written
  }

  /// Returns the number of unwritten octets still available.
  pub const fn remaining(&self) -> usize {
    self.buf.len() - self.written
  }

  /// Returns the total octet capacity of this room.
  pub const fn capacity(&self) -> usize {
    self.buf.len()
  }
}

impl<'a> From<&'a mut [u8]> for Room<'a> {
  fn from(buf: &'a mut [u8]) -> Self {
    Self::new(buf)
  }
}

/// Default result of [`Machine::output`], reporting written octets and output readiness.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct Left {
  written: usize,
  need: OutputNeed,
}

impl Left {
  /// Reports `written` octets produced with more output immediately ready ([`OutputNeed::More`]).
  pub const fn more(written: usize) -> Self {
    Self {
      written,
      need: OutputNeed::More,
    }
  }

  /// Reports `written` octets produced and no further output ready yet ([`OutputNeed::Idle`]).
  pub const fn idle(written: usize) -> Self {
    Self {
      written,
      need: OutputNeed::Idle,
    }
  }

  /// Reports `written` octets produced followed by a clean outgoing close ([`OutputNeed::Closed`]).
  pub const fn closed(written: usize) -> Self {
    Self {
      written,
      need: OutputNeed::Closed,
    }
  }

  /// Creates a [`Left`] with an explicit `written` count and [`OutputNeed`].
  pub const fn new(written: usize, need: OutputNeed) -> Self {
    Self { written, need }
  }

  /// Returns how many octets were written into the output room.
  pub const fn written(self) -> usize {
    self.written
  }

  /// Returns the machine's output readiness after this call.
  pub const fn need(self) -> OutputNeed {
    self.need
  }
}

/// Default result of [`Machine::end`], saying whether the machine has finished.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct Ended {
  status: EndStatus,
}

impl Ended {
  /// The machine is completely finished.
  pub const fn done() -> Self {
    Self {
      status: EndStatus::Done,
    }
  }

  /// The machine still has work to complete before finishing; `end` may be asked again.
  pub const fn pending() -> Self {
    Self {
      status: EndStatus::Pending,
    }
  }

  /// Creates an [`Ended`] value from an [`EndStatus`].
  pub const fn new(status: EndStatus) -> Self {
    Self { status }
  }

  /// Returns the [`EndStatus`].
  pub const fn status(self) -> EndStatus {
    self.status
  }

  /// Returns `true` if the machine has finished ([`EndStatus::Done`]).
  pub const fn is_done(self) -> bool {
    matches!(self.status, EndStatus::Done)
  }
}

/// Five-call sans-I/O loop trait driven by [`PipeSim`](crate::PipeSim) and
/// [`MessageSim`](crate::MessageSim).
///
/// The five loop calls are [`input`](Self::input), [`output`](Self::output), [`due`](Self::due),
/// [`run`](Self::run), and [`end`](Self::end). Each call's carrier types (including virtual time)
/// are associated types so both production protocol machines and tiny test machines fit directly.
pub trait Machine {
  /// Logical timestamp type used by this machine.
  type Instant: Copy + From<Instant> + Into<Instant>;

  /// Return type of [`Machine::input`], convertible to [`Took`].
  type Took: Into<Took>;

  /// Output room view passed to [`Machine::output`].
  type Room<'a>: From<&'a mut [u8]>;

  /// Return type of [`Machine::output`], convertible to [`Left`].
  type Left: Into<Left>;

  /// End reason passed to [`Machine::end`], convertible from [`EndReason`].
  type End: From<EndReason>;

  /// Return type of [`Machine::end`], convertible to [`Ended`].
  type Ended: Into<Ended>;

  /// Delivers incoming octets, a message border, or peer end at virtual time `now`.
  fn input(&mut self, now: Self::Instant, input: Input<'_>) -> Self::Took;

  /// Pulls outgoing octets into `room` at virtual time `now`.
  fn output(&mut self, now: Self::Instant, room: &mut Self::Room<'_>) -> Self::Left;

  /// Returns the next virtual time at which [`Machine::run`] should be called, if any.
  fn due(&self) -> Option<Self::Instant>;

  /// Runs time-driven or self-scheduled progress at virtual time `now`.
  fn run(&mut self, now: Self::Instant);

  /// Notifies the machine that the carrier has ended; may be asked again while returning
  /// [`EndStatus::Pending`].
  fn end(&mut self, now: Self::Instant, why: Self::End) -> Self::Ended;

  /// Returns `true` if the surrounding program currently has actions to drive via
  /// [`Machine::program_step`].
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

  /// Checks internal state invariants after each simulation step.
  ///
  /// Returning `Err` stops the simulation immediately with
  /// [`SimErrorKind::InvariantViolated`](crate::SimErrorKind::InvariantViolated), reporting the
  /// seed, step number, side, and diagnostic message.
  ///
  /// # Errors
  ///
  /// Returns an error string describing the broken invariant.
  fn check(&self) -> Result<(), String> {
    Ok(())
  }

  /// Returns a deterministic 64-bit digest of the machine's state (independent of pointer width
  /// and hash randomization) for cross-run comparison.
  fn digest(&self) -> u64 {
    0
  }

  /// Returns a bitmask of rare execution paths ("marks") reached by this machine during the run.
  fn marks(&self) -> u128 {
    0
  }
}
