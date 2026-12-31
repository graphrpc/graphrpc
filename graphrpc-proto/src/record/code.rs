//! Wire status codes shared by `FAIL`, `STOP`, `AWAY`, and local machine errors.

use core::fmt;

/// Whether a failed call may be retried automatically by the client machine.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum GoesAgain {
  /// Never retried automatically.
  Never,
  /// Retried automatically only when the call had not begun.
  NotBegun,
  /// Retried automatically only under the idempotent/unread rule.
  ByRule,
  /// Retried automatically when not begun, or else under the idempotent/unread rule.
  NotBegunOrByRule,
}

/// Wire status code carried in `FAIL`, `STOP`, and `AWAY`.
///
/// Any 32-bit number is a valid [`Code`]; unknown codes have [`Code::name`] equal to `None` and
/// [`Code::goes_again`] equal to [`GoesAgain::Never`].
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub struct Code(u32);

impl Code {
  /// Orderly completion (`0`).
  pub const DONE: Self = Self(0);

  /// Schema-defined error carried in `Failure::error` (`1`).
  pub const ERROR: Self = Self(1);

  /// Internal handler failure (`2`).
  pub const INTERNAL: Self = Self(2);

  /// Unknown method or unavailable on this door (`3`).
  pub const UNKNOWN_METHOD: Self = Self(3);

  /// Unknown field in a selection (`4`).
  pub const UNKNOWN_FIELD: Self = Self(4);

  /// Unknown argument member, enum value, or union branch (`5`).
  pub const UNKNOWN_ARGUMENT: Self = Self(5);

  /// Malformed request or answer payload (`6`).
  pub const MALFORMED: Self = Self(6);

  /// Unknown mandatory word below tag 64 (`7`).
  pub const UNKNOWN_WORD: Self = Self(7);

  /// Missing or expired authentication (`8`).
  pub const UNAUTHENTICATED: Self = Self(8);

  /// Missing right for the call or field (`9`).
  pub const NO_RIGHT: Self = Self(9);

  /// Target resource not found (`10`).
  pub const NOT_FOUND: Self = Self(10);

  /// Server temporarily has no capacity (`11`).
  pub const BUSY: Self = Self(11);

  /// Rate limit exceeded (`12`).
  pub const RATE: Self = Self(12);

  /// Memory refused after the call began (`13`).
  pub const EXHAUSTED: Self = Self(13);

  /// Exceeded a negotiated `HELLO` limit (`14`).
  pub const TOO_LONG: Self = Self(14);

  /// Deadline or handshake timeout elapsed (`15`).
  pub const TIME: Self = Self(15);

  /// Underlying source or connection cut (`16`).
  pub const CUT: Self = Self(16);

  /// Peer failed to grant room in time or fell behind on a topic (`17`).
  pub const SLOW: Self = Self(17);

  /// Peer is draining (`18`).
  pub const AWAY: Self = Self(18);

  /// Chain step hole refers to a missing value (`19`).
  pub const HOLE: Self = Self(19);

  /// Content changed concurrently (`20`).
  pub const CHANGED: Self = Self(20);

  /// Requested range exceeds content length (`21`).
  pub const RANGE: Self = Self(21);

  /// Wire protocol rule broken (`32`).
  pub const PROTOCOL: Self = Self(32);

  /// Wire version unsupported (`33`).
  pub const VERSION: Self = Self(33);

  /// Requested flavor unavailable (`34`).
  pub const FLAVOR: Self = Self(34);

  /// Too many useless frames sent (`35`).
  pub const FLOOD: Self = Self(35);

  /// Connection remained silent for too long (`36`).
  pub const SILENT: Self = Self(36);

  /// Creates a [`Code`] from any raw 32-bit wire value.
  pub const fn from_raw(raw: u32) -> Self {
    Self(raw)
  }

  /// Returns the underlying 32-bit wire number.
  pub const fn raw(self) -> u32 {
    self.0
  }

  /// Returns the canonical constant name for known codes, or `None` for unknown codes.
  pub const fn name(self) -> Option<&'static str> {
    match self.0 {
      0 => Some("DONE"),
      1 => Some("ERROR"),
      2 => Some("INTERNAL"),
      3 => Some("UNKNOWN_METHOD"),
      4 => Some("UNKNOWN_FIELD"),
      5 => Some("UNKNOWN_ARGUMENT"),
      6 => Some("MALFORMED"),
      7 => Some("UNKNOWN_WORD"),
      8 => Some("UNAUTHENTICATED"),
      9 => Some("NO_RIGHT"),
      10 => Some("NOT_FOUND"),
      11 => Some("BUSY"),
      12 => Some("RATE"),
      13 => Some("EXHAUSTED"),
      14 => Some("TOO_LONG"),
      15 => Some("TIME"),
      16 => Some("CUT"),
      17 => Some("SLOW"),
      18 => Some("AWAY"),
      19 => Some("HOLE"),
      20 => Some("CHANGED"),
      21 => Some("RANGE"),
      32 => Some("PROTOCOL"),
      33 => Some("VERSION"),
      34 => Some("FLAVOR"),
      35 => Some("FLOOD"),
      36 => Some("SILENT"),
      _ => None,
    }
  }

  /// Returns the automatic retry policy for this code.
  pub const fn goes_again(self) -> GoesAgain {
    match self.0 {
      11 | 12 => GoesAgain::NotBegun,
      13 | 16 => GoesAgain::ByRule,
      18 => GoesAgain::NotBegunOrByRule,
      _ => GoesAgain::Never,
    }
  }
}

impl fmt::Display for Code {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self.name() {
      Some(name) => f.write_str(name),
      None => write!(f, "{}", self.0),
    }
  }
}
