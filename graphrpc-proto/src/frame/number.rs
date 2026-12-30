//! Call, push, and blob numbers with monotonic per-side tracking, plus topic identifiers.

use core::fmt;

use super::{FrameError, MAX_NUMBER, RawNumber};

/// Which side of a connection opens a call, push, or blob.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum Side {
  /// The client side, which opens even non-zero numbers (`2, 4, 6, ...`).
  Client,
  /// The server side, which opens odd numbers (`1, 3, 5, ...`).
  Server,
}

/// Wire number for a call, push, or blob, bounded to [`RawNumber::BITS`] bits.
///
/// `0` addresses the connection itself. Non-zero even numbers are opened by the client, and odd
/// numbers are opened by the server. Blobs draw from the same per-side counter as calls and
/// pushes.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub struct Number {
  raw: RawNumber,
}

impl Number {
  /// Wire number `0`, addressing the connection itself.
  pub const CONNECTION: Self = Self {
    raw: RawNumber::ZERO,
  };

  /// Creates a [`Number`] from a validated [`RawNumber`].
  pub const fn from_raw(raw: RawNumber) -> Self {
    Self { raw }
  }

  /// Creates a [`Number`] from a `u64` if it fits within [`RawNumber::BITS`] bits.
  ///
  /// # Errors
  ///
  /// Returns [`FrameError::VarintOverflow`] if `raw > MAX_NUMBER`.
  pub const fn new(raw: u64) -> Result<Self, FrameError> {
    match RawNumber::new(raw) {
      Ok(raw) => Ok(Self { raw }),
      Err(err) => Err(err),
    }
  }

  /// Returns the underlying [`RawNumber`].
  pub const fn raw(self) -> RawNumber {
    self.raw
  }

  /// Returns the raw `u64` wire value.
  pub const fn get(self) -> u64 {
    self.raw.get()
  }

  /// Returns `true` if this number addresses the connection (`0`).
  pub const fn is_connection(self) -> bool {
    self.raw.get() == 0
  }

  /// Returns which side opened this number, or `None` for [`Number::CONNECTION`].
  pub const fn opener(self) -> Option<Side> {
    let raw = self.raw.get();
    if raw == 0 {
      None
    } else if (raw & 1) == 0 {
      Some(Side::Client)
    } else {
      Some(Side::Server)
    }
  }

  /// Returns `true` if this is a client-opened number (non-zero and even).
  pub const fn is_client(self) -> bool {
    let raw = self.raw.get();
    raw != 0 && (raw & 1) == 0
  }

  /// Returns `true` if this is a server-opened number (odd).
  pub const fn is_server(self) -> bool {
    (self.raw.get() & 1) == 1
  }
}

impl fmt::Display for Number {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    self.raw.fmt(f)
  }
}

/// Wire topic identifier carried by `EVENT`, `EVENT_PIECE`, and `TOPIC` frames, bounded to
/// [`RawNumber::BITS`] bits.
///
/// Unlike [`Number`], topic identifiers have neither side parity nor monotonic order; `0` is a
/// valid topic identifier.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub struct Topic {
  raw: RawNumber,
}

impl Topic {
  /// Topic identifier `0`.
  pub const ZERO: Self = Self {
    raw: RawNumber::ZERO,
  };

  /// Maximum valid topic identifier (`2^NUMBER_BITS - 1`).
  pub const MAX: Self = Self {
    raw: RawNumber::MAX,
  };

  /// Creates a [`Topic`] from a validated [`RawNumber`].
  pub const fn from_raw(raw: RawNumber) -> Self {
    Self { raw }
  }

  /// Creates a [`Topic`] from a `u64` if it fits within [`RawNumber::BITS`] bits.
  ///
  /// # Errors
  ///
  /// Returns [`FrameError::VarintOverflow`] if `raw > MAX_NUMBER`.
  pub const fn new(raw: u64) -> Result<Self, FrameError> {
    match RawNumber::new(raw) {
      Ok(raw) => Ok(Self { raw }),
      Err(err) => Err(err),
    }
  }

  /// Returns the underlying [`RawNumber`].
  pub const fn raw(self) -> RawNumber {
    self.raw
  }

  /// Returns the raw `u64` wire value.
  pub const fn get(self) -> u64 {
    self.raw.get()
  }
}

impl fmt::Display for Topic {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    self.raw.fmt(f)
  }
}

/// Position of a call or blob number relative to the highest number seen for its side.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum NumberOrder {
  /// Strictly greater than the highest number seen so far (a new call, push, or blob).
  AboveHighest,
  /// Less than or equal to the highest number seen so far (open or already over).
  NotAboveHighest,
}

/// Tracks the highest call, push, or blob number used by one [`Side`].
///
/// Numbers for a side only grow, though they may jump. A number strictly above the highest is new;
/// a number not above the highest is either currently open or already over, which the caller
/// distinguishes using its active table. Blobs share this counter with calls and pushes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Numbers {
  side: Side,
  highest: Option<Number>,
}

impl Numbers {
  /// Creates a tracker for `side` with no numbers opened yet.
  pub const fn new(side: Side) -> Self {
    Self {
      side,
      highest: None,
    }
  }

  /// Returns the [`Side`] whose numbers this tracker follows.
  pub const fn side(&self) -> Side {
    self.side
  }

  /// Returns the highest number accepted or allocated so far, if any.
  pub const fn highest(&self) -> Option<Number> {
    self.highest
  }

  /// Returns the highest number seen so far, or [`Number::CONNECTION`] (`0`) if none.
  pub const fn highest_or_zero(&self) -> Number {
    match self.highest {
      Some(number) => number,
      None => Number::CONNECTION,
    }
  }

  /// Classifies `number` relative to the highest number seen for this side without mutating state.
  ///
  /// # Errors
  ///
  /// Returns [`FrameError::InvalidNumber`] if `number` is [`Number::CONNECTION`] or belongs to the
  /// opposite side.
  pub const fn check(&self, number: Number) -> Result<NumberOrder, FrameError> {
    if !self.matches_side(number) {
      return Err(FrameError::InvalidNumber);
    }

    match self.highest {
      Some(highest) if number.get() <= highest.get() => Ok(NumberOrder::NotAboveHighest),
      _ => Ok(NumberOrder::AboveHighest),
    }
  }

  /// Accepts a newly opened call, push, or blob number from this side, advancing the highest
  /// number seen.
  ///
  /// The new number may jump ahead by any positive even increment.
  ///
  /// # Errors
  ///
  /// - [`FrameError::InvalidNumber`] if `number` is `0` or belongs to the opposite side.
  /// - [`FrameError::NumberNotGrowing`] if `number` is not strictly greater than the highest
  ///   number already seen.
  pub const fn accept(&mut self, number: Number) -> Result<(), FrameError> {
    if !self.matches_side(number) {
      return Err(FrameError::InvalidNumber);
    }

    if let Some(highest) = self.highest
      && number.get() <= highest.get()
    {
      return Err(FrameError::NumberNotGrowing);
    }

    self.highest = Some(number);
    Ok(())
  }

  /// Allocates and returns the next sequential call, push, or blob number for this side.
  ///
  /// # Errors
  ///
  /// Returns [`FrameError::NumberExhausted`] once no larger number within [`RawNumber::BITS`] bits
  /// of this side's parity exists.
  pub const fn next_number(&mut self) -> Result<Number, FrameError> {
    let next_raw = match self.highest {
      None => match self.side {
        Side::Client => 2,
        Side::Server => 1,
      },
      Some(highest) => match highest.get().checked_add(2) {
        Some(value) if value <= MAX_NUMBER => value,
        _ => return Err(FrameError::NumberExhausted),
      },
    };

    let Ok(number) = Number::new(next_raw) else {
      return Err(FrameError::NumberExhausted);
    };
    self.highest = Some(number);
    Ok(number)
  }

  const fn matches_side(&self, number: Number) -> bool {
    match number.opener() {
      Some(Side::Client) => matches!(self.side, Side::Client),
      Some(Side::Server) => matches!(self.side, Side::Server),
      None => false,
    }
  }
}
