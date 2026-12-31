//! Frame decoding, encoding, and assembly errors.

use core::fmt;

/// Error produced while reading, writing, or assembling frames.
///
/// Every variant is textless and [`Copy`]. Use [`FrameError::can_continue`] to check whether the
/// connection may keep running after this error.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum FrameError {
  /// The leading octets of a bare pipe do not match the protocol preface.
  InvalidPreface,
  /// A frame kind octet is `0`, a known kind with the ignorable bit set, or an unknown kind
  /// without the ignorable bit set.
  InvalidKind,
  /// An unsigned LEB128 varint exceeds the width of its field.
  VarintOverflow,
  /// An unsigned LEB128 varint was not encoded in the minimum number of octets.
  NonCanonicalVarint,
  /// A wire frame header declares a body longer than [`MAX_BODY`](super::MAX_BODY) (16 KiB).
  TooLong,
  /// An assembled item or event exceeds the [`Pieces`](super::Pieces) size limit.
  ItemTooLong,
  /// A call number is `0` where a call or blob number is required, or has the wrong side parity.
  InvalidNumber,
  /// A new call or blob number is not strictly greater than the highest previously seen for that
  /// side.
  NumberNotGrowing,
  /// The call and blob number space for a side has been exhausted.
  NumberExhausted,
  /// A frame body has an invalid length, value, or trailing octets, or the destination slice is
  /// too short.
  InvalidBody,
  /// A WebSocket message exceeds the 32 KiB limit or cannot fit a frame.
  MessageTooLong,
  /// A frame header or body crosses a WebSocket message boundary.
  FrameCrossesMessage,
  /// An empty non-final piece was supplied to [`Pieces`](super::Pieces).
  EmptyPiece,
  /// A piece was supplied to [`Pieces`](super::Pieces) after the item was already complete.
  AlreadyComplete,
  /// Memory reservation was refused while assembling pieces.
  MemoryRefused,
}

impl FrameError {
  /// All variants of [`FrameError`].
  #[cfg(test)]
  pub(crate) const ALL: [Self; 15] = [
    Self::InvalidPreface,
    Self::InvalidKind,
    Self::VarintOverflow,
    Self::NonCanonicalVarint,
    Self::TooLong,
    Self::ItemTooLong,
    Self::InvalidNumber,
    Self::NumberNotGrowing,
    Self::NumberExhausted,
    Self::InvalidBody,
    Self::MessageTooLong,
    Self::FrameCrossesMessage,
    Self::EmptyPiece,
    Self::AlreadyComplete,
    Self::MemoryRefused,
  ];

  /// Returns `true` if the connection can continue after this error.
  ///
  /// Only [`FrameError::ItemTooLong`] and [`FrameError::MemoryRefused`] allow the connection to
  /// continue (the individual call ends while the connection stays up). Every other error ends
  /// the connection.
  pub const fn can_continue(self) -> bool {
    matches!(self, Self::ItemTooLong | Self::MemoryRefused)
  }
}

impl fmt::Display for FrameError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let text = match self {
      Self::InvalidPreface => "invalid pipe preface",
      Self::InvalidKind => "invalid frame kind",
      Self::VarintOverflow => "varint exceeds field width",
      Self::NonCanonicalVarint => "non-canonical varint encoding",
      Self::TooLong => "frame body exceeds 16 KiB wire limit",
      Self::ItemTooLong => "assembled item exceeds limit",
      Self::InvalidNumber => "invalid call number",
      Self::NumberNotGrowing => "call number does not grow",
      Self::NumberExhausted => "call numbers exhausted",
      Self::InvalidBody => "invalid frame body",
      Self::MessageTooLong => "message exceeds 32 KiB limit",
      Self::FrameCrossesMessage => "frame crosses message boundary",
      Self::EmptyPiece => "empty item piece",
      Self::AlreadyComplete => "piece received after item completed",
      Self::MemoryRefused => "memory reservation refused",
    };
    f.write_str(text)
  }
}

impl core::error::Error for FrameError {}
