//! Reassembling item and event pieces over a caller-owned buffer under a size limit with
//! `try_reserve`.
//!
//! [`Pieces`] is used for items and events only, never for blobs (blobs stream as bare octets).

use core::fmt;

use super::FrameError;

/// Error returned by [`Buffer::try_reserve`] when memory allocation or budgeting refuses growth.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct ReserveError;

impl fmt::Display for ReserveError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("buffer reservation refused")
  }
}

impl core::error::Error for ReserveError {}

/// Caller-owned octet buffer used by [`Pieces`] to assemble multi-piece items and events.
pub trait Buffer {
  /// Reserves capacity for at least `additional` more octets.
  ///
  /// # Errors
  ///
  /// Returns [`ReserveError`] if memory cannot be reserved.
  fn try_reserve(&mut self, additional: usize) -> Result<(), ReserveError>;

  /// Appends `bytes` to the end of the buffer.
  fn extend_from_slice(&mut self, bytes: &[u8]);

  /// Returns the current number of buffered octets.
  fn len(&self) -> usize;

  /// Returns `true` if the buffer holds no octets.
  fn is_empty(&self) -> bool {
    self.len() == 0
  }

  /// Returns the buffered octets.
  fn as_slice(&self) -> &[u8];

  /// Clears all buffered octets without necessarily releasing capacity.
  fn clear(&mut self);
}

impl<B: Buffer + ?Sized> Buffer for &mut B {
  fn try_reserve(&mut self, additional: usize) -> Result<(), ReserveError> {
    (**self).try_reserve(additional)
  }

  fn extend_from_slice(&mut self, bytes: &[u8]) {
    (**self).extend_from_slice(bytes);
  }

  fn len(&self) -> usize {
    (**self).len()
  }

  fn as_slice(&self) -> &[u8] {
    (**self).as_slice()
  }

  fn clear(&mut self) {
    (**self).clear();
  }
}

#[cfg(any(feature = "std", feature = "alloc"))]
#[cfg_attr(docsrs, doc(cfg(any(feature = "std", feature = "alloc"))))]
impl Buffer for std::vec::Vec<u8> {
  fn try_reserve(&mut self, additional: usize) -> Result<(), ReserveError> {
    std::vec::Vec::try_reserve(self, additional).map_err(|_| ReserveError)
  }

  fn extend_from_slice(&mut self, bytes: &[u8]) {
    std::vec::Vec::extend_from_slice(self, bytes);
  }

  fn len(&self) -> usize {
    std::vec::Vec::len(self)
  }

  fn as_slice(&self) -> &[u8] {
    std::vec::Vec::as_slice(self)
  }

  fn clear(&mut self) {
    std::vec::Vec::clear(self);
  }
}

/// Whether a piece completes the item or event, or more pieces follow.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum PieceKind {
  /// Non-final piece (`ITEM_PIECE`, `EVENT_PIECE`); more pieces follow.
  More,
  /// Final piece (`ITEM`, `ITEM_LAST`, `EVENT`); this piece completes the item or event.
  Final,
}

/// Completion status returned by [`Pieces::push`].
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum PieceStatus {
  /// More pieces are required before the item or event is whole.
  Incomplete,
  /// The item or event is now whole and ready to read via [`Pieces::as_slice`] or
  /// [`Pieces::into_inner`].
  Complete,
}

/// Assembles the pieces of one item or event over a caller's [`Buffer`], enforcing a byte `limit`
/// and reserving memory fallibly via [`Buffer::try_reserve`].
///
/// Blobs are streamed as bare octets and are never assembled with [`Pieces`].
#[derive(Debug)]
pub struct Pieces<B> {
  buf: B,
  limit: usize,
  complete: bool,
}

impl<B> Pieces<B> {
  /// Returns the maximum assembled item or event length in octets.
  pub const fn limit(&self) -> usize {
    self.limit
  }

  /// Returns `true` once a [`PieceKind::Final`] piece has completed the item or event.
  pub const fn is_complete(&self) -> bool {
    self.complete
  }

  /// Consumes this assembler and returns the underlying caller buffer.
  pub fn into_inner(self) -> B {
    self.buf
  }
}

impl<B: Buffer> Pieces<B> {
  /// Creates a fresh [`Pieces`] assembler over `buf` with a maximum total size of `limit` octets,
  /// clearing any prior contents of `buf`.
  pub fn new(mut buf: B, limit: usize) -> Self {
    buf.clear();
    Self {
      buf,
      limit,
      complete: false,
    }
  }

  /// Appends one `piece` to the item or event.
  ///
  /// An empty [`PieceKind::More`] (`ITEM_PIECE`, `EVENT_PIECE`) is an error. An empty
  /// [`PieceKind::Final`] (`ITEM`, `ITEM_LAST`, `EVENT`) is legal both for a zero-octet message
  /// and as the closing piece of a multi-piece stream.
  ///
  /// Checks emptiness and `limit` before asking `buf` for memory via [`Buffer::try_reserve`].
  ///
  /// # Errors
  ///
  /// - [`FrameError::AlreadyComplete`] if the item was already completed by a prior final piece.
  /// - [`FrameError::EmptyPiece`] if `piece` is empty and `kind` is [`PieceKind::More`].
  /// - [`FrameError::ItemTooLong`] if appending `piece` would exceed [`Pieces::limit`] (the
  ///   connection can continue while the call ends, per [`FrameError::can_continue`]).
  /// - [`FrameError::MemoryRefused`] if [`Buffer::try_reserve`] refuses memory (the connection can
  ///   continue, per [`FrameError::can_continue`]).
  pub fn push(&mut self, piece: &[u8], kind: PieceKind) -> Result<PieceStatus, FrameError> {
    if self.complete {
      return Err(FrameError::AlreadyComplete);
    }

    if piece.is_empty() {
      return match kind {
        PieceKind::More => Err(FrameError::EmptyPiece),
        PieceKind::Final => {
          self.complete = true;
          Ok(PieceStatus::Complete)
        }
      };
    }

    let new_len = self
      .buf
      .len()
      .checked_add(piece.len())
      .ok_or(FrameError::ItemTooLong)?;

    if new_len > self.limit {
      return Err(FrameError::ItemTooLong);
    }

    self
      .buf
      .try_reserve(piece.len())
      .map_err(|_| FrameError::MemoryRefused)?;
    self.buf.extend_from_slice(piece);

    match kind {
      PieceKind::More => Ok(PieceStatus::Incomplete),
      PieceKind::Final => {
        self.complete = true;
        Ok(PieceStatus::Complete)
      }
    }
  }

  /// Returns the octets assembled so far.
  pub fn as_slice(&self) -> &[u8] {
    self.buf.as_slice()
  }

  /// Returns the number of octets assembled so far.
  pub fn len(&self) -> usize {
    self.buf.len()
  }

  /// Returns `true` if no octets have been assembled yet.
  pub fn is_empty(&self) -> bool {
    self.buf.is_empty()
  }

  /// Resets the assembler and clears its underlying buffer so it can assemble a new item or
  /// event.
  pub fn reset(&mut self) {
    self.buf.clear();
    self.complete = false;
  }
}
