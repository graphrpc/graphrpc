//! Frame header wire representation, reading, and writing.

use super::{
  FrameError, Kind, MAX_BODY, MAX_NUMBER_VARINT_LEN, MAX_U32_VARINT_LEN, RawNumber,
  varint::{
    decode_number, decode_u32, encode_number, encode_u32, encoded_len_u32, encoded_len_u64,
  },
};

/// Wire framing form of the carrier.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum Form {
  /// Multiplexed byte pipe (TCP, WebSocket, or one-way QUIC stream): every frame carries a
  /// [`RawNumber`].
  Pipe,
  /// Dedicated per-call stream (two-way QUIC stream or HTTP/1.1 body): frames omit the number.
  Stream,
}

/// Decoded frame header.
///
/// On [`Form::Pipe`], a header carries `kind`, a raw `number` (at most 62 bits), and `length`.
/// On [`Form::Stream`], it carries `kind` and `length` with `number` absent.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct Header {
  kind: Kind,
  number: Option<RawNumber>,
  length: u32,
}

impl Header {
  /// Maximum wire length in octets of a frame header (`1` kind octet + one 62-bit number varint +
  /// one `u32` length varint = 15 octets).
  ///
  /// Every legal constructed [`Header`] (`length <= MAX_BODY`) encodes in at most 13 octets; 15
  /// octets is the full wire bound buffered before [`Header::read`] rejects an over-limit `u32`
  /// length varint.
  pub const MAX_LEN: usize = 1 + MAX_NUMBER_VARINT_LEN + MAX_U32_VARINT_LEN;

  /// Creates a [`Form::Pipe`] header carrying `kind`, raw `number`, and body `length`.
  ///
  /// # Errors
  ///
  /// Returns [`FrameError::TooLong`] if `length > MAX_BODY` (16 KiB).
  pub const fn pipe(kind: Kind, number: RawNumber, length: u32) -> Result<Self, FrameError> {
    if length > MAX_BODY {
      return Err(FrameError::TooLong);
    }

    Ok(Self {
      kind,
      number: Some(number),
      length,
    })
  }

  /// Creates a [`Form::Stream`] header carrying `kind` and body `length`.
  ///
  /// # Errors
  ///
  /// Returns [`FrameError::TooLong`] if `length > MAX_BODY` (16 KiB).
  pub const fn stream(kind: Kind, length: u32) -> Result<Self, FrameError> {
    if length > MAX_BODY {
      return Err(FrameError::TooLong);
    }

    Ok(Self {
      kind,
      number: None,
      length,
    })
  }

  /// Returns the frame [`Kind`].
  pub const fn kind(&self) -> Kind {
    self.kind
  }

  /// Returns the carrier [`Form`] of this header.
  pub const fn form(&self) -> Form {
    if self.number.is_some() {
      Form::Pipe
    } else {
      Form::Stream
    }
  }

  /// Returns the raw wire number on [`Form::Pipe`], or `None` on [`Form::Stream`].
  pub const fn number(&self) -> Option<RawNumber> {
    self.number
  }

  /// Returns the body length in octets declared by this header.
  pub const fn length(&self) -> u32 {
    self.length
  }

  /// Returns the exact number of wire octets [`Header::write`] produces for this header.
  pub const fn encoded_len(&self) -> usize {
    let number_len = match self.number {
      Some(number) => encoded_len_u64(number.get()),
      None => 0,
    };
    1 + number_len + encoded_len_u32(self.length)
  }

  /// Reads one [`Header`] from `input` without reading any body octets or allocating memory.
  ///
  /// Returns `Ok(None)` when `input` does not yet hold a complete header. Returns
  /// `Ok(Some((header, consumed)))` once the header is complete.
  ///
  /// # Errors
  ///
  /// - [`FrameError::InvalidKind`] if the leading kind octet is invalid.
  /// - [`FrameError::VarintOverflow`] or [`FrameError::NonCanonicalVarint`] if `number` or
  ///   `length` is malformed.
  /// - [`FrameError::TooLong`] as soon as `length` exceeds [`MAX_BODY`] (16 KiB), including for
  ///   [`Kind::Unknown`].
  pub fn read(input: &[u8], form: Form) -> Result<Option<(Self, usize)>, FrameError> {
    if input.is_empty() {
      return Ok(None);
    }

    let kind = Kind::from_raw(input[0])?;
    let mut offset = 1;

    let number = match form {
      Form::Pipe => {
        let Some((raw, len)) = decode_number(&input[offset..])? else {
          return Ok(None);
        };
        offset += len;
        Some(raw)
      }
      Form::Stream => None,
    };

    let Some((length, len)) = decode_u32(&input[offset..])? else {
      return Ok(None);
    };
    offset += len;

    if length > MAX_BODY {
      return Err(FrameError::TooLong);
    }

    Ok(Some((
      Self {
        kind,
        number,
        length,
      },
      offset,
    )))
  }

  /// Writes this header into `out` and returns the number of octets written.
  pub fn write(&self, out: &mut [u8; Self::MAX_LEN]) -> usize {
    out[0] = self.kind.to_raw();
    let mut offset = 1;

    if let Some(number) = self.number {
      let mut tmp = [0u8; MAX_NUMBER_VARINT_LEN];
      let len = encode_number(number, &mut tmp);
      out[offset..offset + len].copy_from_slice(&tmp[..len]);
      offset += len;
    }

    let mut tmp = [0u8; MAX_U32_VARINT_LEN];
    let len = encode_u32(self.length, &mut tmp);
    out[offset..offset + len].copy_from_slice(&tmp[..len]);
    offset + len
  }
}
