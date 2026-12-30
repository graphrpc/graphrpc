//! Canonical unsigned LEB128 encoding and decoding with minimal-length enforcement.

use super::{FrameError, MAX_NUMBER_VARINT_LEN, MAX_U32_VARINT_LEN, NUMBER_BITS, RawNumber};

/// Returns the canonical LEB128 encoded length in octets of `value`.
pub const fn encoded_len_u64(mut value: u64) -> usize {
  let mut len = 1;
  while value >= 0x80 {
    value >>= 7;
    len += 1;
  }
  len
}

/// Returns the canonical LEB128 encoded length in octets of `value`.
pub const fn encoded_len_u32(value: u32) -> usize {
  encoded_len_u64(value as u64)
}

/// Encodes `value` as canonical unsigned LEB128 into `out`, returning octets written (`1..=5`).
pub const fn encode_u32(value: u32, out: &mut [u8; MAX_U32_VARINT_LEN]) -> usize {
  let mut v = value;
  let mut len = 0;

  loop {
    let byte = (v & 0x7f) as u8;
    v >>= 7;

    if v == 0 {
      out[len] = byte;
      return len + 1;
    }

    out[len] = byte | 0x80;
    len += 1;
  }
}

/// Encodes a [`RawNumber`] as canonical unsigned LEB128 into `out`, returning octets written.
pub const fn encode_number(number: RawNumber, out: &mut [u8; MAX_NUMBER_VARINT_LEN]) -> usize {
  let mut v = number.get();
  let mut len = 0;

  loop {
    let byte = (v & 0x7f) as u8;
    v >>= 7;

    if v == 0 {
      out[len] = byte;
      return len + 1;
    }

    out[len] = byte | 0x80;
    len += 1;
  }
}

/// Decodes a canonical unsigned LEB128 value bounded to `max_bits` (`1..=64`).
///
/// Rejects any non-minimal spelling (trailing zero group such as `80 00`) with
/// [`FrameError::NonCanonicalVarint`] and any value exceeding `max_bits` bits with
/// [`FrameError::VarintOverflow`]. Returns `Ok(None)` when more octets are needed.
pub const fn decode_bits(input: &[u8], max_bits: u32) -> Result<Option<(u64, usize)>, FrameError> {
  let max_bytes = (max_bits as usize).div_ceil(7);
  let last_bits = max_bits - ((max_bytes - 1) as u32) * 7;
  let max_last_byte = ((1u16 << last_bits) - 1) as u8;

  let mut value: u64 = 0;
  let mut shift: u32 = 0;
  let mut idx: usize = 0;

  while idx < input.len() {
    let byte = input[idx];
    let low = (byte & 0x7f) as u64;

    if idx == max_bytes - 1 {
      if byte > max_last_byte {
        return Err(FrameError::VarintOverflow);
      }

      if idx > 0 && byte == 0 {
        return Err(FrameError::NonCanonicalVarint);
      }

      value |= low << shift;
      return Ok(Some((value, max_bytes)));
    }

    if (byte & 0x80) == 0 {
      if idx > 0 && byte == 0 {
        return Err(FrameError::NonCanonicalVarint);
      }

      value |= low << shift;
      return Ok(Some((value, idx + 1)));
    }

    value |= low << shift;
    shift += 7;
    idx += 1;
  }

  Ok(None)
}

/// Decodes a canonical unsigned LEB128 `u32` from `input`.
pub const fn decode_u32(input: &[u8]) -> Result<Option<(u32, usize)>, FrameError> {
  match decode_bits(input, 32) {
    Ok(Some((value, len))) => Ok(Some((value as u32, len))),
    Ok(None) => Ok(None),
    Err(err) => Err(err),
  }
}

/// Decodes a canonical unsigned LEB128 [`RawNumber`] (bounded to [`NUMBER_BITS`] bits) from
/// `input`.
pub const fn decode_number(input: &[u8]) -> Result<Option<(RawNumber, usize)>, FrameError> {
  match decode_bits(input, NUMBER_BITS) {
    Ok(Some((value, len))) => match RawNumber::new(value) {
      Ok(number) => Ok(Some((number, len))),
      Err(err) => Err(err),
    },
    Ok(None) => Ok(None),
    Err(err) => Err(err),
  }
}
