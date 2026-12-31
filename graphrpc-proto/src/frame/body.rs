//! Readers and writers for plain-number, fixed-size, and raw-record frame bodies (`STOP`, `ROOM`,
//! `TOPIC`, `END`, `PING`, `PONG`, and `AWAY`).
//!
//! `BLOB_PIECE` and `BLOB_LAST` carry bare octets; `HELLO`, `OPEN`, and `FAIL` carry record
//! bodies decoded at the record layer.

use core::num::NonZeroU32;

use super::{
  Form, FrameError, MAX_NUMBER_VARINT_LEN, MAX_U32_VARINT_LEN, Number, TOPIC_ATTACH, TOPIC_DETACH,
  TOPIC_LOST, Topic,
  varint::{
    decode_number, decode_u32, encode_number, encode_u32, encoded_len_u32, encoded_len_u64,
  },
};

/// Body of a `PING` frame (eight opaque octets echoed back in [`Pong`]).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct Ping {
  payload: [u8; Self::LEN],
}

impl Ping {
  /// Exact wire length of a `PING` body in octets.
  pub const LEN: usize = 8;

  /// Creates a [`Ping`] body carrying `payload`.
  pub const fn new(payload: [u8; Self::LEN]) -> Self {
    Self { payload }
  }

  /// Returns the eight payload octets.
  pub const fn payload(&self) -> [u8; Self::LEN] {
    self.payload
  }

  /// Turns this [`Ping`] into the matching [`Pong`] echoing the same octets.
  pub const fn into_pong(self) -> Pong {
    Pong::new(self.payload)
  }

  /// Reads a [`Ping`] body from `body`.
  ///
  /// # Errors
  ///
  /// Returns [`FrameError::InvalidBody`] if `body.len() != 8`.
  pub fn read(body: &[u8]) -> Result<Self, FrameError> {
    let payload: [u8; Self::LEN] = body.try_into().map_err(|_| FrameError::InvalidBody)?;
    Ok(Self { payload })
  }

  /// Writes this [`Ping`] body into `out` and returns the number of octets written (`8`).
  pub const fn write(&self, out: &mut [u8; Self::LEN]) -> usize {
    *out = self.payload;
    Self::LEN
  }
}

/// Body of a `PONG` frame (eight opaque octets echoed from [`Ping`]).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct Pong {
  payload: [u8; Self::LEN],
}

impl Pong {
  /// Exact wire length of a `PONG` body in octets.
  pub const LEN: usize = 8;

  /// Creates a [`Pong`] body carrying `payload`.
  pub const fn new(payload: [u8; Self::LEN]) -> Self {
    Self { payload }
  }

  /// Returns the eight payload octets.
  pub const fn payload(&self) -> [u8; Self::LEN] {
    self.payload
  }

  /// Reads a [`Pong`] body from `body`.
  ///
  /// # Errors
  ///
  /// Returns [`FrameError::InvalidBody`] if `body.len() != 8`.
  pub fn read(body: &[u8]) -> Result<Self, FrameError> {
    let payload: [u8; Self::LEN] = body.try_into().map_err(|_| FrameError::InvalidBody)?;
    Ok(Self { payload })
  }

  /// Writes this [`Pong`] body into `out` and returns the number of octets written (`8`).
  pub const fn write(&self, out: &mut [u8; Self::LEN]) -> usize {
    *out = self.payload;
    Self::LEN
  }
}

/// Body of a `STOP` frame (a single `u32` stop code varint).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct Stop {
  code: u32,
}

impl Stop {
  /// Maximum encoded wire length of a `STOP` body in octets.
  pub const MAX_LEN: usize = MAX_U32_VARINT_LEN;

  /// Creates a [`Stop`] body with numeric `code`.
  pub const fn new(code: u32) -> Self {
    Self { code }
  }

  /// Returns the stop code.
  pub const fn code(&self) -> u32 {
    self.code
  }

  /// Reads a [`Stop`] body from `body`.
  ///
  /// # Errors
  ///
  /// Returns [`FrameError::VarintOverflow`], [`FrameError::NonCanonicalVarint`], or
  /// [`FrameError::InvalidBody`] if the body is truncated or contains trailing octets.
  pub const fn read(body: &[u8]) -> Result<Self, FrameError> {
    let (code, consumed) = match decode_u32(body) {
      Ok(Some(pair)) => pair,
      Ok(None) => return Err(FrameError::InvalidBody),
      Err(err) => return Err(err),
    };

    if consumed != body.len() {
      return Err(FrameError::InvalidBody);
    }

    Ok(Self { code })
  }

  /// Writes this [`Stop`] body into `out` and returns the number of octets written.
  pub const fn write(&self, out: &mut [u8; Self::MAX_LEN]) -> usize {
    encode_u32(self.code, out)
  }
}

/// Body of a `ROOM` frame (a non-zero octet grant in `1..=4_294_967_295`, encoded as a `u32`
/// varint).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct Room {
  octets: NonZeroU32,
}

impl Room {
  /// Maximum encoded wire length of a `ROOM` body in octets.
  pub const MAX_LEN: usize = MAX_U32_VARINT_LEN;

  /// Creates a [`Room`] body granting `octets` additional room.
  pub const fn new(octets: NonZeroU32) -> Self {
    Self { octets }
  }

  /// Creates a [`Room`] body from a raw `u32`, refusing `0`.
  ///
  /// # Errors
  ///
  /// Returns [`FrameError::InvalidBody`] if `octets == 0`.
  pub const fn try_new(octets: u32) -> Result<Self, FrameError> {
    match NonZeroU32::new(octets) {
      Some(octets) => Ok(Self { octets }),
      None => Err(FrameError::InvalidBody),
    }
  }

  /// Returns the non-zero octet grant.
  pub const fn octets(&self) -> NonZeroU32 {
    self.octets
  }

  /// Reads a [`Room`] body from `body`, refusing `0` and trailing octets.
  ///
  /// # Errors
  ///
  /// Returns [`FrameError::VarintOverflow`], [`FrameError::NonCanonicalVarint`], or
  /// [`FrameError::InvalidBody`] if `octets == 0`, the body is truncated, or trailing octets
  /// remain.
  pub const fn read(body: &[u8]) -> Result<Self, FrameError> {
    let (raw, consumed) = match decode_u32(body) {
      Ok(Some(pair)) => pair,
      Ok(None) => return Err(FrameError::InvalidBody),
      Err(err) => return Err(err),
    };

    if consumed != body.len() {
      return Err(FrameError::InvalidBody);
    }

    Self::try_new(raw)
  }

  /// Writes this [`Room`] body into `out` and returns the number of octets written.
  pub const fn write(&self, out: &mut [u8; Self::MAX_LEN]) -> usize {
    encode_u32(self.octets.get(), out)
  }
}

/// Body of an `END` frame.
///
/// Written with zero octets ([`End::EMPTY`]); when read, any body octets are handed over as raw
/// record octets to be parsed by the record layer.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Hash)]
pub struct End<'a> {
  records: &'a [u8],
}

impl End<'static> {
  /// Wire body written for an `END` frame (zero octets).
  pub const EMPTY: [u8; 0] = [];

  /// Returns an empty [`End`] body.
  pub const fn empty() -> Self {
    Self { records: &[] }
  }

  /// Writes an empty `END` body (zero octets) and returns `0`.
  pub const fn write_empty(out: &mut [u8; 0]) -> usize {
    let _ = out;
    0
  }
}

impl<'a> End<'a> {
  /// Wraps the raw octets of a received `END` body without interpreting records.
  pub const fn read(body: &'a [u8]) -> Self {
    Self { records: body }
  }

  /// Returns the raw record octets carried by this `END` body.
  pub const fn records(&self) -> &'a [u8] {
    self.records
  }
}

/// Payload of [`TopicBody::Lost`]: the call [`Number`] and the non-zero count of lost events.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct TopicLost {
  call: Number,
  count: NonZeroU32,
}

impl TopicLost {
  /// Creates a [`TopicLost`] reporting `count` lost events for `call`.
  pub const fn new(call: Number, count: NonZeroU32) -> Self {
    Self { call, count }
  }

  /// Creates a [`TopicLost`] from a raw `u32` count, refusing `0`.
  ///
  /// # Errors
  ///
  /// Returns [`FrameError::InvalidBody`] if `count == 0`.
  pub const fn try_new(call: Number, count: u32) -> Result<Self, FrameError> {
    match NonZeroU32::new(count) {
      Some(count) => Ok(Self { call, count }),
      None => Err(FrameError::InvalidBody),
    }
  }

  /// Returns the call [`Number`] that lost events.
  pub const fn call(&self) -> Number {
    self.call
  }

  /// Returns the non-zero count of lost events.
  pub const fn count(&self) -> NonZeroU32 {
    self.count
  }
}

/// Plain-number body of a `TOPIC` frame.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum TopicBody {
  /// Pipe form (`1`, call): the call begins hearing this topic from here on.
  Attach(Number),
  /// Pipe form (`2`, call): the call stops hearing this topic from here on.
  Detach(Number),
  /// Pipe form (`3`, call, count): the call lost a non-zero number of events on this topic.
  Lost(TopicLost),
  /// Stream form (`1`, topic): the call on this stream begins hearing `topic` from here on.
  Stream(Topic),
}

const fn max_usize(a: usize, b: usize) -> usize {
  if a > b { a } else { b }
}

impl TopicBody {
  /// Maximum encoded wire length of a `TOPIC` body in octets.
  pub const MAX_LEN: usize = max_usize(
    max_usize(
      encoded_len_u32(TOPIC_ATTACH) + MAX_NUMBER_VARINT_LEN,
      encoded_len_u32(TOPIC_DETACH) + MAX_NUMBER_VARINT_LEN,
    ),
    encoded_len_u32(TOPIC_LOST) + MAX_NUMBER_VARINT_LEN + MAX_U32_VARINT_LEN,
  );

  /// Returns the carrier [`Form`] for which this `TOPIC` body is valid.
  pub const fn form(&self) -> Form {
    match self {
      Self::Attach(_) | Self::Detach(_) | Self::Lost(_) => Form::Pipe,
      Self::Stream(_) => Form::Stream,
    }
  }

  /// Reads a `TOPIC` body from `body` according to the carrier `form`, refusing unknown tags,
  /// zero lost counts, and trailing octets.
  ///
  /// # Errors
  ///
  /// Returns [`FrameError::VarintOverflow`], [`FrameError::NonCanonicalVarint`], or
  /// [`FrameError::InvalidBody`] if the body is truncated, uses an invalid leading tag or zero
  /// lost count, or has trailing octets.
  pub fn read(body: &[u8], form: Form) -> Result<Self, FrameError> {
    let Some((tag, tag_len)) = decode_u32(body)? else {
      return Err(FrameError::InvalidBody);
    };
    let rest = &body[tag_len..];

    match form {
      Form::Stream => {
        if tag != TOPIC_ATTACH {
          return Err(FrameError::InvalidBody);
        }

        let Some((topic, num_len)) = decode_number(rest)? else {
          return Err(FrameError::InvalidBody);
        };

        if num_len != rest.len() {
          return Err(FrameError::InvalidBody);
        }

        Ok(Self::Stream(Topic::from_raw(topic)))
      }
      Form::Pipe => match tag {
        TOPIC_ATTACH => {
          let Some((call, num_len)) = decode_number(rest)? else {
            return Err(FrameError::InvalidBody);
          };

          if num_len != rest.len() {
            return Err(FrameError::InvalidBody);
          }

          Ok(Self::Attach(Number::from_raw(call)))
        }
        TOPIC_DETACH => {
          let Some((call, num_len)) = decode_number(rest)? else {
            return Err(FrameError::InvalidBody);
          };

          if num_len != rest.len() {
            return Err(FrameError::InvalidBody);
          }

          Ok(Self::Detach(Number::from_raw(call)))
        }
        TOPIC_LOST => {
          let Some((call, num_len)) = decode_number(rest)? else {
            return Err(FrameError::InvalidBody);
          };

          let after_call = &rest[num_len..];
          let Some((count, count_len)) = decode_u32(after_call)? else {
            return Err(FrameError::InvalidBody);
          };

          if count_len != after_call.len() {
            return Err(FrameError::InvalidBody);
          }

          let lost = TopicLost::try_new(Number::from_raw(call), count)?;
          Ok(Self::Lost(lost))
        }
        _ => Err(FrameError::InvalidBody),
      },
    }
  }

  /// Writes this `TOPIC` body into `out` and returns the number of octets written.
  pub fn write(&self, out: &mut [u8; Self::MAX_LEN]) -> usize {
    let mut tag_tmp = [0u8; MAX_U32_VARINT_LEN];
    let mut num_tmp = [0u8; MAX_NUMBER_VARINT_LEN];

    let (tag, raw_num, extra_count) = match *self {
      Self::Attach(call) => (TOPIC_ATTACH, call.raw(), None),
      Self::Detach(call) => (TOPIC_DETACH, call.raw(), None),
      Self::Lost(lost) => (TOPIC_LOST, lost.call().raw(), Some(lost.count().get())),
      Self::Stream(topic) => (TOPIC_ATTACH, topic.raw(), None),
    };

    let tag_len = encode_u32(tag, &mut tag_tmp);
    out[..tag_len].copy_from_slice(&tag_tmp[..tag_len]);

    let num_len = encode_number(raw_num, &mut num_tmp);
    out[tag_len..tag_len + num_len].copy_from_slice(&num_tmp[..num_len]);
    let mut offset = tag_len + num_len;

    if let Some(count) = extra_count {
      let mut count_tmp = [0u8; MAX_U32_VARINT_LEN];
      let count_len = encode_u32(count, &mut count_tmp);
      out[offset..offset + count_len].copy_from_slice(&count_tmp[..count_len]);
      offset += count_len;
    }

    offset
  }
}

/// Maximum wire length of the two leading numbers (`highest` and `code`) in an `AWAY` body.
const AWAY_PREFIX_MAX_LEN: usize = MAX_NUMBER_VARINT_LEN + MAX_U32_VARINT_LEN;

/// Body of an `AWAY` frame: the highest call [`Number`] accepted, a `u32` reason code, and
/// trailing raw record octets handed over as-is.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct Away<'a> {
  highest: Number,
  code: u32,
  records: &'a [u8],
}

impl Away<'static> {
  /// Creates an [`Away`] body with no trailing record octets.
  pub const fn new(highest: Number, code: u32) -> Self {
    Self {
      highest,
      code,
      records: &[],
    }
  }
}

impl<'a> Away<'a> {
  /// Maximum encoded wire length of the two leading numbers (`highest` and `code`) in octets.
  pub const PREFIX_MAX_LEN: usize = AWAY_PREFIX_MAX_LEN;

  /// Creates an [`Away`] body carrying `highest`, `code`, and trailing `records` octets.
  pub const fn with_records(highest: Number, code: u32, records: &'a [u8]) -> Self {
    Self {
      highest,
      code,
      records,
    }
  }

  /// Returns the highest call number taken before draining (`0` if none).
  pub const fn highest(&self) -> Number {
    self.highest
  }

  /// Returns the reason code.
  pub const fn code(&self) -> u32 {
    self.code
  }

  /// Returns the trailing record octets following `highest` and `code`.
  pub const fn records(&self) -> &'a [u8] {
    self.records
  }

  /// Returns the exact encoded wire length in octets (prefix numbers plus trailing records).
  pub const fn encoded_len(&self) -> usize {
    encoded_len_u64(self.highest.get()) + encoded_len_u32(self.code) + self.records.len()
  }

  /// Reads an [`Away`] body from `body`, preserving any trailing octets as [`Away::records`].
  ///
  /// # Errors
  ///
  /// Returns [`FrameError::VarintOverflow`], [`FrameError::NonCanonicalVarint`], or
  /// [`FrameError::InvalidBody`] if either leading varint is missing or truncated.
  pub fn read(body: &'a [u8]) -> Result<Self, FrameError> {
    let Some((highest, first_len)) = decode_number(body)? else {
      return Err(FrameError::InvalidBody);
    };

    let rest = &body[first_len..];
    let Some((code, second_len)) = decode_u32(rest)? else {
      return Err(FrameError::InvalidBody);
    };

    Ok(Self {
      highest: Number::from_raw(highest),
      code,
      records: &rest[second_len..],
    })
  }

  /// Writes only the two leading numbers (`highest` and `code`) into `out` and returns the number
  /// of octets written.
  pub fn write_prefix(&self, out: &mut [u8; AWAY_PREFIX_MAX_LEN]) -> usize {
    let mut num_tmp = [0u8; MAX_NUMBER_VARINT_LEN];
    let first_len = encode_number(self.highest.raw(), &mut num_tmp);
    out[..first_len].copy_from_slice(&num_tmp[..first_len]);

    let mut code_tmp = [0u8; MAX_U32_VARINT_LEN];
    let second_len = encode_u32(self.code, &mut code_tmp);
    out[first_len..first_len + second_len].copy_from_slice(&code_tmp[..second_len]);
    first_len + second_len
  }

  /// Writes the two leading numbers followed by [`Away::records`] into `out`, returning the total
  /// octets written.
  ///
  /// Leaves `out` unchanged on error.
  ///
  /// # Errors
  ///
  /// Returns [`FrameError::InvalidBody`] if `out.len() < self.encoded_len()`.
  pub fn write(&self, out: &mut [u8]) -> Result<usize, FrameError> {
    let total = self.encoded_len();
    if out.len() < total {
      return Err(FrameError::InvalidBody);
    }

    let mut prefix = [0u8; AWAY_PREFIX_MAX_LEN];
    let prefix_len = self.write_prefix(&mut prefix);
    out[..prefix_len].copy_from_slice(&prefix[..prefix_len]);
    out[prefix_len..total].copy_from_slice(self.records);
    Ok(total)
  }
}
