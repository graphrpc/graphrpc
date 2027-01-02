//! Independent reference model for `graphrpc-proto`'s `frame` and `record` codecs, written
//! strictly from the wire design specification and public API documentation.
//!
//! No production code is modified; the model encodes and decodes independently so differential
//! tests and fuzz targets can check exact wire-octet equality, value equality, refusal agreement,
//! streaming chunk invariance, and memory-budget adherence.

#![allow(dead_code)]

use core::num::NonZeroU32;
use graphrpc_proto::frame::{
  Away, Form, FrameError, Header, KIND_AWAY, KIND_BLOB_LAST, KIND_BLOB_PIECE, KIND_END, KIND_EVENT,
  KIND_EVENT_PIECE, KIND_FAIL, KIND_HELLO, KIND_ITEM, KIND_ITEM_LAST, KIND_ITEM_PIECE, KIND_MASK,
  KIND_OPEN, KIND_PING, KIND_PONG, KIND_ROOM, KIND_STOP, KIND_TOPIC, Kind, MAX_BODY,
  MAX_MESSAGE_LEN, MAX_NUMBER, MAY_PASS_OVER_BIT, Number, PIPE_PREFACE, Ping, Pong, RawNumber,
  Room, Side, Stop, TOPIC_ATTACH, TOPIC_DETACH, TOPIC_LOST, Topic, TopicBody, TopicLost,
  UnknownKind,
};
use graphrpc_proto::record::{
  AwayWords, BlobPlace, Code, Failure, Head, Hello, Hole, List, Method, Path, RecordError, Root,
  Step, What,
};

// ---------------------------------------------------------------------------
// Deterministic PRNG (xorshift64*) for seeded tests
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct Rng(u64);

impl Rng {
  pub const fn new(seed: u64) -> Self {
    Self(if seed == 0 {
      0x9e37_79b9_7f4a_7c15
    } else {
      seed
    })
  }

  pub fn next_u64(&mut self) -> u64 {
    let mut x = self.0;
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    self.0 = x;
    x.wrapping_mul(0x2545_f491_4f6c_dd1d)
  }

  pub fn next_u32(&mut self) -> u32 {
    (self.next_u64() >> 32) as u32
  }

  pub fn next_u8(&mut self) -> u8 {
    (self.next_u64() >> 56) as u8
  }

  pub fn gen_bool(&mut self) -> bool {
    self.next_u64() & 1 == 1
  }

  pub fn gen_range(&mut self, upper: usize) -> usize {
    if upper <= 1 {
      return 0;
    }
    (self.next_u64() as usize) % upper
  }

  pub fn gen_u32_interesting(&mut self) -> u32 {
    match self.gen_range(12) {
      0 => 0,
      1 => 1,
      2 => 127,
      3 => 128,
      4 => 16_383,
      5 => 16_384,
      6 => 65_535,
      7 => 65_536,
      8 => (1 << 21) - 1,
      9 => (1 << 28) - 1,
      10 => u32::MAX,
      _ => self.next_u32(),
    }
  }

  pub fn gen_u64_interesting(&mut self, bits: u32) -> u64 {
    let max = if bits == 64 {
      u64::MAX
    } else {
      (1u64 << bits) - 1
    };
    let v = match self.gen_range(12) {
      0 => 0,
      1 => 1,
      2 => 2,
      3 => 127,
      4 => 128,
      5 => 16_383,
      6 => 16_384,
      7 => u32::MAX as u64,
      8 => (1u64 << 42) - 1,
      9 => (1u64 << 56) - 1,
      10 => max,
      _ => self.next_u64() & max,
    };
    v.min(max)
  }

  pub fn gen_bytes(&mut self, max_len: usize) -> Vec<u8> {
    let len = self.gen_range(max_len + 1);
    let mut out = Vec::with_capacity(len);
    for _ in 0..len {
      out.push(self.next_u8());
    }
    out
  }
}

// ---------------------------------------------------------------------------
// Reference varint codec (Section 5.1: canonical minimal LEB128, width check)
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VarintErr {
  Eof,
  Overflow,
  NonCanonical,
}

pub fn encode_varint(mut value: u64, out: &mut Vec<u8>) {
  loop {
    let mut byte = (value & 0x7f) as u8;
    value >>= 7;
    if value != 0 {
      byte |= 0x80;
      out.push(byte);
    } else {
      out.push(byte);
      break;
    }
  }
}

pub fn decode_varint(input: &[u8], bits: u32) -> Result<(u64, usize), VarintErr> {
  debug_assert!((1..=64).contains(&bits));
  let max_val = if bits == 64 {
    u64::MAX
  } else {
    (1u64 << bits) - 1
  };
  let mut value: u64 = 0;
  let mut shift: u32 = 0;
  for (idx, &byte) in input.iter().enumerate() {
    let low = (byte & 0x7f) as u64;
    if shift >= 64 {
      return Err(VarintErr::Overflow);
    }
    let shifted = match low.checked_shl(shift) {
      Some(v) => v,
      None => return Err(VarintErr::Overflow),
    };
    // Ensure no bits of `low` were shifted out above bit 63.
    if (shifted >> shift) != low {
      return Err(VarintErr::Overflow);
    }
    value |= shifted;
    if value > max_val {
      return Err(VarintErr::Overflow);
    }
    if (byte & 0x80) == 0 {
      // Minimal spelling: a multi-octet varint cannot terminate with a 0x00 octet.
      if idx > 0 && byte == 0 {
        return Err(VarintErr::NonCanonical);
      }
      return Ok((value, idx + 1));
    }
    shift += 7;
    // Once shift reaches or exceeds `bits`, any further octet either overflows `bits` (if non-zero)
    // or is a non-canonical trailing zero, and the encoded varint already exceeds the width's max
    // octet count (5 for 32-bit, 9 for 62-bit, 10 for 64-bit).
    if shift >= bits {
      return Err(VarintErr::Overflow);
    }
  }
  Err(VarintErr::Eof)
}

// ---------------------------------------------------------------------------
// Reference Frame Model (Sections 5.1, 5.2, 5.5, 5.13)
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ModelKind {
  Hello,
  Open,
  ItemPiece,
  Item,
  ItemLast,
  End,
  Fail,
  Stop,
  Room,
  EventPiece,
  Event,
  Topic,
  BlobPiece,
  BlobLast,
  Ping,
  Pong,
  Away,
  Unknown(u8),
}

impl ModelKind {
  pub fn from_raw(raw: u8) -> Result<Self, FrameError> {
    let low = raw & KIND_MASK;
    let pass_over = (raw & MAY_PASS_OVER_BIT) != 0;
    if low == 0 {
      return Err(FrameError::InvalidKind);
    }
    let known = match low {
      KIND_HELLO => Some(Self::Hello),
      KIND_OPEN => Some(Self::Open),
      KIND_ITEM_PIECE => Some(Self::ItemPiece),
      KIND_ITEM => Some(Self::Item),
      KIND_ITEM_LAST => Some(Self::ItemLast),
      KIND_END => Some(Self::End),
      KIND_FAIL => Some(Self::Fail),
      KIND_STOP => Some(Self::Stop),
      KIND_ROOM => Some(Self::Room),
      KIND_EVENT_PIECE => Some(Self::EventPiece),
      KIND_EVENT => Some(Self::Event),
      KIND_TOPIC => Some(Self::Topic),
      KIND_BLOB_PIECE => Some(Self::BlobPiece),
      KIND_BLOB_LAST => Some(Self::BlobLast),
      KIND_PING => Some(Self::Ping),
      KIND_PONG => Some(Self::Pong),
      KIND_AWAY => Some(Self::Away),
      _ => None,
    };
    match (known, pass_over) {
      (Some(k), false) => Ok(k),
      (Some(_), true) => Err(FrameError::InvalidKind),
      (None, true) => Ok(Self::Unknown(raw)),
      (None, false) => Err(FrameError::InvalidKind),
    }
  }

  pub fn to_raw(self) -> u8 {
    match self {
      Self::Hello => KIND_HELLO,
      Self::Open => KIND_OPEN,
      Self::ItemPiece => KIND_ITEM_PIECE,
      Self::Item => KIND_ITEM,
      Self::ItemLast => KIND_ITEM_LAST,
      Self::End => KIND_END,
      Self::Fail => KIND_FAIL,
      Self::Stop => KIND_STOP,
      Self::Room => KIND_ROOM,
      Self::EventPiece => KIND_EVENT_PIECE,
      Self::Event => KIND_EVENT,
      Self::Topic => KIND_TOPIC,
      Self::BlobPiece => KIND_BLOB_PIECE,
      Self::BlobLast => KIND_BLOB_LAST,
      Self::Ping => KIND_PING,
      Self::Pong => KIND_PONG,
      Self::Away => KIND_AWAY,
      Self::Unknown(raw) => raw,
    }
  }

  pub fn to_proto(self) -> Kind {
    match self {
      Self::Hello => Kind::Hello,
      Self::Open => Kind::Open,
      Self::ItemPiece => Kind::ItemPiece,
      Self::Item => Kind::Item,
      Self::ItemLast => Kind::ItemLast,
      Self::End => Kind::End,
      Self::Fail => Kind::Fail,
      Self::Stop => Kind::Stop,
      Self::Room => Kind::Room,
      Self::EventPiece => Kind::EventPiece,
      Self::Event => Kind::Event,
      Self::Topic => Kind::Topic,
      Self::BlobPiece => Kind::BlobPiece,
      Self::BlobLast => Kind::BlobLast,
      Self::Ping => Kind::Ping,
      Self::Pong => Kind::Pong,
      Self::Away => Kind::Away,
      Self::Unknown(raw) => Kind::Unknown(UnknownKind::new(raw).expect("valid unknown kind")),
    }
  }

  pub fn from_proto(kind: Kind) -> Self {
    Self::from_raw(kind.to_raw()).expect("valid proto kind")
  }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ModelHeader {
  pub kind: ModelKind,
  pub number: Option<u64>,
  pub length: u32,
}

impl ModelHeader {
  pub fn encode(&self) -> Vec<u8> {
    assert!(self.length <= MAX_BODY);
    let mut out = Vec::with_capacity(15);
    out.push(self.kind.to_raw());
    if let Some(n) = self.number {
      assert!(n <= MAX_NUMBER);
      encode_varint(n, &mut out);
    }
    encode_varint(self.length as u64, &mut out);
    out
  }

  pub fn decode(input: &[u8], form: Form) -> Result<Option<(Self, usize)>, FrameError> {
    if input.is_empty() {
      return Ok(None);
    }
    let kind = ModelKind::from_raw(input[0])?;
    let mut pos = 1;
    let number = match form {
      Form::Pipe => match decode_varint(&input[pos..], 62) {
        Ok((n, used)) => {
          pos += used;
          Some(n)
        }
        Err(VarintErr::Eof) => return Ok(None),
        Err(VarintErr::Overflow) => return Err(FrameError::VarintOverflow),
        Err(VarintErr::NonCanonical) => return Err(FrameError::NonCanonicalVarint),
      },
      Form::Stream => None,
    };
    let length = match decode_varint(&input[pos..], 32) {
      Ok((n, used)) => {
        pos += used;
        let len = n as u32;
        if len > MAX_BODY {
          return Err(FrameError::TooLong);
        }
        len
      }
      Err(VarintErr::Eof) => return Ok(None),
      Err(VarintErr::Overflow) => return Err(FrameError::VarintOverflow),
      Err(VarintErr::NonCanonical) => return Err(FrameError::NonCanonicalVarint),
    };
    Ok(Some((
      Self {
        kind,
        number,
        length,
      },
      pos,
    )))
  }

  pub fn to_proto(self) -> Header {
    match self.number {
      Some(n) => Header::pipe(
        self.kind.to_proto(),
        RawNumber::new(n).expect("valid 62-bit raw number"),
        self.length,
      )
      .expect("valid pipe header"),
      None => Header::stream(self.kind.to_proto(), self.length).expect("valid stream header"),
    }
  }

  pub fn from_proto(header: Header) -> Self {
    Self {
      kind: ModelKind::from_proto(header.kind()),
      number: header.number().map(RawNumber::get),
      length: header.length(),
    }
  }
}

pub fn model_read_pipe_preface(input: &[u8]) -> Result<Option<usize>, FrameError> {
  let check_len = input.len().min(PIPE_PREFACE.len());
  for i in 0..check_len {
    if input[i] != PIPE_PREFACE[i] {
      return Err(FrameError::InvalidPreface);
    }
  }
  if input.len() < PIPE_PREFACE.len() {
    Ok(None)
  } else {
    Ok(Some(PIPE_PREFACE.len()))
  }
}

pub fn model_encode_ping(payload: [u8; 8]) -> Vec<u8> {
  payload.to_vec()
}

pub fn model_decode_ping(body: &[u8]) -> Result<[u8; 8], FrameError> {
  if body.len() != 8 {
    return Err(FrameError::InvalidBody);
  }
  let mut out = [0u8; 8];
  out.copy_from_slice(body);
  Ok(out)
}

pub fn model_encode_stop(code: u32) -> Vec<u8> {
  let mut out = Vec::new();
  encode_varint(code as u64, &mut out);
  out
}

pub fn model_decode_stop(body: &[u8]) -> Result<u32, FrameError> {
  let (val, used) = match decode_varint(body, 32) {
    Ok(v) => v,
    Err(VarintErr::Eof) => return Err(FrameError::InvalidBody),
    Err(VarintErr::Overflow) => return Err(FrameError::VarintOverflow),
    Err(VarintErr::NonCanonical) => return Err(FrameError::NonCanonicalVarint),
  };
  if used != body.len() {
    return Err(FrameError::InvalidBody);
  }
  Ok(val as u32)
}

pub fn model_encode_room(octets: NonZeroU32) -> Vec<u8> {
  let mut out = Vec::new();
  encode_varint(octets.get() as u64, &mut out);
  out
}

pub fn model_decode_room(body: &[u8]) -> Result<NonZeroU32, FrameError> {
  let (val, used) = match decode_varint(body, 32) {
    Ok(v) => v,
    Err(VarintErr::Eof) => return Err(FrameError::InvalidBody),
    Err(VarintErr::Overflow) => return Err(FrameError::VarintOverflow),
    Err(VarintErr::NonCanonical) => return Err(FrameError::NonCanonicalVarint),
  };
  if used != body.len() {
    return Err(FrameError::InvalidBody);
  }
  NonZeroU32::new(val as u32).ok_or(FrameError::InvalidBody)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ModelTopicBody {
  Attach(u64),
  Detach(u64),
  Lost(u64, NonZeroU32),
  Stream(u64),
}

impl ModelTopicBody {
  pub fn encode(&self) -> Vec<u8> {
    let mut out = Vec::new();
    match *self {
      Self::Attach(call) => {
        encode_varint(TOPIC_ATTACH as u64, &mut out);
        encode_varint(call, &mut out);
      }
      Self::Detach(call) => {
        encode_varint(TOPIC_DETACH as u64, &mut out);
        encode_varint(call, &mut out);
      }
      Self::Lost(call, count) => {
        encode_varint(TOPIC_LOST as u64, &mut out);
        encode_varint(call, &mut out);
        encode_varint(count.get() as u64, &mut out);
      }
      Self::Stream(topic) => {
        encode_varint(TOPIC_ATTACH as u64, &mut out);
        encode_varint(topic, &mut out);
      }
    }
    out
  }

  pub fn decode(body: &[u8], form: Form) -> Result<Self, FrameError> {
    let (tag, mut pos) = match decode_varint(body, 32) {
      Ok(v) => v,
      Err(VarintErr::Eof) => return Err(FrameError::InvalidBody),
      Err(VarintErr::Overflow) => return Err(FrameError::VarintOverflow),
      Err(VarintErr::NonCanonical) => return Err(FrameError::NonCanonicalVarint),
    };
    let tag = tag as u32;
    match (form, tag) {
      (Form::Pipe, TOPIC_ATTACH) => {
        let (num, used) = match decode_varint(&body[pos..], 62) {
          Ok(v) => v,
          Err(VarintErr::Eof) => return Err(FrameError::InvalidBody),
          Err(VarintErr::Overflow) => return Err(FrameError::VarintOverflow),
          Err(VarintErr::NonCanonical) => return Err(FrameError::NonCanonicalVarint),
        };
        pos += used;
        if pos != body.len() {
          return Err(FrameError::InvalidBody);
        }
        Ok(Self::Attach(num))
      }
      (Form::Pipe, TOPIC_DETACH) => {
        let (num, used) = match decode_varint(&body[pos..], 62) {
          Ok(v) => v,
          Err(VarintErr::Eof) => return Err(FrameError::InvalidBody),
          Err(VarintErr::Overflow) => return Err(FrameError::VarintOverflow),
          Err(VarintErr::NonCanonical) => return Err(FrameError::NonCanonicalVarint),
        };
        pos += used;
        if pos != body.len() {
          return Err(FrameError::InvalidBody);
        }
        Ok(Self::Detach(num))
      }
      (Form::Pipe, TOPIC_LOST) => {
        let (num, used) = match decode_varint(&body[pos..], 62) {
          Ok(v) => v,
          Err(VarintErr::Eof) => return Err(FrameError::InvalidBody),
          Err(VarintErr::Overflow) => return Err(FrameError::VarintOverflow),
          Err(VarintErr::NonCanonical) => return Err(FrameError::NonCanonicalVarint),
        };
        pos += used;
        let (cnt, used2) = match decode_varint(&body[pos..], 32) {
          Ok(v) => v,
          Err(VarintErr::Eof) => return Err(FrameError::InvalidBody),
          Err(VarintErr::Overflow) => return Err(FrameError::VarintOverflow),
          Err(VarintErr::NonCanonical) => return Err(FrameError::NonCanonicalVarint),
        };
        pos += used2;
        if pos != body.len() {
          return Err(FrameError::InvalidBody);
        }
        let count = NonZeroU32::new(cnt as u32).ok_or(FrameError::InvalidBody)?;
        Ok(Self::Lost(num, count))
      }
      (Form::Stream, TOPIC_ATTACH) => {
        let (num, used) = match decode_varint(&body[pos..], 62) {
          Ok(v) => v,
          Err(VarintErr::Eof) => return Err(FrameError::InvalidBody),
          Err(VarintErr::Overflow) => return Err(FrameError::VarintOverflow),
          Err(VarintErr::NonCanonical) => return Err(FrameError::NonCanonicalVarint),
        };
        pos += used;
        if pos != body.len() {
          return Err(FrameError::InvalidBody);
        }
        Ok(Self::Stream(num))
      }
      _ => Err(FrameError::InvalidBody),
    }
  }

  pub fn to_proto(self) -> TopicBody {
    match self {
      Self::Attach(c) => TopicBody::Attach(Number::new(c).unwrap()),
      Self::Detach(c) => TopicBody::Detach(Number::new(c).unwrap()),
      Self::Lost(c, n) => TopicBody::Lost(TopicLost::new(Number::new(c).unwrap(), n)),
      Self::Stream(t) => TopicBody::Stream(Topic::new(t).unwrap()),
    }
  }

  pub fn from_proto(tb: TopicBody) -> Self {
    match tb {
      TopicBody::Attach(c) => Self::Attach(c.get()),
      TopicBody::Detach(c) => Self::Detach(c.get()),
      TopicBody::Lost(l) => Self::Lost(l.call().get(), l.count()),
      TopicBody::Stream(t) => Self::Stream(t.get()),
    }
  }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ModelAwayFrame {
  pub highest: u64,
  pub code: u32,
  pub records: Vec<u8>,
}

impl ModelAwayFrame {
  pub fn encode(&self) -> Vec<u8> {
    let mut out = Vec::new();
    encode_varint(self.highest, &mut out);
    encode_varint(self.code as u64, &mut out);
    out.extend_from_slice(&self.records);
    out
  }

  pub fn decode(body: &[u8]) -> Result<Self, FrameError> {
    let (highest, mut pos) = match decode_varint(body, 62) {
      Ok(v) => v,
      Err(VarintErr::Eof) => return Err(FrameError::InvalidBody),
      Err(VarintErr::Overflow) => return Err(FrameError::VarintOverflow),
      Err(VarintErr::NonCanonical) => return Err(FrameError::NonCanonicalVarint),
    };
    let (code, used) = match decode_varint(&body[pos..], 32) {
      Ok(v) => v,
      Err(VarintErr::Eof) => return Err(FrameError::InvalidBody),
      Err(VarintErr::Overflow) => return Err(FrameError::VarintOverflow),
      Err(VarintErr::NonCanonical) => return Err(FrameError::NonCanonicalVarint),
    };
    pos += used;
    Ok(Self {
      highest,
      code: code as u32,
      records: body[pos..].to_vec(),
    })
  }

  pub fn from_proto(away: Away<'_>) -> Self {
    Self {
      highest: away.highest().get(),
      code: away.code(),
      records: away.records().to_vec(),
    }
  }
}

pub fn model_decode_ws_message(msg: &[u8]) -> Result<Vec<(ModelHeader, Vec<u8>)>, FrameError> {
  if msg.len() > MAX_MESSAGE_LEN {
    return Err(FrameError::MessageTooLong);
  }
  let mut frames = Vec::new();
  let mut pos = 0;
  while pos < msg.len() {
    let (hdr, used) = match ModelHeader::decode(&msg[pos..], Form::Pipe)? {
      Some(v) => v,
      None => return Err(FrameError::FrameCrossesMessage),
    };
    pos += used;
    let body_len = hdr.length as usize;
    if msg.len() - pos < body_len {
      return Err(FrameError::FrameCrossesMessage);
    }
    frames.push((hdr, msg[pos..pos + body_len].to_vec()));
    pos += body_len;
  }
  Ok(frames)
}

// ---------------------------------------------------------------------------
// Reference Record Codec (Sections 5.1, 5.3, 5.4, 5.5, 5.7)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RecVal {
  Varint(u64),
  Bytes(Vec<u8>),
}

pub fn encode_rec_varint(tag: u32, val: u64, out: &mut Vec<u8>) {
  assert!(tag > 0);
  let ident = (tag as u64) << 3;
  assert!(ident <= u32::MAX as u64);
  encode_varint(ident, out);
  encode_varint(val, out);
}

pub fn encode_rec_yes(tag: u32, present: bool, out: &mut Vec<u8>) {
  if present {
    encode_rec_varint(tag, 1, out);
  }
}

pub fn encode_rec_bytes(tag: u32, bytes: &[u8], out: &mut Vec<u8>) {
  assert!(tag > 0);
  let ident = ((tag as u64) << 3) | 2;
  assert!(ident <= u32::MAX as u64);
  encode_varint(ident, out);
  encode_varint(bytes.len() as u64, out);
  out.extend_from_slice(bytes);
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FieldSpec {
  Varint { bits: u32, list: bool },
  Yes,
  Bytes { list: bool },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RecordKind {
  Hello,
  Head,
  Step,
  Hole,
  Fail,
  End,
  Away,
}

impl RecordKind {
  fn field_spec(self, tag: u32) -> Option<FieldSpec> {
    use FieldSpec::*;
    match self {
      Self::Hello => match tag {
        1 => Some(Bytes { list: true }),
        2..=9 | 12 => Some(Varint {
          bits: 32,
          list: false,
        }),
        10 => Some(Varint {
          bits: 64,
          list: false,
        }),
        11 | 64 => Some(Bytes { list: false }),
        _ => None,
      },
      Self::Head => match tag {
        1 | 9 | 10 => Some(Varint {
          bits: 32,
          list: false,
        }),
        2 => Some(Varint {
          bits: 64,
          list: false,
        }),
        3..=5 => Some(Yes),
        6 | 64 => Some(Bytes { list: false }),
        7 | 8 => Some(Varint {
          bits: 62,
          list: false,
        }),
        11 => Some(Bytes { list: true }),
        _ => None,
      },
      Self::Step => match tag {
        1 => Some(Varint {
          bits: 32,
          list: false,
        }),
        2 => Some(Yes),
        3 => Some(Bytes { list: true }),
        _ => None,
      },
      Self::Hole => match tag {
        1 | 3 => Some(Bytes { list: false }),
        2 => Some(Varint {
          bits: 32,
          list: false,
        }),
        _ => None,
      },
      Self::Fail => match tag {
        1 | 3 | 6..=8 => Some(Varint {
          bits: 32,
          list: false,
        }),
        2 => Some(Yes),
        4 | 5 | 9 | 10 => Some(Bytes { list: false }),
        _ => None,
      },
      Self::End => None,
      Self::Away => match tag {
        3 | 6 => Some(Varint {
          bits: 32,
          list: false,
        }),
        10 => Some(Bytes { list: false }),
        11 => Some(Bytes { list: true }),
        _ => None,
      },
    }
  }

  fn refuses_unknown_below_64(self) -> bool {
    matches!(self, Self::Hello | Self::Head | Self::Step | Self::Hole)
  }
}

type ScannedRecords = (Vec<(u32, RecVal)>, Option<u32>);

/// Scans all records strictly from section 5.1: returns all known `(tag, RecVal)` plus the lowest
/// unknown tag `< 64` (where refused). Syntax errors always win over unknown words.
fn scan_records(input: &[u8], kind: RecordKind) -> Result<ScannedRecords, RecordError> {
  let mut pos = 0;
  let mut last_tag: u32 = 0;
  let mut out = Vec::new();
  let mut lowest_unknown: Option<u32> = None;
  while pos < input.len() {
    let (ident, used) = decode_varint(&input[pos..], 32).map_err(|_| RecordError::Protocol)?;
    pos += used;
    let ident = ident as u32;
    let tag = ident >> 3;
    let wire_type = ident & 7;
    if tag == 0 || (wire_type != 0 && wire_type != 2) {
      return Err(RecordError::Protocol);
    }
    let spec = kind.field_spec(tag);
    if tag < last_tag {
      return Err(RecordError::Protocol);
    }
    if tag == last_tag {
      // Duplicate known tag is allowed only for list fields; duplicate unknown tag is allowed
      // ("of an unknown one nobody knows whether it is").
      if let Some(s) = spec {
        let is_list = matches!(
          s,
          FieldSpec::Varint { list: true, .. } | FieldSpec::Bytes { list: true }
        );
        if !is_list {
          return Err(RecordError::Protocol);
        }
      }
    }
    last_tag = tag;

    match spec {
      None => {
        if wire_type == 0 {
          let (_, u) = decode_varint(&input[pos..], 64).map_err(|_| RecordError::Protocol)?;
          pos += u;
        } else {
          let (len, u) = decode_varint(&input[pos..], 32).map_err(|_| RecordError::Protocol)?;
          pos += u;
          let len = len as usize;
          if input.len() - pos < len {
            return Err(RecordError::Protocol);
          }
          pos += len;
        }
        if kind.refuses_unknown_below_64() && tag < 64 && lowest_unknown.is_none() {
          lowest_unknown = Some(tag);
        }
      }
      Some(FieldSpec::Varint { bits, .. }) => {
        if wire_type != 0 {
          return Err(RecordError::Protocol);
        }
        let (v, u) = decode_varint(&input[pos..], bits).map_err(|_| RecordError::Protocol)?;
        pos += u;
        out.push((tag, RecVal::Varint(v)));
      }
      Some(FieldSpec::Yes) => {
        if wire_type != 0 {
          return Err(RecordError::Protocol);
        }
        let (v, u) = decode_varint(&input[pos..], 32).map_err(|_| RecordError::Protocol)?;
        pos += u;
        if v != 1 {
          return Err(RecordError::Protocol);
        }
        out.push((tag, RecVal::Varint(1)));
      }
      Some(FieldSpec::Bytes { .. }) => {
        if wire_type != 2 {
          return Err(RecordError::Protocol);
        }
        let (len, u) = decode_varint(&input[pos..], 32).map_err(|_| RecordError::Protocol)?;
        pos += u;
        let len = len as usize;
        if input.len() - pos < len {
          return Err(RecordError::Protocol);
        }
        out.push((tag, RecVal::Bytes(input[pos..pos + len].to_vec())));
        pos += len;
      }
    }
  }
  Ok((out, lowest_unknown))
}

// --- Path ---

pub fn model_encode_path(tags: &[u32]) -> Vec<u8> {
  let mut out = Vec::new();
  for &t in tags {
    assert!(t > 0);
    encode_varint(t as u64, &mut out);
  }
  out
}

pub fn model_decode_path(octets: &[u8]) -> Result<Vec<u32>, RecordError> {
  let mut pos = 0;
  let mut tags = Vec::new();
  while pos < octets.len() {
    let (v, u) = decode_varint(&octets[pos..], 32).map_err(|_| RecordError::Protocol)?;
    pos += u;
    if v == 0 {
      return Err(RecordError::Protocol);
    }
    tags.push(v as u32);
  }
  Ok(tags)
}

// --- Hole ---

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ModelHole {
  pub into: Vec<u32>,
  pub step: u32,
  pub from: Vec<u32>,
}

impl ModelHole {
  pub fn encode(&self) -> Vec<u8> {
    let mut out = Vec::new();
    encode_rec_bytes(1, &model_encode_path(&self.into), &mut out);
    encode_rec_varint(2, self.step as u64, &mut out);
    encode_rec_bytes(3, &model_encode_path(&self.from), &mut out);
    out
  }

  /// Validates syntax & paths first; returns `(Option<ModelHole>, Option<unknown_word>, missing_required)`
  /// so callers (`Hole::read`, `Step::read`, `Head::read`) uphold exact error precedence:
  /// 1. Syntax / varint / wire-type / ordering / path errors -> `Protocol` immediately
  /// 2. Unknown mandatory word `< 64` (outer before inner, earlier before later) -> `UnknownWord`
  /// 3. Missing required words or invalid combinations -> `Protocol`
  fn decode_inner(body: &[u8]) -> Result<(Option<Self>, Option<u32>), RecordError> {
    let (recs, unk) = scan_records(body, RecordKind::Hole)?;
    let mut into: Option<Vec<u32>> = None;
    let mut step: Option<u32> = None;
    let mut from: Option<Vec<u32>> = None;
    for (tag, val) in recs {
      match (tag, val) {
        (1, RecVal::Bytes(b)) => into = Some(model_decode_path(&b)?),
        (2, RecVal::Varint(v)) => step = Some(v as u32),
        (3, RecVal::Bytes(b)) => from = Some(model_decode_path(&b)?),
        _ => unreachable!(),
      }
    }
    let valid = match (into, step, from) {
      (Some(into), Some(step), Some(from)) if !into.is_empty() => Some(Self { into, step, from }),
      _ => None,
    };
    Ok((valid, unk))
  }

  pub fn decode(body: &[u8]) -> Result<Self, RecordError> {
    let (h, unk) = Self::decode_inner(body)?;
    if let Some(word) = unk {
      return Err(RecordError::UnknownWord {
        word,
        step: None,
        hole: None,
      });
    }
    h.ok_or(RecordError::Protocol)
  }

  pub fn from_proto(h: Hole<'_>) -> Self {
    Self {
      into: h.into.iter().collect(),
      step: h.step,
      from: h.from.iter().collect(),
    }
  }
}

// --- Step ---

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ModelStep {
  pub method: u32,
  pub silent: bool,
  pub holes: Vec<Vec<u8>>,
}

impl ModelStep {
  pub fn encode(&self) -> Vec<u8> {
    let mut out = Vec::new();
    encode_rec_varint(1, self.method as u64, &mut out);
    encode_rec_yes(2, self.silent, &mut out);
    for h in &self.holes {
      encode_rec_bytes(3, h, &mut out);
    }
    out
  }

  fn decode_inner(
    body: &[u8],
    step_index: Option<u32>,
  ) -> Result<(Option<Self>, Option<RecordError>), RecordError> {
    let (recs, step_unk) = scan_records(body, RecordKind::Step)?;
    let mut method: Option<u32> = None;
    let mut silent = false;
    let mut holes = Vec::new();
    let mut holes_valid = true;
    let mut first_unk: Option<RecordError> = step_unk.map(|word| RecordError::UnknownWord {
      word,
      step: step_index,
      hole: None,
    });
    for (tag, val) in recs {
      match (tag, val) {
        (1, RecVal::Varint(v)) => method = Some(v as u32),
        (2, RecVal::Varint(_)) => silent = true,
        (3, RecVal::Bytes(b)) => {
          let hole_idx = holes.len() as u32;
          let (hole_ok, hunk) = ModelHole::decode_inner(&b)?;
          if hole_ok.is_none() {
            holes_valid = false;
          }
          if first_unk.is_none()
            && let Some(word) = hunk
          {
            first_unk = Some(RecordError::UnknownWord {
              word,
              step: step_index,
              hole: Some(hole_idx),
            });
          }
          holes.push(b);
        }
        _ => unreachable!(),
      }
    }
    let valid = match method {
      Some(method) if holes_valid => Some(Self {
        method,
        silent,
        holes,
      }),
      _ => None,
    };
    Ok((valid, first_unk))
  }

  pub fn decode(body: &[u8]) -> Result<Self, RecordError> {
    let (s, unk) = Self::decode_inner(body, None)?;
    if let Some(err) = unk {
      return Err(err);
    }
    s.ok_or(RecordError::Protocol)
  }

  pub fn from_proto(s: Step<'_>) -> Self {
    Self {
      method: s.method.raw(),
      silent: s.silent,
      holes: s.holes.iter().map(|b| b.to_vec()).collect(),
    }
  }
}

// --- Head ---

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ModelWhat {
  Method(u32),
  Blob { of: u64, item: u32, place: u32 },
  Chain(Vec<Vec<u8>>),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ModelHead {
  pub what: ModelWhat,
  pub left: Option<u64>,
  pub lenient: bool,
  pub bare: bool,
  pub one_way: bool,
  pub for_whom: Option<Vec<u8>>,
  pub number: Option<u64>,
  pub trace: Option<Vec<u8>>,
}

impl ModelHead {
  pub fn encode(&self) -> Vec<u8> {
    let mut out = Vec::new();
    if let ModelWhat::Method(m) = self.what {
      encode_rec_varint(1, m as u64, &mut out);
    }
    if let Some(left) = self.left {
      encode_rec_varint(2, left, &mut out);
    }
    encode_rec_yes(3, self.lenient, &mut out);
    encode_rec_yes(4, self.bare, &mut out);
    encode_rec_yes(5, self.one_way, &mut out);
    if let Some(ref f) = self.for_whom {
      encode_rec_bytes(6, f, &mut out);
    }
    if let Some(n) = self.number {
      encode_rec_varint(7, n, &mut out);
    }
    if let ModelWhat::Blob { of, item, place } = self.what {
      encode_rec_varint(8, of, &mut out);
      if item != 0 {
        encode_rec_varint(9, item as u64, &mut out);
      }
      if place != 0 {
        encode_rec_varint(10, place as u64, &mut out);
      }
    }
    if let ModelWhat::Chain(ref steps) = self.what {
      for s in steps {
        encode_rec_bytes(11, s, &mut out);
      }
    }
    if let Some(ref t) = self.trace {
      encode_rec_bytes(64, t, &mut out);
    }
    out
  }

  pub fn decode(body: &[u8]) -> Result<Self, RecordError> {
    let (recs, head_unk) = scan_records(body, RecordKind::Head)?;
    let mut method: Option<u32> = None;
    let mut left: Option<u64> = None;
    let mut lenient = false;
    let mut bare = false;
    let mut one_way = false;
    let mut for_whom: Option<Vec<u8>> = None;
    let mut number: Option<u64> = None;
    let mut blob_of: Option<u64> = None;
    let mut item: Option<u32> = None;
    let mut place: Option<u32> = None;
    let mut steps: Vec<Vec<u8>> = Vec::new();
    let mut steps_valid = true;
    let mut trace: Option<Vec<u8>> = None;

    let mut first_unk: Option<RecordError> = head_unk.map(|word| RecordError::UnknownWord {
      word,
      step: None,
      hole: None,
    });

    for (tag, val) in recs {
      match (tag, val) {
        (1, RecVal::Varint(v)) => method = Some(v as u32),
        (2, RecVal::Varint(v)) => left = Some(v),
        (3, RecVal::Varint(_)) => lenient = true,
        (4, RecVal::Varint(_)) => bare = true,
        (5, RecVal::Varint(_)) => one_way = true,
        (6, RecVal::Bytes(b)) => for_whom = Some(b),
        (7, RecVal::Varint(v)) => number = Some(v),
        (8, RecVal::Varint(v)) => blob_of = Some(v),
        (9, RecVal::Varint(v)) => item = Some(v as u32),
        (10, RecVal::Varint(v)) => place = Some(v as u32),
        (11, RecVal::Bytes(b)) => {
          let step_idx = steps.len() as u32;
          let (step_ok, step_unk) = ModelStep::decode_inner(&b, Some(step_idx))?;
          if step_ok.is_none() {
            steps_valid = false;
          }
          if first_unk.is_none() {
            first_unk = step_unk;
          }
          steps.push(b);
        }
        (64, RecVal::Bytes(b)) => trace = Some(b),
        _ => unreachable!(),
      }
    }

    // Section 5.4: "Anything else is PROTOCOL, but a word below 64 that is not known goes before
    // it: that word may be what a newer caller has in place of method."
    if let Some(err) = first_unk {
      return Err(err);
    }
    if !steps_valid {
      return Err(RecordError::Protocol);
    }

    let subjects = usize::from(method.is_some())
      + usize::from(blob_of.is_some())
      + usize::from(!steps.is_empty());
    if subjects != 1 {
      return Err(RecordError::Protocol);
    }

    let what = if let Some(m) = method {
      if item.is_some() || place.is_some() || (lenient && one_way) {
        return Err(RecordError::Protocol);
      }
      ModelWhat::Method(m)
    } else if let Some(of) = blob_of {
      if left.is_some() || lenient || bare || one_way || for_whom.is_some() || number.is_some() {
        return Err(RecordError::Protocol);
      }
      ModelWhat::Blob {
        of,
        item: item.unwrap_or(0),
        place: place.unwrap_or(0),
      }
    } else {
      if lenient || bare || one_way || item.is_some() || place.is_some() {
        return Err(RecordError::Protocol);
      }
      ModelWhat::Chain(steps)
    };

    Ok(Self {
      what,
      left,
      lenient,
      bare,
      one_way,
      for_whom,
      number,
      trace,
    })
  }

  pub fn from_proto(h: Head<'_>) -> Self {
    let what = match h.what {
      What::Method(m) => ModelWhat::Method(m.raw()),
      What::Blob(BlobPlace { of, item, place }) => ModelWhat::Blob {
        of: of.get(),
        item,
        place,
      },
      What::Chain(list) => ModelWhat::Chain(list.iter().map(|s| s.to_vec()).collect()),
    };
    Self {
      what,
      left: h.left,
      lenient: h.lenient,
      bare: h.bare,
      one_way: h.one_way,
      for_whom: h.for_whom.map(|b| b.to_vec()),
      number: h.number.map(Number::get),
      trace: h.trace.map(|b| b.to_vec()),
    }
  }
}

// --- Hello ---

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ModelHello {
  pub flavors: Vec<Vec<u8>>,
  pub calls: Option<u32>,
  pub room: Option<u32>,
  pub room_of_all: Option<u32>,
  pub room_of_blob: Option<u32>,
  pub item: Option<u32>,
  pub request: Option<u32>,
  pub blobs: Option<u32>,
  pub topics: Option<u32>,
  pub can: Option<u64>,
  pub who: Option<Vec<u8>>,
  pub until: Option<u32>,
  pub schema: Option<Vec<u8>>,
}

impl ModelHello {
  pub fn encode(&self) -> Vec<u8> {
    let mut out = Vec::new();
    encode_varint(Hello::VERSION as u64, &mut out);
    for f in &self.flavors {
      encode_rec_bytes(1, f, &mut out);
    }
    if let Some(v) = self.calls {
      encode_rec_varint(2, v as u64, &mut out);
    }
    if let Some(v) = self.room {
      encode_rec_varint(3, v as u64, &mut out);
    }
    if let Some(v) = self.room_of_all {
      encode_rec_varint(4, v as u64, &mut out);
    }
    if let Some(v) = self.room_of_blob {
      encode_rec_varint(5, v as u64, &mut out);
    }
    if let Some(v) = self.item {
      encode_rec_varint(6, v as u64, &mut out);
    }
    if let Some(v) = self.request {
      encode_rec_varint(7, v as u64, &mut out);
    }
    if let Some(v) = self.blobs {
      encode_rec_varint(8, v as u64, &mut out);
    }
    if let Some(v) = self.topics {
      encode_rec_varint(9, v as u64, &mut out);
    }
    if let Some(v) = self.can {
      encode_rec_varint(10, v, &mut out);
    }
    if let Some(ref b) = self.who {
      encode_rec_bytes(11, b, &mut out);
    }
    if let Some(v) = self.until {
      encode_rec_varint(12, v as u64, &mut out);
    }
    if let Some(ref b) = self.schema {
      encode_rec_bytes(64, b, &mut out);
    }
    out
  }

  pub fn decode(body: &[u8], from: Side) -> Result<Self, RecordError> {
    let (ver, used) = decode_varint(body, 32).map_err(|_| RecordError::Protocol)?;
    if ver as u32 != Hello::VERSION {
      return Err(RecordError::Version(ver as u32));
    }
    let (recs, unk) = scan_records(&body[used..], RecordKind::Hello)?;
    let mut h = Self::default();
    for (tag, val) in recs {
      match (tag, val) {
        (1, RecVal::Bytes(b)) => h.flavors.push(b),
        (2, RecVal::Varint(v)) => h.calls = Some(v as u32),
        (3, RecVal::Varint(v)) => h.room = Some(v as u32),
        (4, RecVal::Varint(v)) => h.room_of_all = Some(v as u32),
        (5, RecVal::Varint(v)) => h.room_of_blob = Some(v as u32),
        (6, RecVal::Varint(v)) => h.item = Some(v as u32),
        (7, RecVal::Varint(v)) => h.request = Some(v as u32),
        (8, RecVal::Varint(v)) => h.blobs = Some(v as u32),
        (9, RecVal::Varint(v)) => h.topics = Some(v as u32),
        (10, RecVal::Varint(v)) => h.can = Some(v),
        (11, RecVal::Bytes(b)) => h.who = Some(b),
        (12, RecVal::Varint(v)) => h.until = Some(v as u32),
        (64, RecVal::Bytes(b)) => h.schema = Some(b),
        _ => unreachable!(),
      }
    }
    // Error precedence:
    // 1. All record syntax / varint / wire-type / ordering errors (already checked by `scan_records`)
    // 2. Unknown mandatory word < 64
    // 3. Semantic side-only / flavor-count / minimum-limit rules
    if let Some(word) = unk {
      return Err(RecordError::UnknownWord {
        word,
        step: None,
        hole: None,
      });
    }
    match from {
      Side::Client => {
        if h.request.is_some() || h.until.is_some() || h.flavors.len() > 1 {
          return Err(RecordError::Protocol);
        }
      }
      Side::Server => {
        if h.topics.is_some() || h.who.is_some() || h.flavors.is_empty() {
          return Err(RecordError::Protocol);
        }
        if let Some(c) = h.calls
          && c < 16
        {
          return Err(RecordError::Protocol);
        }
      }
    }
    for v in [h.room, h.room_of_all, h.room_of_blob, h.item, h.request]
      .into_iter()
      .flatten()
    {
      if v < 65_536 {
        return Err(RecordError::Protocol);
      }
    }
    Ok(h)
  }

  pub fn from_proto(h: Hello<'_>) -> Self {
    Self {
      flavors: h.flavors.iter().map(|b| b.to_vec()).collect(),
      calls: h.calls,
      room: h.room,
      room_of_all: h.room_of_all,
      room_of_blob: h.room_of_blob,
      item: h.item,
      request: h.request,
      blobs: h.blobs,
      topics: h.topics,
      can: h.can,
      who: h.who.map(|b| b.to_vec()),
      until: h.until,
      schema: h.schema.map(|b| b.to_vec()),
    }
  }
}

// --- Failure ---

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ModelFailure {
  pub code: u32,
  pub not_begun: bool,
  pub after: Option<u32>,
  pub field: Option<Vec<u8>>,
  pub member: Option<Vec<u8>>,
  pub word: Option<u32>,
  pub step: Option<u32>,
  pub hole: Option<u32>,
  pub error: Option<Vec<u8>>,
  pub text: Option<Vec<u8>>,
}

impl ModelFailure {
  pub fn encode(&self) -> Vec<u8> {
    let mut out = Vec::new();
    encode_rec_varint(1, self.code as u64, &mut out);
    encode_rec_yes(2, self.not_begun, &mut out);
    if let Some(v) = self.after {
      encode_rec_varint(3, v as u64, &mut out);
    }
    if let Some(ref b) = self.field {
      encode_rec_bytes(4, b, &mut out);
    }
    if let Some(ref b) = self.member {
      encode_rec_bytes(5, b, &mut out);
    }
    if let Some(v) = self.word {
      encode_rec_varint(6, v as u64, &mut out);
    }
    if let Some(v) = self.step {
      encode_rec_varint(7, v as u64, &mut out);
    }
    if let Some(v) = self.hole {
      encode_rec_varint(8, v as u64, &mut out);
    }
    if let Some(ref b) = self.error {
      encode_rec_bytes(9, b, &mut out);
    }
    if let Some(ref b) = self.text {
      encode_rec_bytes(10, b, &mut out);
    }
    out
  }

  pub fn decode(body: &[u8]) -> Result<Self, RecordError> {
    let (recs, _) = scan_records(body, RecordKind::Fail)?;
    let mut code: Option<u32> = None;
    let mut not_begun = false;
    let mut after = None;
    let mut field = None;
    let mut member = None;
    let mut word = None;
    let mut step = None;
    let mut hole = None;
    let mut error = None;
    let mut text = None;
    for (tag, val) in recs {
      match (tag, val) {
        (1, RecVal::Varint(v)) => code = Some(v as u32),
        (2, RecVal::Varint(_)) => not_begun = true,
        (3, RecVal::Varint(v)) => after = Some(v as u32),
        (4, RecVal::Bytes(b)) => field = Some(b),
        (5, RecVal::Bytes(b)) => member = Some(b),
        (6, RecVal::Varint(v)) => word = Some(v as u32),
        (7, RecVal::Varint(v)) => step = Some(v as u32),
        (8, RecVal::Varint(v)) => hole = Some(v as u32),
        (9, RecVal::Bytes(b)) => error = Some(b),
        (10, RecVal::Bytes(b)) => text = Some(b),
        _ => unreachable!(),
      }
    }
    let code = code.filter(|&c| c != 0).ok_or(RecordError::Protocol)?;
    Ok(Self {
      code,
      not_begun,
      after,
      field,
      member,
      word,
      step,
      hole,
      error,
      text,
    })
  }

  pub fn from_proto(f: Failure<'_>) -> Self {
    Self {
      code: f.code.raw(),
      not_begun: f.not_begun,
      after: f.after,
      field: f.field.map(|b| b.to_vec()),
      member: f.member.map(|b| b.to_vec()),
      word: f.word,
      step: f.step,
      hole: f.hole,
      error: f.error.map(|b| b.to_vec()),
      text: f.text.map(|b| b.to_vec()),
    }
  }
}

// --- AwayWords ---

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ModelAwayWords {
  pub after: Option<u32>,
  pub word: Option<u32>,
  pub text: Option<Vec<u8>>,
  pub flavors: Vec<Vec<u8>>,
}

impl ModelAwayWords {
  pub fn encode(&self) -> Vec<u8> {
    let mut out = Vec::new();
    if let Some(v) = self.after {
      encode_rec_varint(3, v as u64, &mut out);
    }
    if let Some(v) = self.word {
      encode_rec_varint(6, v as u64, &mut out);
    }
    if let Some(ref b) = self.text {
      encode_rec_bytes(10, b, &mut out);
    }
    for f in &self.flavors {
      encode_rec_bytes(11, f, &mut out);
    }
    out
  }

  /// Section 5.5 + `AwayWords::read` public doc: skips unknown words, stops at the first unreadable
  /// record while keeping all words decoded before it.
  pub fn decode(body: &[u8]) -> Self {
    let mut out = Self::default();
    let mut pos = 0;
    let mut last_tag: u32 = 0;
    while pos < body.len() {
      let Ok((ident, used)) = decode_varint(&body[pos..], 32) else {
        break;
      };
      pos += used;
      let ident = ident as u32;
      let tag = ident >> 3;
      let wire_type = ident & 7;
      if tag == 0 || (wire_type != 0 && wire_type != 2) {
        break;
      }
      let spec = RecordKind::Away.field_spec(tag);
      if tag < last_tag {
        break;
      }
      if tag == last_tag
        && let Some(s) = spec
        && !matches!(s, FieldSpec::Bytes { list: true })
      {
        break;
      }
      last_tag = tag;
      match spec {
        None => {
          if wire_type == 0 {
            let Ok((_, u)) = decode_varint(&body[pos..], 64) else {
              break;
            };
            pos += u;
          } else {
            let Ok((len, u)) = decode_varint(&body[pos..], 32) else {
              break;
            };
            pos += u;
            let len = len as usize;
            if body.len() - pos < len {
              break;
            }
            pos += len;
          }
        }
        Some(FieldSpec::Varint { bits, .. }) => {
          if wire_type != 0 {
            break;
          }
          let Ok((v, u)) = decode_varint(&body[pos..], bits) else {
            break;
          };
          pos += u;
          match tag {
            3 => out.after = Some(v as u32),
            6 => out.word = Some(v as u32),
            _ => unreachable!(),
          }
        }
        Some(FieldSpec::Bytes { .. }) => {
          if wire_type != 2 {
            break;
          }
          let Ok((len, u)) = decode_varint(&body[pos..], 32) else {
            break;
          };
          pos += u;
          let len = len as usize;
          if body.len() - pos < len {
            break;
          }
          let slice = body[pos..pos + len].to_vec();
          pos += len;
          match tag {
            10 => out.text = Some(slice),
            11 => out.flavors.push(slice),
            _ => unreachable!(),
          }
        }
        Some(FieldSpec::Yes) => unreachable!(),
      }
    }
    out
  }

  pub fn from_proto(w: AwayWords<'_>) -> Self {
    Self {
      after: w.after,
      word: w.word,
      text: w.text.map(|b| b.to_vec()),
      flavors: w.flavors.iter().map(|b| b.to_vec()).collect(),
    }
  }
}

pub fn model_read_end(body: &[u8]) -> Result<(), RecordError> {
  let _ = scan_records(body, RecordKind::End)?;
  Ok(())
}

// ---------------------------------------------------------------------------
// Generators for random valid model values
// ---------------------------------------------------------------------------

pub fn gen_model_kind(rng: &mut Rng) -> ModelKind {
  let idx = rng.gen_range(20);
  if idx < 17 {
    ModelKind::from_raw((idx + 1) as u8).unwrap()
  } else {
    // Unknown kind with MAY_PASS_OVER_BIT set and low 7 bits in 18..=127.
    let low = 18 + (rng.gen_range(127 - 18 + 1) as u8);
    ModelKind::Unknown(MAY_PASS_OVER_BIT | low)
  }
}

pub fn gen_model_header(rng: &mut Rng, form: Form, max_body: u32) -> ModelHeader {
  let kind = gen_model_kind(rng);
  let number = match form {
    Form::Pipe => Some(rng.gen_u64_interesting(62)),
    Form::Stream => None,
  };
  let length = match rng.gen_range(8) {
    0 => 0,
    1 => 1,
    2 => 127,
    3 => 128,
    4 => max_body,
    _ => rng.gen_u32_interesting() % (max_body + 1),
  };
  ModelHeader {
    kind,
    number,
    length,
  }
}

pub fn gen_model_topic_body(rng: &mut Rng, form: Form) -> ModelTopicBody {
  match form {
    Form::Pipe => match rng.gen_range(3) {
      0 => ModelTopicBody::Attach(rng.gen_u64_interesting(62)),
      1 => ModelTopicBody::Detach(rng.gen_u64_interesting(62)),
      _ => {
        let c = rng.gen_u32_interesting().max(1);
        ModelTopicBody::Lost(rng.gen_u64_interesting(62), NonZeroU32::new(c).unwrap())
      }
    },
    Form::Stream => ModelTopicBody::Stream(rng.gen_u64_interesting(62)),
  }
}

pub fn gen_model_method(rng: &mut Rng) -> Method {
  let tag = (rng.gen_u32_interesting() % ((1 << 29) - 1)).max(1);
  let root = match rng.gen_range(4) {
    0 => Root::Query,
    1 => Root::Mutation,
    2 => Root::Subscription,
    _ => Root::Push,
  };
  Method::new(tag, root).unwrap()
}

pub fn gen_model_path(rng: &mut Rng, allow_empty: bool, max_len: usize) -> Vec<u32> {
  let min_len = if allow_empty { 0 } else { 1 };
  let len = min_len + rng.gen_range(max_len.saturating_sub(min_len) + 1);
  (0..len).map(|_| rng.gen_u32_interesting().max(1)).collect()
}

pub fn gen_model_hole(rng: &mut Rng) -> ModelHole {
  ModelHole {
    into: gen_model_path(rng, false, 4),
    step: rng.gen_u32_interesting(),
    from: gen_model_path(rng, true, 4),
  }
}

pub fn gen_model_step(rng: &mut Rng) -> ModelStep {
  let hole_count = rng.gen_range(5);
  let holes = (0..hole_count)
    .map(|_| gen_model_hole(rng).encode())
    .collect();
  ModelStep {
    method: gen_model_method(rng).raw(),
    silent: rng.gen_bool(),
    holes,
  }
}

pub fn gen_model_head(rng: &mut Rng) -> ModelHead {
  let kind = rng.gen_range(3);
  let trace = if rng.gen_bool() {
    let len = match rng.gen_range(4) {
      0 => 25,
      1 => 0,
      2 => 24,
      _ => rng.gen_range(40),
    };
    Some((0..len).map(|_| rng.next_u8()).collect())
  } else {
    None
  };
  match kind {
    0 => {
      let lenient = rng.gen_bool();
      let one_way = !lenient && rng.gen_bool();
      ModelHead {
        what: ModelWhat::Method(gen_model_method(rng).raw()),
        left: rng.gen_bool().then(|| rng.gen_u64_interesting(64)),
        lenient,
        bare: rng.gen_bool(),
        one_way,
        for_whom: rng.gen_bool().then(|| rng.gen_bytes(32)),
        number: rng.gen_bool().then(|| rng.gen_u64_interesting(62)),
        trace,
      }
    }
    1 => ModelHead {
      what: ModelWhat::Blob {
        of: rng.gen_u64_interesting(62),
        item: if rng.gen_bool() {
          rng.gen_u32_interesting()
        } else {
          0
        },
        place: if rng.gen_bool() {
          rng.gen_u32_interesting()
        } else {
          0
        },
      },
      left: None,
      lenient: false,
      bare: false,
      one_way: false,
      for_whom: None,
      number: None,
      trace,
    },
    _ => {
      let step_count = 1 + rng.gen_range(5);
      let steps = (0..step_count)
        .map(|_| gen_model_step(rng).encode())
        .collect();
      ModelHead {
        what: ModelWhat::Chain(steps),
        left: rng.gen_bool().then(|| rng.gen_u64_interesting(64)),
        lenient: false,
        bare: false,
        one_way: false,
        for_whom: rng.gen_bool().then(|| rng.gen_bytes(24)),
        number: rng.gen_bool().then(|| rng.gen_u64_interesting(62)),
        trace,
      }
    }
  }
}

pub fn gen_model_hello(rng: &mut Rng, side: Side) -> ModelHello {
  let flavors = match side {
    Side::Client => {
      if rng.gen_bool() {
        vec![rng.gen_bytes(16)]
      } else {
        Vec::new()
      }
    }
    Side::Server => {
      let count = 1 + rng.gen_range(4);
      (0..count).map(|_| rng.gen_bytes(16)).collect()
    }
  };
  let calls = if rng.gen_bool() {
    let raw = rng.gen_u32_interesting();
    Some(match side {
      Side::Client => raw,
      Side::Server => raw.max(16),
    })
  } else {
    None
  };
  let min64k = |rng: &mut Rng| -> Option<u32> {
    rng
      .gen_bool()
      .then(|| rng.gen_u32_interesting().max(65_536))
  };
  let schema = if rng.gen_bool() {
    let len = match rng.gen_range(5) {
      0 => 8,
      1 => 32,
      2 => 7,
      3 => 33,
      _ => rng.gen_range(40),
    };
    Some((0..len).map(|_| rng.next_u8()).collect())
  } else {
    None
  };
  ModelHello {
    flavors,
    calls,
    room: min64k(rng),
    room_of_all: min64k(rng),
    room_of_blob: min64k(rng),
    item: min64k(rng),
    request: if side == Side::Server {
      min64k(rng)
    } else {
      None
    },
    blobs: rng.gen_bool().then(|| rng.gen_u32_interesting()),
    topics: if side == Side::Client && rng.gen_bool() {
      Some(rng.gen_u32_interesting())
    } else {
      None
    },
    can: rng.gen_bool().then(|| rng.gen_u64_interesting(64)),
    who: if side == Side::Client && rng.gen_bool() {
      Some(rng.gen_bytes(32))
    } else {
      None
    },
    until: if side == Side::Server && rng.gen_bool() {
      Some(rng.gen_u32_interesting())
    } else {
      None
    },
    schema,
  }
}

pub fn gen_model_failure(rng: &mut Rng) -> ModelFailure {
  let code = rng.gen_u32_interesting().max(1);
  let text = if rng.gen_bool() {
    match rng.gen_range(3) {
      0 => Some(b"readable message".to_vec()),
      1 => Some(vec![0xff, 0xfe]),
      _ => Some(rng.gen_bytes(48)),
    }
  } else {
    None
  };
  ModelFailure {
    code,
    not_begun: rng.gen_bool(),
    after: rng.gen_bool().then(|| rng.gen_u32_interesting()),
    field: rng.gen_bool().then(|| rng.gen_bytes(24)),
    member: rng.gen_bool().then(|| rng.gen_bytes(24)),
    word: rng.gen_bool().then(|| rng.gen_u32_interesting()),
    step: rng.gen_bool().then(|| rng.gen_u32_interesting()),
    hole: rng.gen_bool().then(|| rng.gen_u32_interesting()),
    error: rng.gen_bool().then(|| rng.gen_bytes(32)),
    text,
  }
}

pub fn gen_model_away_words(rng: &mut Rng) -> ModelAwayWords {
  let fcount = rng.gen_range(4);
  ModelAwayWords {
    after: rng.gen_bool().then(|| rng.gen_u32_interesting()),
    word: rng.gen_bool().then(|| rng.gen_u32_interesting()),
    text: rng.gen_bool().then(|| rng.gen_bytes(32)),
    flavors: (0..fcount).map(|_| rng.gen_bytes(16)).collect(),
  }
}

// ---------------------------------------------------------------------------
// Conversion helpers: Model -> graphrpc-proto types for write comparison
// ---------------------------------------------------------------------------

pub fn proto_encode_hello(m: &ModelHello, side: Side) -> Vec<u8> {
  let slice_refs: Vec<&[u8]> = m.flavors.iter().map(Vec::as_slice).collect();
  let hello = Hello {
    flavors: List::of(&slice_refs),
    calls: m.calls,
    room: m.room,
    room_of_all: m.room_of_all,
    room_of_blob: m.room_of_blob,
    item: m.item,
    request: m.request,
    blobs: m.blobs,
    topics: m.topics,
    can: m.can,
    who: m.who.as_deref(),
    until: m.until,
    schema: m.schema.as_deref(),
  };
  let mut buf = vec![0u8; hello.encoded_len()];
  let n = hello.write(side, &mut buf).expect("valid hello writes");
  assert_eq!(n, buf.len());
  buf
}

pub fn proto_encode_head(m: &ModelHead) -> Vec<u8> {
  let step_refs: Vec<&[u8]> = match &m.what {
    ModelWhat::Chain(steps) => steps.iter().map(Vec::as_slice).collect(),
    _ => Vec::new(),
  };
  let what = match &m.what {
    ModelWhat::Method(raw) => What::Method(Method::from_raw(*raw)),
    ModelWhat::Blob { of, item, place } => What::Blob(BlobPlace {
      of: Number::new(*of).unwrap(),
      item: *item,
      place: *place,
    }),
    ModelWhat::Chain(_) => What::Chain(List::of(&step_refs)),
  };
  let head = Head {
    what,
    left: m.left,
    lenient: m.lenient,
    bare: m.bare,
    one_way: m.one_way,
    for_whom: m.for_whom.as_deref(),
    number: m.number.map(|n| Number::new(n).unwrap()),
    trace: m.trace.as_deref(),
  };
  let mut buf = vec![0u8; head.encoded_len()];
  let n = head.write(&mut buf).expect("valid head writes");
  assert_eq!(n, buf.len());
  buf
}

pub fn proto_encode_step(m: &ModelStep) -> Vec<u8> {
  let hole_refs: Vec<&[u8]> = m.holes.iter().map(Vec::as_slice).collect();
  let step = Step {
    method: Method::from_raw(m.method),
    silent: m.silent,
    holes: List::of(&hole_refs),
  };
  let mut buf = vec![0u8; step.encoded_len()];
  let n = step.write(&mut buf).expect("valid step writes");
  assert_eq!(n, buf.len());
  buf
}

pub fn proto_encode_hole(m: &ModelHole) -> Vec<u8> {
  let into_bytes = model_encode_path(&m.into);
  let from_bytes = model_encode_path(&m.from);
  let hole = Hole {
    into: Path::read(&into_bytes).unwrap(),
    step: m.step,
    from: Path::read(&from_bytes).unwrap(),
  };
  let mut buf = vec![0u8; hole.encoded_len()];
  let n = hole.write(&mut buf).expect("valid hole writes");
  assert_eq!(n, buf.len());
  buf
}

pub fn proto_encode_failure(m: &ModelFailure) -> Vec<u8> {
  let failure = Failure {
    code: Code::from_raw(m.code),
    not_begun: m.not_begun,
    after: m.after,
    field: m.field.as_deref(),
    member: m.member.as_deref(),
    word: m.word,
    step: m.step,
    hole: m.hole,
    error: m.error.as_deref(),
    text: m.text.as_deref(),
  };
  let mut buf = vec![0u8; failure.encoded_len()];
  let n = failure.write(&mut buf).expect("valid failure writes");
  assert_eq!(n, buf.len());
  buf
}

pub fn proto_encode_away_words(m: &ModelAwayWords) -> Vec<u8> {
  let frefs: Vec<&[u8]> = m.flavors.iter().map(Vec::as_slice).collect();
  let words = AwayWords {
    after: m.after,
    word: m.word,
    text: m.text.as_deref(),
    flavors: List::of(&frefs),
  };
  let mut buf = vec![0u8; words.encoded_len()];
  let n = words.write(&mut buf).expect("valid away words write");
  assert_eq!(n, buf.len());
  buf
}

pub fn proto_encode_ping(payload: [u8; 8]) -> Vec<u8> {
  let mut buf = [0u8; Ping::LEN];
  let n = Ping::new(payload).write(&mut buf);
  buf[..n].to_vec()
}

pub fn proto_encode_pong(payload: [u8; 8]) -> Vec<u8> {
  let mut buf = [0u8; Pong::LEN];
  let n = Pong::new(payload).write(&mut buf);
  buf[..n].to_vec()
}

pub fn proto_encode_stop(code: u32) -> Vec<u8> {
  let mut buf = [0u8; Stop::MAX_LEN];
  let n = Stop::new(code).write(&mut buf);
  buf[..n].to_vec()
}

pub fn proto_encode_room(octets: NonZeroU32) -> Vec<u8> {
  let mut buf = [0u8; Room::MAX_LEN];
  let n = Room::new(octets).write(&mut buf);
  buf[..n].to_vec()
}
