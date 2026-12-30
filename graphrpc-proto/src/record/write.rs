//! Single-path record length measurement and slice writing.

use core::fmt;

use crate::frame::{MAX_BODY, varint};

use super::List;

/// Error returned while writing a record body into an output slice.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum WriteError {
  /// The caller's output slice is shorter than the encoded body.
  NoRoom,
  /// The encoded body exceeds [`MAX_BODY`] (16,384 octets).
  TooLong,
  /// The struct violates a wire field-combination or minimum-value rule.
  Protocol,
}

impl fmt::Display for WriteError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let text = match self {
      Self::NoRoom => "output slice is too short for encoded record body",
      Self::TooLong => "encoded record body exceeds 16 KiB wire limit",
      Self::Protocol => "record body violates wire rules",
    };
    f.write_str(text)
  }
}

impl core::error::Error for WriteError {}

pub(crate) trait Sink {
  fn varint(&mut self, value: u64);

  fn bytes(&mut self, bytes: &[u8]);

  fn yes(&mut self, tag: u32) {
    self.varint((tag as u64) << 3);
    self.varint(1);
  }

  fn number(&mut self, tag: u32, value: u64) {
    self.varint((tag as u64) << 3);
    self.varint(value);
  }

  fn octets(&mut self, tag: u32, bytes: &[u8]) {
    self.varint(((tag as u64) << 3) | 2);
    self.varint(bytes.len() as u64);
    self.bytes(bytes);
  }

  fn list(&mut self, tag: u32, list: List<'_>) {
    for item in list.iter() {
      self.octets(tag, item);
    }
  }
}

pub(crate) struct Counter {
  len: usize,
}

impl Counter {
  pub(crate) const fn new() -> Self {
    Self { len: 0 }
  }

  pub(crate) const fn len(&self) -> usize {
    self.len
  }
}

impl Sink for Counter {
  fn varint(&mut self, value: u64) {
    self.len = self.len.saturating_add(varint::encoded_len_u64(value));
  }

  fn bytes(&mut self, bytes: &[u8]) {
    self.len = self.len.saturating_add(bytes.len());
  }
}

pub(crate) struct SliceSink<'a> {
  out: &'a mut [u8],
  pos: usize,
}

impl<'a> SliceSink<'a> {
  pub(crate) fn new(out: &'a mut [u8]) -> Self {
    Self { out, pos: 0 }
  }

  pub(crate) const fn pos(&self) -> usize {
    self.pos
  }
}

impl Sink for SliceSink<'_> {
  fn varint(&mut self, mut value: u64) {
    loop {
      let byte = (value & 0x7f) as u8;
      value >>= 7;
      if value == 0 {
        self.out[self.pos] = byte;
        self.pos += 1;
        return;
      }
      self.out[self.pos] = byte | 0x80;
      self.pos += 1;
    }
  }

  fn bytes(&mut self, bytes: &[u8]) {
    let end = self.pos + bytes.len();
    self.out[self.pos..end].copy_from_slice(bytes);
    self.pos = end;
  }
}

pub(crate) fn measure(emit: impl FnOnce(&mut Counter)) -> usize {
  let mut counter = Counter::new();
  emit(&mut counter);
  counter.len()
}

pub(crate) fn write_checked(
  valid: bool,
  encoded_len: usize,
  out: &mut [u8],
  emit: impl FnOnce(&mut SliceSink<'_>),
) -> Result<usize, WriteError> {
  if !valid {
    return Err(WriteError::Protocol);
  }
  if encoded_len > MAX_BODY as usize {
    return Err(WriteError::TooLong);
  }
  if out.len() < encoded_len {
    return Err(WriteError::NoRoom);
  }
  let mut sink = SliceSink::new(out);
  emit(&mut sink);
  Ok(sink.pos())
}
