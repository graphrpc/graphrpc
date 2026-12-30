//! Table-driven record reader, borrowed octet lists, and read errors.

use core::fmt;

use crate::frame::varint;

/// Error returned while reading record bodies (`HELLO`, `OPEN`, `FAIL`, `END`, steps, holes, and
/// paths).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum RecordError {
  /// Malformed varint, invalid tag or wire type, falling or duplicate tag, width overflow,
  /// trailing octets, or invalid field combination.
  Protocol,
  /// Unknown mandatory word below tag `64`.
  UnknownWord {
    /// Lowest unknown tag `< 64`.
    word: u32,
    /// Zero-based chain step index if the unknown word stood in a step or hole.
    step: Option<u32>,
    /// Zero-based hole index inside `step` if the unknown word stood in a hole.
    hole: Option<u32>,
  },
  /// Unsupported wire version at the start of `HELLO`.
  Version(u32),
}

impl fmt::Display for RecordError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match *self {
      Self::Protocol => f.write_str("protocol error in record body"),
      Self::UnknownWord {
        word,
        step: None,
        hole: None,
      } => write!(f, "unknown word {word}"),
      Self::UnknownWord {
        word,
        step: Some(step),
        hole: None,
      } => write!(f, "unknown word {word} in step {step}"),
      Self::UnknownWord {
        word,
        step: None,
        hole: Some(hole),
      } => write!(f, "unknown word {word} in hole {hole}"),
      Self::UnknownWord {
        word,
        step: Some(step),
        hole: Some(hole),
      } => write!(f, "unknown word {word} in step {step}, hole {hole}"),
      Self::Version(v) => write!(f, "unsupported wire version {v}"),
    }
  }
}

impl core::error::Error for RecordError {}

#[derive(Clone, Copy, Debug)]
enum ListRepr<'a> {
  Slices(&'a [&'a [u8]]),
  Wire { bytes: &'a [u8], tag: u32 },
}

/// A list of octet slices, either borrowed directly from wire records or given as a slice of
/// slices.
///
/// Two lists are equal when they yield equal octet slices in the same order.
#[derive(Clone, Copy, Debug)]
pub struct List<'a> {
  repr: ListRepr<'a>,
}

impl Default for List<'_> {
  fn default() -> Self {
    Self {
      repr: ListRepr::Slices(&[]),
    }
  }
}

impl<'a> List<'a> {
  /// Creates a [`List`] backed by caller-provided octet slices.
  pub const fn of(items: &'a [&'a [u8]]) -> Self {
    Self {
      repr: ListRepr::Slices(items),
    }
  }

  /// Creates a [`List`] over a pre-validated contiguous wire span of records carrying `tag`.
  pub(crate) const fn from_wire(bytes: &'a [u8], tag: u32) -> Self {
    Self {
      repr: ListRepr::Wire { bytes, tag },
    }
  }

  /// Returns `true` if this list contains no items.
  pub const fn is_empty(&self) -> bool {
    match self.repr {
      ListRepr::Slices(items) => items.is_empty(),
      ListRepr::Wire { bytes, .. } => bytes.is_empty(),
    }
  }

  /// Returns an iterator over the octet items of this list.
  pub fn iter(&self) -> ListIter<'a> {
    match self.repr {
      ListRepr::Slices(items) => ListIter {
        repr: ListIterRepr::Slices(items.iter()),
      },
      ListRepr::Wire { bytes, tag } => ListIter {
        repr: ListIterRepr::Wire { rest: bytes, tag },
      },
    }
  }
}

impl PartialEq for List<'_> {
  fn eq(&self, other: &Self) -> bool {
    self.iter().eq(other.iter())
  }
}

impl Eq for List<'_> {}

#[derive(Clone, Debug)]
enum ListIterRepr<'a> {
  Slices(core::slice::Iter<'a, &'a [u8]>),
  Wire { rest: &'a [u8], tag: u32 },
}

/// Iterator over the octet slices of a [`List`].
#[derive(Clone, Debug)]
pub struct ListIter<'a> {
  repr: ListIterRepr<'a>,
}

impl<'a> Iterator for ListIter<'a> {
  type Item = &'a [u8];

  fn next(&mut self) -> Option<Self::Item> {
    match &mut self.repr {
      ListIterRepr::Slices(iter) => iter.next().copied(),
      ListIterRepr::Wire { rest, tag } => {
        if rest.is_empty() {
          return None;
        }
        let Ok((id, id_len)) = decode_u32_exact(rest) else {
          *rest = &[];
          return None;
        };
        if (id >> 3) != *tag || (id & 7) != 2 {
          *rest = &[];
          return None;
        }
        let after_id = &rest[id_len..];
        let Ok((octets, len)) = decode_octets(after_id) else {
          *rest = &[];
          return None;
        };
        *rest = &after_id[len..];
        Some(octets)
      }
    }
  }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Shape {
  Yes,
  Number(u32),
  Octets,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Word {
  pub(crate) tag: u32,
  pub(crate) shape: Shape,
  pub(crate) list: bool,
}

impl Word {
  pub(crate) const fn new(tag: u32, shape: Shape, list: bool) -> Self {
    Self { tag, shape, list }
  }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Value<'a> {
  Yes,
  Number(u64),
  Octets(&'a [u8]),
}

pub(crate) struct Records<'a> {
  buf: &'a [u8],
  pos: usize,
  last: u32,
  words: &'static [Word],
  unknown: Option<u32>,
}

impl<'a> Records<'a> {
  pub(crate) const fn new(buf: &'a [u8], words: &'static [Word]) -> Self {
    Self {
      buf,
      pos: 0,
      last: 0,
      words,
      unknown: None,
    }
  }

  pub(crate) const fn unknown(&self) -> Option<u32> {
    self.unknown
  }

  pub(crate) fn slice(&self, start: usize, end: usize) -> &'a [u8] {
    &self.buf[start..end]
  }

  pub(crate) fn next_word(
    &mut self,
  ) -> Result<Option<(u32, Value<'a>, usize, usize)>, RecordError> {
    loop {
      if self.pos == self.buf.len() {
        return Ok(None);
      }

      let start = self.pos;
      let (id, id_len) = decode_u32_exact(&self.buf[self.pos..])?;
      self.pos += id_len;

      let tag = id >> 3;
      let wire_type = id & 7;
      if tag == 0 || (wire_type != 0 && wire_type != 2) || tag < self.last {
        return Err(RecordError::Protocol);
      }

      let mut found = None;
      let mut idx = 0;
      while idx < self.words.len() {
        if self.words[idx].tag == tag {
          found = Some(self.words[idx]);
          break;
        }
        idx += 1;
      }

      if let Some(word) = found {
        if tag == self.last && !word.list {
          return Err(RecordError::Protocol);
        }
        self.last = tag;

        let value = match word.shape {
          Shape::Yes => {
            if wire_type != 0 {
              return Err(RecordError::Protocol);
            }
            let (v, len) = decode_bits_exact(&self.buf[self.pos..], 32)?;
            if v != 1 {
              return Err(RecordError::Protocol);
            }
            self.pos += len;
            Value::Yes
          }
          Shape::Number(bits) => {
            if wire_type != 0 {
              return Err(RecordError::Protocol);
            }
            let (v, len) = decode_bits_exact(&self.buf[self.pos..], bits)?;
            self.pos += len;
            Value::Number(v)
          }
          Shape::Octets => {
            if wire_type != 2 {
              return Err(RecordError::Protocol);
            }
            let (octets, len) = decode_octets(&self.buf[self.pos..])?;
            self.pos += len;
            Value::Octets(octets)
          }
        };

        return Ok(Some((tag, value, start, self.pos)));
      }

      self.last = tag;
      match wire_type {
        0 => {
          let (_, len) = decode_bits_exact(&self.buf[self.pos..], 64)?;
          self.pos += len;
        }
        2 => {
          let (_, len) = decode_octets(&self.buf[self.pos..])?;
          self.pos += len;
        }
        _ => return Err(RecordError::Protocol),
      }

      if tag < 64 && self.unknown.is_none() {
        self.unknown = Some(tag);
      }
    }
  }
}

pub(crate) fn decode_bits_exact(input: &[u8], bits: u32) -> Result<(u64, usize), RecordError> {
  match varint::decode_bits(input, bits) {
    Ok(Some(pair)) => Ok(pair),
    Ok(None) | Err(_) => Err(RecordError::Protocol),
  }
}

pub(crate) fn decode_u32_exact(input: &[u8]) -> Result<(u32, usize), RecordError> {
  match varint::decode_u32(input) {
    Ok(Some(pair)) => Ok(pair),
    Ok(None) | Err(_) => Err(RecordError::Protocol),
  }
}

pub(crate) fn decode_octets(input: &[u8]) -> Result<(&[u8], usize), RecordError> {
  let (len, prefix) = decode_u32_exact(input)?;
  let len_usize = usize::try_from(len).map_err(|_| RecordError::Protocol)?;
  let end = prefix.checked_add(len_usize).ok_or(RecordError::Protocol)?;
  let octets = input.get(prefix..end).ok_or(RecordError::Protocol)?;
  Ok((octets, end))
}
