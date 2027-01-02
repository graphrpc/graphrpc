//! `OPEN` head record body, methods, blob placement, chain steps, holes, and tag paths.

use core::fmt;

use crate::frame::Number;

use super::{
  List, RecordError, WriteError,
  read::{Records, Shape, Value, Word, decode_u32_exact},
  write::{Sink, measure, write_checked},
};

const TRACE_LEN: usize = 25;
const MAX_METHOD_TAG: u32 = (1u32 << 29) - 1;

#[derive(Clone, Copy)]
struct UnknownLoc {
  word: u32,
  step: Option<u32>,
  hole: Option<u32>,
}

impl UnknownLoc {
  const fn into_error(self) -> RecordError {
    RecordError::UnknownWord {
      word: self.word,
      step: self.step,
      hole: self.hole,
    }
  }
}

struct StepParts<'a> {
  step: Option<Step<'a>>,
  unknown: Option<UnknownLoc>,
}

const HEAD_WORDS: &[Word] = &[
  Word::new(1, Shape::Number(32), false),
  Word::new(2, Shape::Number(64), false),
  Word::new(3, Shape::Yes, false),
  Word::new(4, Shape::Yes, false),
  Word::new(5, Shape::Yes, false),
  Word::new(6, Shape::Octets, false),
  Word::new(7, Shape::Number(62), false),
  Word::new(8, Shape::Number(62), false),
  Word::new(9, Shape::Number(32), false),
  Word::new(10, Shape::Number(32), false),
  Word::new(11, Shape::Octets, true),
  Word::new(64, Shape::Octets, false),
];

const STEP_WORDS: &[Word] = &[
  Word::new(1, Shape::Number(32), false),
  Word::new(2, Shape::Yes, false),
  Word::new(3, Shape::Octets, true),
];

const HOLE_WORDS: &[Word] = &[
  Word::new(1, Shape::Octets, false),
  Word::new(2, Shape::Number(32), false),
  Word::new(3, Shape::Octets, false),
];

/// Root operation kind encoded in the low two bits of a [`Method`].
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum Root {
  /// Query root (`0`).
  Query = 0,
  /// Mutation root (`1`).
  Mutation = 1,
  /// Subscription root (`2`).
  Subscription = 2,
  /// Server push root (`3`).
  Push = 3,
}

/// Wire method identifier packing `tag << 2 | root` into a 32-bit number.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct Method {
  raw: u32,
}

impl Method {
  /// Creates a [`Method`] from a non-zero 29-bit `tag` and [`Root`].
  ///
  /// Returns `None` if `tag == 0` or `tag >= 2^29`.
  pub const fn new(tag: u32, root: Root) -> Option<Self> {
    if tag == 0 || tag > MAX_METHOD_TAG {
      return None;
    }
    Some(Self {
      raw: (tag << 2) | (root as u32),
    })
  }

  /// Wraps any raw 32-bit wire value as a [`Method`].
  pub const fn from_raw(raw: u32) -> Self {
    Self { raw }
  }

  /// Returns the raw 32-bit wire encoding (`tag << 2 | root`).
  pub const fn raw(self) -> u32 {
    self.raw
  }

  /// Returns the method tag (`raw >> 2`).
  pub const fn tag(self) -> u32 {
    self.raw >> 2
  }

  /// Returns the [`Root`] operation kind (`raw & 3`).
  pub const fn root(self) -> Root {
    match self.raw & 3 {
      0 => Root::Query,
      1 => Root::Mutation,
      2 => Root::Subscription,
      _ => Root::Push,
    }
  }
}

/// Validated sequence of non-zero 32-bit varint field tags used in [`Hole::into`] and
/// [`Hole::from`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Hash)]
pub struct Path<'a> {
  bytes: &'a [u8],
}

impl<'a> Path<'a> {
  /// Empty path (representing the answer itself in [`Hole::from`]).
  pub const EMPTY: Path<'static> = Path { bytes: &[] };

  /// Reads and validates a path of canonical non-zero 32-bit varint tags.
  ///
  /// # Errors
  ///
  /// Returns [`RecordError::Protocol`] if any varint is truncated, non-canonical, overflows 32
  /// bits, or equals `0`.
  pub fn read(octets: &'a [u8]) -> Result<Self, RecordError> {
    let mut rest = octets;
    while !rest.is_empty() {
      let (tag, len) = decode_u32_exact(rest)?;
      if tag == 0 {
        return Err(RecordError::Protocol);
      }
      rest = &rest[len..];
    }
    Ok(Self { bytes: octets })
  }

  /// Returns the raw validated path octets.
  pub const fn as_bytes(&self) -> &'a [u8] {
    self.bytes
  }

  /// Returns `true` if this path contains zero tags.
  pub const fn is_empty(&self) -> bool {
    self.bytes.is_empty()
  }

  /// Returns an iterator over the 32-bit tags in this path.
  pub const fn iter(&self) -> PathIter<'a> {
    PathIter { rest: self.bytes }
  }
}

/// Iterator over the 32-bit field tags in a [`Path`].
#[derive(Clone, Debug)]
pub struct PathIter<'a> {
  rest: &'a [u8],
}

impl Iterator for PathIter<'_> {
  type Item = u32;

  fn next(&mut self) -> Option<Self::Item> {
    if self.rest.is_empty() {
      return None;
    }
    let Ok((tag, len)) = decode_u32_exact(self.rest) else {
      self.rest = &[];
      return None;
    };
    self.rest = &self.rest[len..];
    Some(tag)
  }
}

/// Identifies which call or push, item index, and place a blob belongs to.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct BlobPlace {
  /// Call or push number that owns this blob (62 bits).
  pub of: Number,
  /// Zero-based item index in that direction (`0` when omitted).
  pub item: u32,
  /// Zero-based blob place within that item (`0` when omitted).
  pub place: u32,
}

/// Primary subject of an `OPEN` head: a single method, a blob attachment, or a chain of steps.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum What<'a> {
  /// Single call or push opening a [`Method`].
  Method(Method),
  /// Blob attached to an existing call or push.
  Blob(BlobPlace),
  /// Chain of steps whose list items are raw encoded [`Step`] bodies.
  Chain(List<'a>),
}

/// Decoded or outgoing `OPEN` frame head.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Head<'a> {
  /// Subject of the `OPEN`: method, blob placement, or chain steps.
  pub what: What<'a>,
  /// Remaining deadline in milliseconds (64 bits).
  pub left: Option<u64>,
  /// Whether unknown fields may be omitted and reported rather than failing the call.
  pub lenient: bool,
  /// Whether the call runs without its own per-call room.
  pub bare: bool,
  /// Whether no answer is wanted (one-way mutation).
  pub one_way: bool,
  /// Application-defined subject for whom the call is made.
  pub for_whom: Option<&'a [u8]>,
  /// Call number carried inside `OPEN` on dedicated per-call streams (62 bits).
  pub number: Option<Number>,
  /// Optional trace context octets (tag `64`; valid when `25` octets).
  pub trace: Option<&'a [u8]>,
}

/// Prints whether the head says for whom the call is, and never who that is.
impl fmt::Debug for Head<'_> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Head")
      .field("what", &self.what)
      .field("left", &self.left)
      .field("lenient", &self.lenient)
      .field("bare", &self.bare)
      .field("one_way", &self.one_way)
      .field("for_whom", &self.for_whom.map(|_| ".."))
      .field("number", &self.number)
      .field("trace", &self.trace)
      .finish()
  }
}

impl Head<'static> {
  /// Creates a [`Head`] opening `method` with all optional fields cleared.
  pub const fn of(method: Method) -> Self {
    Self {
      what: What::Method(method),
      left: None,
      lenient: false,
      bare: false,
      one_way: false,
      for_whom: None,
      number: None,
      trace: None,
    }
  }
}

impl<'a> Head<'a> {
  /// Reads an `OPEN` head body, validating all steps, holes, and paths before reporting unknown
  /// mandatory words or field-combination errors.
  ///
  /// # Errors
  ///
  /// - [`RecordError::Protocol`] if syntax, varints, paths, or field combinations are invalid.
  /// - [`RecordError::UnknownWord`] if an unknown tag `< 64` appears in the head, a step, or a
  ///   hole (head before steps, earlier steps before later ones, a step before its holes).
  pub fn read(body: &'a [u8]) -> Result<Self, RecordError> {
    let mut reader = Records::new(body, HEAD_WORDS);

    let mut method: Option<Method> = None;
    let mut left: Option<u64> = None;
    let mut lenient = false;
    let mut bare = false;
    let mut one_way = false;
    let mut for_whom: Option<&'a [u8]> = None;
    let mut number: Option<Number> = None;
    let mut blob_of: Option<Number> = None;
    let mut item: Option<u32> = None;
    let mut place: Option<u32> = None;
    let mut trace: Option<&'a [u8]> = None;

    let mut steps_span: Option<(usize, usize)> = None;
    let mut step_index: u32 = 0;
    let mut steps_valid = true;
    let mut first_child_unknown: Option<UnknownLoc> = None;

    while let Some((tag, value, start, end)) = reader.next_word()? {
      match (tag, value) {
        (1, Value::Number(v)) => method = Some(Method::from_raw(v as u32)),
        (2, Value::Number(v)) => left = Some(v),
        (3, Value::Yes) => lenient = true,
        (4, Value::Yes) => bare = true,
        (5, Value::Yes) => one_way = true,
        (6, Value::Octets(b)) => for_whom = Some(b),
        (7, Value::Number(v)) => {
          number = Some(Number::new(v).map_err(|_| RecordError::Protocol)?);
        }
        (8, Value::Number(v)) => {
          blob_of = Some(Number::new(v).map_err(|_| RecordError::Protocol)?);
        }
        (9, Value::Number(v)) => item = Some(v as u32),
        (10, Value::Number(v)) => place = Some(v as u32),
        (11, Value::Octets(step_bytes)) => {
          let parts = Step::read_parts(step_bytes, Some(step_index))?;
          if parts.step.is_none() {
            steps_valid = false;
          }
          if first_child_unknown.is_none() {
            first_child_unknown = parts.unknown;
          }
          step_index = step_index.checked_add(1).ok_or(RecordError::Protocol)?;
          steps_span = Some(match steps_span {
            Some((first, _)) => (first, end),
            None => (start, end),
          });
        }
        (64, Value::Octets(b)) => trace = Some(b),
        _ => return Err(RecordError::Protocol),
      }
    }

    if let Some(word) = reader.unknown() {
      return Err(RecordError::UnknownWord {
        word,
        step: None,
        hole: None,
      });
    }

    if let Some(loc) = first_child_unknown {
      return Err(loc.into_error());
    }

    let has_method = method.is_some();
    let has_blob = blob_of.is_some();
    let has_chain = steps_span.is_some();
    let subject_count = usize::from(has_method) + usize::from(has_blob) + usize::from(has_chain);
    if subject_count != 1 {
      return Err(RecordError::Protocol);
    }

    if !has_blob && (item.is_some() || place.is_some()) {
      return Err(RecordError::Protocol);
    }

    if has_chain && !steps_valid {
      return Err(RecordError::Protocol);
    }

    let what = if let Some(m) = method {
      What::Method(m)
    } else if let Some(of) = blob_of {
      What::Blob(BlobPlace {
        of,
        item: item.unwrap_or(0),
        place: place.unwrap_or(0),
      })
    } else {
      let (start, end) = steps_span.ok_or(RecordError::Protocol)?;
      What::Chain(List::from_wire(reader.slice(start, end), 11))
    };

    let head = Self {
      what,
      left,
      lenient,
      bare,
      one_way,
      for_whom,
      number,
      trace,
    };

    if !head.combinations_valid() {
      return Err(RecordError::Protocol);
    }

    Ok(head)
  }

  /// Returns the 25-octet W3C trace context if `trace` is present and has length `25`.
  pub fn trace(&self) -> Option<&'a [u8; TRACE_LEN]> {
    self.trace.and_then(|b| b.try_into().ok())
  }

  /// Returns the exact encoded wire length in octets.
  pub fn encoded_len(&self) -> usize {
    measure(|sink| self.emit(sink))
  }

  /// Validates this head (including every step in a chain) and writes it into `out`.
  ///
  /// Writes nothing into `out` on error.
  ///
  /// # Errors
  ///
  /// - [`WriteError::Protocol`] if field combinations or any chain step are invalid.
  /// - [`WriteError::TooLong`] if the encoded body exceeds `16,384` octets.
  /// - [`WriteError::NoRoom`] if `out` is shorter than [`Head::encoded_len`].
  pub fn write(&self, out: &mut [u8]) -> Result<usize, WriteError> {
    let mut valid = self.combinations_valid();
    if valid && let What::Chain(steps) = self.what {
      if steps.is_empty() {
        valid = false;
      } else {
        for step_bytes in steps.iter() {
          if Step::read(step_bytes).is_err() {
            valid = false;
            break;
          }
        }
      }
    }

    let len = self.encoded_len();
    write_checked(valid, len, out, |sink| self.emit(sink))
  }

  fn combinations_valid(&self) -> bool {
    if self.lenient && self.one_way {
      return false;
    }

    match self.what {
      What::Method(_) => true,
      What::Blob(_) => {
        self.left.is_none()
          && !self.lenient
          && !self.bare
          && !self.one_way
          && self.for_whom.is_none()
          && self.number.is_none()
      }
      What::Chain(_) => !self.lenient && !self.bare && !self.one_way,
    }
  }

  fn emit(&self, sink: &mut impl Sink) {
    if let What::Method(method) = self.what {
      sink.number(1, method.raw() as u64);
    }
    if let Some(left) = self.left {
      sink.number(2, left);
    }
    if self.lenient {
      sink.yes(3);
    }
    if self.bare {
      sink.yes(4);
    }
    if self.one_way {
      sink.yes(5);
    }
    if let Some(for_whom) = self.for_whom {
      sink.octets(6, for_whom);
    }
    if let Some(number) = self.number {
      sink.number(7, number.get());
    }
    if let What::Blob(blob) = self.what {
      sink.number(8, blob.of.get());
      if blob.item != 0 {
        sink.number(9, blob.item as u64);
      }
      if blob.place != 0 {
        sink.number(10, blob.place as u64);
      }
    }
    if let What::Chain(steps) = self.what {
      sink.list(11, steps);
    }
    if let Some(trace) = self.trace {
      sink.octets(64, trace);
    }
  }
}

/// One step inside a chained `OPEN` head (tag `11`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Step<'a> {
  /// Method invoked by this step (tag `1`, required).
  pub method: Method,
  /// Whether this step's answer is omitted from the stream (tag `2`).
  pub silent: bool,
  /// List of raw encoded [`Hole`] bodies binding earlier step outputs into this step (tag `3`).
  pub holes: List<'a>,
}

impl<'a> Step<'a> {
  /// Reads a [`Step`] body along with all of its [`Hole`] records, validating all holes and paths
  /// before reporting unknown mandatory words, and reporting unknown mandatory words before
  /// missing-word errors.
  ///
  /// When reporting [`RecordError::UnknownWord`], `step` is left `None`.
  ///
  /// # Errors
  ///
  /// - [`RecordError::Protocol`] if the step or any hole/path is malformed or lacks required words.
  /// - [`RecordError::UnknownWord`] if an unknown tag `< 64` appears in the step or a hole (the
  ///   step before its holes, earlier holes before later ones).
  pub fn read(body: &'a [u8]) -> Result<Self, RecordError> {
    let parts = Self::read_parts(body, None)?;
    if let Some(loc) = parts.unknown {
      return Err(loc.into_error());
    }
    parts.step.ok_or(RecordError::Protocol)
  }

  /// Returns the exact encoded wire length in octets.
  pub fn encoded_len(&self) -> usize {
    measure(|sink| self.emit(sink))
  }

  /// Validates this step (including every hole) and writes it into `out`.
  ///
  /// Writes nothing into `out` on error.
  ///
  /// # Errors
  ///
  /// - [`WriteError::Protocol`] if any hole is invalid.
  /// - [`WriteError::TooLong`] if the encoded body exceeds `16,384` octets.
  /// - [`WriteError::NoRoom`] if `out` is shorter than [`Step::encoded_len`].
  pub fn write(&self, out: &mut [u8]) -> Result<usize, WriteError> {
    let mut valid = true;
    for hole_bytes in self.holes.iter() {
      if Hole::read(hole_bytes).is_err() {
        valid = false;
        break;
      }
    }
    let len = self.encoded_len();
    write_checked(valid, len, out, |sink| self.emit(sink))
  }

  fn read_parts(body: &'a [u8], step_index: Option<u32>) -> Result<StepParts<'a>, RecordError> {
    let mut reader = Records::new(body, STEP_WORDS);
    let mut method: Option<Method> = None;
    let mut silent = false;
    let mut holes_span: Option<(usize, usize)> = None;
    let mut hole_index: u32 = 0;
    let mut holes_valid = true;
    let mut first_hole_unknown: Option<UnknownLoc> = None;

    while let Some((tag, value, start, end)) = reader.next_word()? {
      match (tag, value) {
        (1, Value::Number(v)) => method = Some(Method::from_raw(v as u32)),
        (2, Value::Yes) => silent = true,
        (3, Value::Octets(hole_bytes)) => {
          let (hole_opt, hole_unknown) = Hole::read_parts(hole_bytes)?;
          if hole_opt.is_none() {
            holes_valid = false;
          }
          if first_hole_unknown.is_none()
            && let Some(word) = hole_unknown
          {
            first_hole_unknown = Some(UnknownLoc {
              word,
              step: step_index,
              hole: Some(hole_index),
            });
          }
          hole_index = hole_index.checked_add(1).ok_or(RecordError::Protocol)?;
          holes_span = Some(match holes_span {
            Some((first, _)) => (first, end),
            None => (start, end),
          });
        }
        _ => return Err(RecordError::Protocol),
      }
    }

    let unknown = reader
      .unknown()
      .map(|word| UnknownLoc {
        word,
        step: step_index,
        hole: None,
      })
      .or(first_hole_unknown);

    let step = match (method, holes_valid) {
      (Some(method), true) => {
        let holes = match holes_span {
          Some((start, end)) => List::from_wire(reader.slice(start, end), 3),
          None => List::default(),
        };
        Some(Self {
          method,
          silent,
          holes,
        })
      }
      _ => None,
    };

    Ok(StepParts { step, unknown })
  }

  fn emit(&self, sink: &mut impl Sink) {
    sink.number(1, self.method.raw() as u64);
    if self.silent {
      sink.yes(2);
    }
    sink.list(3, self.holes);
  }
}

/// One argument binding inside a chain [`Step`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Hole<'a> {
  /// Non-empty field path into this step's arguments (tag `1`).
  pub into: Path<'a>,
  /// Zero-based index of the earlier step whose answer supplies the value (tag `2`).
  pub step: u32,
  /// Field path inside the referenced step's answer (tag `3`; may be empty for the answer itself).
  pub from: Path<'a>,
}

impl<'a> Hole<'a> {
  /// Reads a [`Hole`] body and validates both [`Path`] fields before reporting unknown mandatory
  /// words, and reports unknown mandatory words before missing-field or empty-`into` errors.
  ///
  /// # Errors
  ///
  /// - [`RecordError::Protocol`] if the body or either path is malformed, any field is missing, or
  ///   `into` is empty.
  /// - [`RecordError::UnknownWord`] if an unknown tag `< 64` appears in a syntactically valid
  ///   body.
  pub fn read(body: &'a [u8]) -> Result<Self, RecordError> {
    let (hole, unknown) = Self::read_parts(body)?;
    if let Some(word) = unknown {
      return Err(RecordError::UnknownWord {
        word,
        step: None,
        hole: None,
      });
    }
    hole.ok_or(RecordError::Protocol)
  }

  /// Returns the exact encoded wire length in octets.
  pub fn encoded_len(&self) -> usize {
    measure(|sink| self.emit(sink))
  }

  /// Validates this hole (`into` non-empty and both paths well-formed) and writes it into `out`.
  ///
  /// Writes nothing into `out` on error.
  ///
  /// # Errors
  ///
  /// - [`WriteError::Protocol`] if `into` is empty or either path is invalid.
  /// - [`WriteError::TooLong`] if the encoded body exceeds `16,384` octets.
  /// - [`WriteError::NoRoom`] if `out` is shorter than [`Hole::encoded_len`].
  pub fn write(&self, out: &mut [u8]) -> Result<usize, WriteError> {
    let valid = !self.into.is_empty()
      && Path::read(self.into.as_bytes()).is_ok()
      && Path::read(self.from.as_bytes()).is_ok();
    let len = self.encoded_len();
    write_checked(valid, len, out, |sink| self.emit(sink))
  }

  fn read_parts(body: &'a [u8]) -> Result<(Option<Self>, Option<u32>), RecordError> {
    let mut reader = Records::new(body, HOLE_WORDS);
    let mut into: Option<Path<'a>> = None;
    let mut step: Option<u32> = None;
    let mut from: Option<Path<'a>> = None;

    while let Some((tag, value, _, _)) = reader.next_word()? {
      match (tag, value) {
        (1, Value::Octets(b)) => into = Some(Path::read(b)?),
        (2, Value::Number(v)) => step = Some(v as u32),
        (3, Value::Octets(b)) => from = Some(Path::read(b)?),
        _ => return Err(RecordError::Protocol),
      }
    }

    let hole = match (into, step, from) {
      (Some(into), Some(step), Some(from)) if !into.is_empty() => Some(Self { into, step, from }),
      _ => None,
    };

    Ok((hole, reader.unknown()))
  }

  fn emit(&self, sink: &mut impl Sink) {
    sink.octets(1, self.into.as_bytes());
    sink.number(2, self.step as u64);
    sink.octets(3, self.from.as_bytes());
  }
}
