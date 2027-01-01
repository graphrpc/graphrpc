//! `FAIL`, `AWAY` trailing records, and `END` record readers and writers.

use super::{
  Code, List, RecordError, WriteError,
  read::{Records, Shape, Value, Word},
  write::{Sink, measure, write_checked},
};

const MAX_TEXT_LEN: usize = 1_024;

const FAILURE_WORDS: &[Word] = &[
  Word::new(1, Shape::Number(32), false),
  Word::new(2, Shape::Yes, false),
  Word::new(3, Shape::Number(32), false),
  Word::new(4, Shape::Octets, false),
  Word::new(5, Shape::Octets, false),
  Word::new(6, Shape::Number(32), false),
  Word::new(7, Shape::Number(32), false),
  Word::new(8, Shape::Number(32), false),
  Word::new(9, Shape::Octets, false),
  Word::new(10, Shape::Octets, false),
];

const AWAY_WORDS: &[Word] = &[
  Word::new(3, Shape::Number(32), false),
  Word::new(6, Shape::Number(32), false),
  Word::new(10, Shape::Octets, false),
  Word::new(11, Shape::Octets, true),
];

const END_WORDS: &[Word] = &[];

fn checked_text(raw: Option<&[u8]>) -> Option<&str> {
  raw
    .filter(|b| b.len() <= MAX_TEXT_LEN)
    .and_then(|b| core::str::from_utf8(b).ok())
}

/// Decoded or outgoing `FAIL` record body.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Failure<'a> {
  /// Non-zero status [`Code`] (tag `1`, required).
  pub code: Code,
  /// Set by the answering machine when no handler has begun this call (tag `2`).
  pub not_begun: bool,
  /// Backoff delay in milliseconds (tag `3`).
  pub after: Option<u32>,
  /// Raw selector octets naming affected fields (tag `4`).
  pub field: Option<&'a [u8]>,
  /// Raw argument member path octets (tag `5`).
  pub member: Option<&'a [u8]>,
  /// Unknown mandatory word tag reported for `UNKNOWN_WORD` (tag `6`).
  pub word: Option<u32>,
  /// Zero-based chain step index (tag `7`).
  pub step: Option<u32>,
  /// Zero-based hole index inside `step` (tag `8`).
  pub hole: Option<u32>,
  /// Schema-defined error payload octets for `Code::ERROR` (tag `9`).
  pub error: Option<&'a [u8]>,
  /// Raw human-readable text octets (tag `10`; validated by [`Failure::text`]).
  pub text: Option<&'a [u8]>,
}

impl Failure<'static> {
  /// Creates a [`Failure`] carrying `code` with all optional fields cleared.
  pub const fn new(code: Code) -> Self {
    Self {
      code,
      not_begun: false,
      after: None,
      field: None,
      member: None,
      word: None,
      step: None,
      hole: None,
      error: None,
      text: None,
    }
  }
}

impl<'a> Failure<'a> {
  /// Reads a `FAIL` record body, skipping all unknown words (including tags below `64`).
  ///
  /// # Errors
  ///
  /// Returns [`RecordError::Protocol`] if the body cannot be read, lacks `code`, or carries
  /// `code == 0`.
  pub fn read(body: &'a [u8]) -> Result<Self, RecordError> {
    let mut reader = Records::new(body, FAILURE_WORDS);
    let mut code: Option<Code> = None;
    let mut not_begun = false;
    let mut after: Option<u32> = None;
    let mut field: Option<&'a [u8]> = None;
    let mut member: Option<&'a [u8]> = None;
    let mut word: Option<u32> = None;
    let mut step: Option<u32> = None;
    let mut hole: Option<u32> = None;
    let mut error: Option<&'a [u8]> = None;
    let mut text: Option<&'a [u8]> = None;

    while let Some((tag, value, _, _)) = reader.next_word()? {
      match (tag, value) {
        (1, Value::Number(v)) => code = Some(Code::from_raw(v as u32)),
        (2, Value::Yes) => not_begun = true,
        (3, Value::Number(v)) => after = Some(v as u32),
        (4, Value::Octets(b)) => field = Some(b),
        (5, Value::Octets(b)) => member = Some(b),
        (6, Value::Number(v)) => word = Some(v as u32),
        (7, Value::Number(v)) => step = Some(v as u32),
        (8, Value::Number(v)) => hole = Some(v as u32),
        (9, Value::Octets(b)) => error = Some(b),
        (10, Value::Octets(b)) => text = Some(b),
        _ => return Err(RecordError::Protocol),
      }
    }

    let Some(code) = code else {
      return Err(RecordError::Protocol);
    };
    if code.raw() == 0 {
      return Err(RecordError::Protocol);
    }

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

  /// Reads `code` and `not_begun` of a body of which only the front may be there. Tags ascend, so
  /// nothing stands before these two.
  ///
  /// `None` when the front does not begin with a `code`, or `code == 0`.
  #[cfg(all(any(feature = "std", feature = "alloc"), target_has_atomic = "ptr"))]
  pub(crate) fn read_front(front: &[u8]) -> Option<(Code, bool)> {
    let mut reader = Records::new(front, FAILURE_WORDS);
    let Ok(Some((1, Value::Number(code), _, _))) = reader.next_word() else {
      return None;
    };
    let not_begun = matches!(reader.next_word(), Ok(Some((2, Value::Yes, _, _))));
    let code = Code::from_raw(code as u32);
    (code.raw() != 0).then_some((code, not_begun))
  }

  /// Returns `text` as `&str` when present, at most `1,024` octets, and valid UTF-8.
  pub fn text(&self) -> Option<&'a str> {
    checked_text(self.text)
  }

  /// Returns the exact encoded wire length in octets.
  pub fn encoded_len(&self) -> usize {
    measure(|sink| self.emit(sink))
  }

  /// Validates this failure (`code != 0`) and writes it into `out`.
  ///
  /// Writes nothing into `out` on error.
  ///
  /// # Errors
  ///
  /// - [`WriteError::Protocol`] if `self.code.raw() == 0`.
  /// - [`WriteError::TooLong`] if the encoded body exceeds `16,384` octets.
  /// - [`WriteError::NoRoom`] if `out` is shorter than [`Failure::encoded_len`].
  pub fn write(&self, out: &mut [u8]) -> Result<usize, WriteError> {
    let valid = self.code.raw() != 0;
    let len = self.encoded_len();
    write_checked(valid, len, out, |sink| self.emit(sink))
  }

  fn emit(&self, sink: &mut impl Sink) {
    sink.number(1, self.code.raw() as u64);
    if self.not_begun {
      sink.yes(2);
    }
    if let Some(after) = self.after {
      sink.number(3, after as u64);
    }
    if let Some(field) = self.field {
      sink.octets(4, field);
    }
    if let Some(member) = self.member {
      sink.octets(5, member);
    }
    if let Some(word) = self.word {
      sink.number(6, word as u64);
    }
    if let Some(step) = self.step {
      sink.number(7, step as u64);
    }
    if let Some(hole) = self.hole {
      sink.number(8, hole as u64);
    }
    if let Some(error) = self.error {
      sink.octets(9, error);
    }
    if let Some(text) = self.text {
      sink.octets(10, text);
    }
  }
}

/// Optional records standing behind the two leading numbers of an `AWAY` body.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AwayWords<'a> {
  /// Backoff delay in milliseconds (tag `3`).
  pub after: Option<u32>,
  /// Unknown mandatory word tag reported for `UNKNOWN_WORD` in `HELLO` (tag `6`).
  pub word: Option<u32>,
  /// Raw human-readable text octets (tag `10`; validated by [`AwayWords::text`]).
  pub text: Option<&'a [u8]>,
  /// Supported flavors listed by a server refusing `FLAVOR` (tag `11`).
  pub flavors: List<'a>,
}

impl<'a> AwayWords<'a> {
  /// Reads the trailing records of an `AWAY` body without failing.
  ///
  /// Any unknown record is skipped, and any unreadable record stops reading while keeping all
  /// words decoded before it.
  pub fn read(body: &'a [u8]) -> Self {
    let mut reader = Records::new(body, AWAY_WORDS);
    let mut words = Self::default();
    let mut flavor_span: Option<(usize, usize)> = None;

    while let Ok(Some((tag, value, start, end))) = reader.next_word() {
      match (tag, value) {
        (3, Value::Number(v)) => words.after = Some(v as u32),
        (6, Value::Number(v)) => words.word = Some(v as u32),
        (10, Value::Octets(b)) => words.text = Some(b),
        (11, Value::Octets(_)) => {
          flavor_span = Some(match flavor_span {
            Some((first, _)) => (first, end),
            None => (start, end),
          });
        }
        _ => break,
      }
    }

    if let Some((start, end)) = flavor_span {
      words.flavors = List::from_wire(reader.slice(start, end), 11);
    }

    words
  }

  /// Returns `text` as `&str` when present, at most `1,024` octets, and valid UTF-8.
  pub fn text(&self) -> Option<&'a str> {
    checked_text(self.text)
  }

  /// Returns the exact encoded wire length in octets.
  pub fn encoded_len(&self) -> usize {
    measure(|sink| self.emit(sink))
  }

  /// Writes these trailing `AWAY` words into `out`, leaving `out` unchanged on error.
  ///
  /// # Errors
  ///
  /// - [`WriteError::TooLong`] if the encoded records exceed `16,384` octets.
  /// - [`WriteError::NoRoom`] if `out` is shorter than [`AwayWords::encoded_len`].
  pub fn write(&self, out: &mut [u8]) -> Result<usize, WriteError> {
    let len = self.encoded_len();
    write_checked(true, len, out, |sink| self.emit(sink))
  }

  fn emit(&self, sink: &mut impl Sink) {
    if let Some(after) = self.after {
      sink.number(3, after as u64);
    }
    if let Some(word) = self.word {
      sink.number(6, word as u64);
    }
    if let Some(text) = self.text {
      sink.octets(10, text);
    }
    sink.list(11, self.flavors);
  }
}

/// Validates an `END` record body, skipping all unknown words and rejecting malformed records.
///
/// # Errors
///
/// Returns [`RecordError::Protocol`] if any record in `body` cannot be read.
pub fn read_end(body: &[u8]) -> Result<(), RecordError> {
  let mut reader = Records::new(body, END_WORDS);
  while reader.next_word()?.is_some() {}
  Ok(())
}
