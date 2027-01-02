//! `HELLO` handshake record body and negotiated minimum limits.

use core::fmt;

use crate::frame::Side;

use super::{
  List, RecordError, WriteError,
  read::{Records, Shape, Value, Word, decode_u32_exact},
  write::{Sink, measure, write_checked},
};

const MIN_SERVER_CALLS: u32 = 16;
const MIN_LIMIT: u32 = 65_536;
const MIN_FINGERPRINT_LEN: usize = 8;
const MAX_FINGERPRINT_LEN: usize = 32;

const HELLO_WORDS: &[Word] = &[
  Word::new(1, Shape::Octets, true),
  Word::new(2, Shape::Number(32), false),
  Word::new(3, Shape::Number(32), false),
  Word::new(4, Shape::Number(32), false),
  Word::new(5, Shape::Number(32), false),
  Word::new(6, Shape::Number(32), false),
  Word::new(7, Shape::Number(32), false),
  Word::new(8, Shape::Number(32), false),
  Word::new(9, Shape::Number(32), false),
  Word::new(10, Shape::Number(64), false),
  Word::new(11, Shape::Octets, false),
  Word::new(12, Shape::Number(32), false),
  Word::new(64, Shape::Octets, false),
];

/// Decoded or outgoing `HELLO` record body (wire version `1` plus records).
///
/// Its `Debug` output says whether there are credentials in [`Hello::who`], and never the credentials.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct Hello<'a> {
  /// Connection flavor (at most one from the client; one or more from the server).
  pub flavors: List<'a>,
  /// Concurrent calls allowed towards this side (`>= 16` from server; `>= 0` from client).
  pub calls: Option<u32>,
  /// Initial flow-control room of a new call towards this side (`>= 65,536`).
  pub room: Option<u32>,
  /// Connection-wide flow-control room towards this side (`>= 65,536`).
  pub room_of_all: Option<u32>,
  /// Initial flow-control room of a new blob towards this side (`>= 65,536`).
  pub room_of_blob: Option<u32>,
  /// Largest item accepted by this side (`>= 65,536`).
  pub item: Option<u32>,
  /// Largest first item of a call accepted by the server (`>= 65,536`, server only).
  pub request: Option<u32>,
  /// Concurrent blobs allowed towards this side.
  pub blobs: Option<u32>,
  /// Concurrent topics the client can hear at once (client only).
  pub topics: Option<u32>,
  /// 64-bit capability bitmask.
  pub can: Option<u64>,
  /// Application-defined credentials (client only).
  pub who: Option<&'a [u8]>,
  /// Credential lifetime in seconds (server only).
  pub until: Option<u32>,
  /// Optional schema fingerprint octets (tag `64`; valid when `8..=32` octets).
  pub schema: Option<&'a [u8]>,
}

impl fmt::Debug for Hello<'_> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    // Every field is named here, so that a new one is not forgotten.
    let Self {
      flavors,
      calls,
      room,
      room_of_all,
      room_of_blob,
      item,
      request,
      blobs,
      topics,
      can,
      who,
      until,
      schema,
    } = self;
    f.debug_struct("Hello")
      .field("flavors", flavors)
      .field("calls", calls)
      .field("room", room)
      .field("room_of_all", room_of_all)
      .field("room_of_blob", room_of_blob)
      .field("item", item)
      .field("request", request)
      .field("blobs", blobs)
      .field("topics", topics)
      .field("can", can)
      .field("who", &who.map(|_| ".."))
      .field("until", until)
      .field("schema", schema)
      .finish()
  }
}

/// What a side takes: its advertised limits, with wire minimums where a field was omitted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Takes {
  /// Concurrent calls allowed towards this side (`16` default for server, `0` for client).
  pub calls: u32,
  /// Initial room of a new call (`65,536` default).
  pub room: u32,
  /// Connection-wide room (`65,536` default).
  pub room_of_all: u32,
  /// Initial room of a new blob (`65,536` default).
  pub room_of_blob: u32,
  /// Largest accepted item (`65,536` default).
  pub item: u32,
  /// Largest accepted first item (`65,536` default).
  pub request: u32,
  /// Concurrent blobs allowed (`0` default).
  pub blobs: u32,
  /// Concurrent topics heard (`0` default).
  pub topics: u32,
  /// 64-bit capability bitmask (`0` default).
  pub can: u64,
}

impl<'a> Hello<'a> {
  /// Wire version spoken by this codec (`1`).
  pub const VERSION: u32 = 1;

  /// Reads a `HELLO` body sent by `from`, validating record syntax before reporting unknown
  /// mandatory words, and reporting unknown mandatory words before side or minimum-rule errors.
  ///
  /// # Errors
  ///
  /// - [`RecordError::Version`] if the leading version varint is valid and not `1`.
  /// - [`RecordError::Protocol`] if the body is malformed or breaks side/minimum rules.
  /// - [`RecordError::UnknownWord`] if an unknown tag below `64` appears in a syntactically valid
  ///   body.
  pub fn read(body: &'a [u8], from: Side) -> Result<Self, RecordError> {
    let (version, ver_len) = decode_u32_exact(body)?;
    if version != Self::VERSION {
      return Err(RecordError::Version(version));
    }

    let mut reader = Records::new(&body[ver_len..], HELLO_WORDS);
    let mut hello = Self::default();
    let mut flavor_span: Option<(usize, usize)> = None;
    let mut flavor_count: usize = 0;

    while let Some((tag, value, start, end)) = reader.next_word()? {
      match (tag, value) {
        (1, Value::Octets(_)) => {
          flavor_count += 1;
          flavor_span = Some(match flavor_span {
            Some((first, _)) => (first, end),
            None => (start, end),
          });
        }
        (2, Value::Number(v)) => hello.calls = Some(v as u32),
        (3, Value::Number(v)) => hello.room = Some(v as u32),
        (4, Value::Number(v)) => hello.room_of_all = Some(v as u32),
        (5, Value::Number(v)) => hello.room_of_blob = Some(v as u32),
        (6, Value::Number(v)) => hello.item = Some(v as u32),
        (7, Value::Number(v)) => hello.request = Some(v as u32),
        (8, Value::Number(v)) => hello.blobs = Some(v as u32),
        (9, Value::Number(v)) => hello.topics = Some(v as u32),
        (10, Value::Number(v)) => hello.can = Some(v),
        (11, Value::Octets(b)) => hello.who = Some(b),
        (12, Value::Number(v)) => hello.until = Some(v as u32),
        (64, Value::Octets(b)) => hello.schema = Some(b),
        _ => return Err(RecordError::Protocol),
      }
    }

    if let Some((start, end)) = flavor_span {
      hello.flavors = List::from_wire(reader.slice(start, end), 1);
    }

    if let Some(word) = reader.unknown() {
      return Err(RecordError::UnknownWord {
        word,
        step: None,
        hole: None,
      });
    }

    if !hello.is_valid_for(from, flavor_count) {
      return Err(RecordError::Protocol);
    }

    Ok(hello)
  }

  /// Resolves omitted numeric fields to the wire minimums for `from`.
  pub const fn takes(&self, from: Side) -> Takes {
    let default_calls = match from {
      Side::Server => MIN_SERVER_CALLS,
      Side::Client => 0,
    };
    Takes {
      calls: match self.calls {
        Some(v) => v,
        None => default_calls,
      },
      room: match self.room {
        Some(v) => v,
        None => MIN_LIMIT,
      },
      room_of_all: match self.room_of_all {
        Some(v) => v,
        None => MIN_LIMIT,
      },
      room_of_blob: match self.room_of_blob {
        Some(v) => v,
        None => MIN_LIMIT,
      },
      item: match self.item {
        Some(v) => v,
        None => MIN_LIMIT,
      },
      request: match self.request {
        Some(v) => v,
        None => MIN_LIMIT,
      },
      blobs: match self.blobs {
        Some(v) => v,
        None => 0,
      },
      topics: match self.topics {
        Some(v) => v,
        None => 0,
      },
      can: match self.can {
        Some(v) => v,
        None => 0,
      },
    }
  }

  /// Returns the schema fingerprint octets if present and between 8 and 32 octets inclusive.
  pub fn fingerprint(&self) -> Option<&'a [u8]> {
    self
      .schema
      .filter(|s| (MIN_FINGERPRINT_LEN..=MAX_FINGERPRINT_LEN).contains(&s.len()))
  }

  /// Returns the exact encoded wire length in octets (including the leading version varint).
  pub fn encoded_len(&self) -> usize {
    measure(|sink| self.emit(sink))
  }

  /// Validates this `HELLO` for `from` and writes it into `out`, returning octets written.
  ///
  /// Writes nothing into `out` on error.
  ///
  /// # Errors
  ///
  /// - [`WriteError::Protocol`] if side-only fields, flavor counts, or minimum limits are violated.
  /// - [`WriteError::TooLong`] if the encoded body exceeds `16,384` octets.
  /// - [`WriteError::NoRoom`] if `out` is shorter than [`Hello::encoded_len`].
  pub fn write(&self, from: Side, out: &mut [u8]) -> Result<usize, WriteError> {
    let flavor_count = self.flavors.iter().count();
    let valid = self.is_valid_for(from, flavor_count);
    let len = self.encoded_len();
    write_checked(valid, len, out, |sink| self.emit(sink))
  }

  fn is_valid_for(&self, from: Side, flavor_count: usize) -> bool {
    if self.room.is_some_and(|v| v < MIN_LIMIT)
      || self.room_of_all.is_some_and(|v| v < MIN_LIMIT)
      || self.room_of_blob.is_some_and(|v| v < MIN_LIMIT)
      || self.item.is_some_and(|v| v < MIN_LIMIT)
    {
      return false;
    }

    match from {
      Side::Client => {
        if flavor_count > 1 || self.request.is_some() || self.until.is_some() {
          return false;
        }
      }
      Side::Server => {
        if flavor_count == 0
          || self.topics.is_some()
          || self.who.is_some()
          || self.calls.is_some_and(|v| v < MIN_SERVER_CALLS)
          || self.request.is_some_and(|v| v < MIN_LIMIT)
        {
          return false;
        }
      }
    }

    true
  }

  fn emit(&self, sink: &mut impl Sink) {
    sink.varint(Self::VERSION as u64);
    sink.list(1, self.flavors);
    if let Some(v) = self.calls {
      sink.number(2, v as u64);
    }
    if let Some(v) = self.room {
      sink.number(3, v as u64);
    }
    if let Some(v) = self.room_of_all {
      sink.number(4, v as u64);
    }
    if let Some(v) = self.room_of_blob {
      sink.number(5, v as u64);
    }
    if let Some(v) = self.item {
      sink.number(6, v as u64);
    }
    if let Some(v) = self.request {
      sink.number(7, v as u64);
    }
    if let Some(v) = self.blobs {
      sink.number(8, v as u64);
    }
    if let Some(v) = self.topics {
      sink.number(9, v as u64);
    }
    if let Some(v) = self.can {
      sink.number(10, v);
    }
    if let Some(b) = self.who {
      sink.octets(11, b);
    }
    if let Some(v) = self.until {
      sink.number(12, v as u64);
    }
    if let Some(b) = self.schema {
      sink.octets(64, b);
    }
  }
}
