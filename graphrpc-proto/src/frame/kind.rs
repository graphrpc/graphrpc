//! Wire frame kind numbers, number width, wire body limit, topic body tags, and pipe preface
//! constants.
//!
//! All wire numbers and widths for frames live in this single file so any numbering or width
//! change updates the whole crate from one place.

use core::fmt;

use super::FrameError;

/// Four-octet preface at the start of a bare pipe connection (not WebSocket, TLS, or HTTP).
pub const PIPE_PREFACE: [u8; 4] = [0x00, 0x67, 0x72, 0x70];

/// Wire-fixed maximum frame body length in octets (16 KiB).
///
/// This is a protocol constant rather than a negotiated option, so an event framed once fits
/// every receiver.
pub const MAX_BODY: u32 = 16 * 1024;

/// Bit width of a wire frame number on a pipe (at most 62 bits).
pub const NUMBER_BITS: u32 = 62;

/// Largest representable value of a [`RawNumber`] (`2^NUMBER_BITS - 1`).
pub const MAX_NUMBER: u64 = (1u64 << NUMBER_BITS) - 1;

/// Maximum wire length in octets of an encoded [`RawNumber`] LEB128 varint.
pub const MAX_NUMBER_VARINT_LEN: usize = (NUMBER_BITS as usize).div_ceil(7);

/// Maximum wire length in octets of an encoded `u32` LEB128 varint.
pub const MAX_U32_VARINT_LEN: usize = 5;

/// Highest bit of a frame kind octet, marking an unknown frame that a receiver may pass over.
pub const MAY_PASS_OVER_BIT: u8 = 0x80;

/// Mask for the seven low kind bits of a frame kind octet.
pub const KIND_MASK: u8 = 0x7f;

/// Wire number for [`Kind::Hello`].
pub const KIND_HELLO: u8 = 1;

/// Wire number for [`Kind::Open`].
pub const KIND_OPEN: u8 = 2;

/// Wire number for [`Kind::ItemPiece`].
pub const KIND_ITEM_PIECE: u8 = 3;

/// Wire number for [`Kind::Item`].
pub const KIND_ITEM: u8 = 4;

/// Wire number for [`Kind::ItemLast`].
pub const KIND_ITEM_LAST: u8 = 5;

/// Wire number for [`Kind::End`].
pub const KIND_END: u8 = 6;

/// Wire number for [`Kind::Fail`].
pub const KIND_FAIL: u8 = 7;

/// Wire number for [`Kind::Stop`].
pub const KIND_STOP: u8 = 8;

/// Wire number for [`Kind::Room`].
pub const KIND_ROOM: u8 = 9;

/// Wire number for [`Kind::EventPiece`].
pub const KIND_EVENT_PIECE: u8 = 10;

/// Wire number for [`Kind::Event`].
pub const KIND_EVENT: u8 = 11;

/// Wire number for [`Kind::Topic`].
pub const KIND_TOPIC: u8 = 12;

/// Wire number for [`Kind::BlobPiece`].
pub const KIND_BLOB_PIECE: u8 = 13;

/// Wire number for [`Kind::BlobLast`].
pub const KIND_BLOB_LAST: u8 = 14;

/// Wire number for [`Kind::Ping`].
pub const KIND_PING: u8 = 15;

/// Wire number for [`Kind::Pong`].
pub const KIND_PONG: u8 = 16;

/// Wire number for [`Kind::Away`].
pub const KIND_AWAY: u8 = 17;

/// Leading tag of a `TOPIC` body that binds a call to a topic (on a pipe: followed by the call
/// number; on a call's own stream: followed by the topic number).
pub const TOPIC_ATTACH: u32 = 1;

/// Leading tag of a `TOPIC` body that detaches a call from a topic (followed by the call number).
pub const TOPIC_DETACH: u32 = 2;

/// Leading tag of a `TOPIC` body reporting lost events (followed by the call number and a
/// non-zero `u32` event count).
pub const TOPIC_LOST: u32 = 3;

/// Raw wire number carried in a [`Form::Pipe`](super::Form::Pipe) frame header.
///
/// Bounded to [`NUMBER_BITS`] bits (`0..=MAX_NUMBER`). A header carries this value without
/// interpreting parity or ordering, because topic frames (`EVENT`, `EVENT_PIECE`, `TOPIC`) carry
/// [`Topic`](super::Topic) identifiers while call, push, and blob frames carry
/// [`Number`](super::Number) identifiers.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub struct RawNumber {
  raw: u64,
}

impl RawNumber {
  /// Wire number `0`.
  pub const ZERO: Self = Self { raw: 0 };

  /// Maximum valid wire number (`2^NUMBER_BITS - 1`).
  pub const MAX: Self = Self { raw: MAX_NUMBER };

  /// Bit width of a [`RawNumber`].
  pub const BITS: u32 = NUMBER_BITS;

  /// Creates a [`RawNumber`] from `raw` if it fits within [`NUMBER_BITS`] bits.
  ///
  /// # Errors
  ///
  /// Returns [`FrameError::VarintOverflow`] if `raw > MAX_NUMBER`.
  pub const fn new(raw: u64) -> Result<Self, FrameError> {
    if raw > MAX_NUMBER {
      return Err(FrameError::VarintOverflow);
    }

    Ok(Self { raw })
  }

  /// Returns the underlying `u64` value (guaranteed `<= MAX_NUMBER`).
  pub const fn get(self) -> u64 {
    self.raw
  }
}

impl fmt::Display for RawNumber {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    self.raw.fmt(f)
  }
}

/// An unknown frame kind octet with [`MAY_PASS_OVER_BIT`] set, safe for a receiver to skip.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub struct UnknownKind {
  raw: u8,
}

impl UnknownKind {
  /// Constructs an [`UnknownKind`] from a raw wire octet if it has [`MAY_PASS_OVER_BIT`] set and
  /// names neither `0` nor any known [`Kind`].
  pub const fn new(raw: u8) -> Option<Self> {
    if (raw & MAY_PASS_OVER_BIT) == 0 {
      return None;
    }

    let code = raw & KIND_MASK;
    if code == 0 || is_known_code(code) {
      return None;
    }

    Some(Self { raw })
  }

  /// Returns the full raw wire octet, including [`MAY_PASS_OVER_BIT`].
  pub const fn raw(self) -> u8 {
    self.raw
  }

  /// Returns the lower seven bits of the wire kind number.
  pub const fn code(self) -> u8 {
    self.raw & KIND_MASK
  }
}

/// Frame kind encoded in the leading octet of a frame header.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum Kind {
  /// Connection handshake frame.
  Hello,
  /// Opens a new call, push, or blob with its head.
  Open,
  /// Non-final piece of an item.
  ItemPiece,
  /// Whole item, or the final piece of an item.
  Item,
  /// Whole item or final piece, also ending this direction of the call.
  ItemLast,
  /// Ends this direction of a call, push, or blob without another item.
  End,
  /// Ends a call with an error.
  Fail,
  /// Cancels a call, push, or blob with a numeric stop code.
  Stop,
  /// Grants additional flow-control room in octets.
  Room,
  /// Non-final piece of a topic event.
  EventPiece,
  /// Whole topic event, or the final piece of a topic event.
  Event,
  /// Binds or detaches a call on a topic, or reports lost events.
  Topic,
  /// Non-final bare octets of a binary blob.
  BlobPiece,
  /// Final bare octets of a binary blob.
  BlobLast,
  /// Liveness probe carrying eight opaque octets.
  Ping,
  /// Response echoing the eight octets of a [`Kind::Ping`].
  Pong,
  /// Graceful drain naming the highest call number accepted, a reason code, and optional records.
  Away,
  /// An unknown frame kind with [`MAY_PASS_OVER_BIT`] set, to be passed over by the receiver.
  Unknown(UnknownKind),
}

impl Kind {
  /// All known frame kinds in wire-number order.
  pub const ALL_KNOWN: [Self; 17] = [
    Self::Hello,
    Self::Open,
    Self::ItemPiece,
    Self::Item,
    Self::ItemLast,
    Self::End,
    Self::Fail,
    Self::Stop,
    Self::Room,
    Self::EventPiece,
    Self::Event,
    Self::Topic,
    Self::BlobPiece,
    Self::BlobLast,
    Self::Ping,
    Self::Pong,
    Self::Away,
  ];

  /// Decodes a [`Kind`] from its raw wire octet.
  ///
  /// # Errors
  ///
  /// Returns [`FrameError::InvalidKind`] if the lower seven bits are `0`, if a known kind has
  /// [`MAY_PASS_OVER_BIT`] set, or if an unknown kind omits [`MAY_PASS_OVER_BIT`].
  pub const fn from_raw(raw: u8) -> Result<Self, FrameError> {
    let ignorable = (raw & MAY_PASS_OVER_BIT) != 0;
    let code = raw & KIND_MASK;

    if code == 0 {
      return Err(FrameError::InvalidKind);
    }

    match known_from_code(code) {
      Some(kind) => {
        if ignorable {
          Err(FrameError::InvalidKind)
        } else {
          Ok(kind)
        }
      }
      None => {
        if ignorable {
          Ok(Self::Unknown(UnknownKind { raw }))
        } else {
          Err(FrameError::InvalidKind)
        }
      }
    }
  }

  /// Encodes this [`Kind`] into its raw wire octet.
  pub const fn to_raw(self) -> u8 {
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
      Self::Unknown(unknown) => unknown.raw(),
    }
  }

  /// Returns `true` if a receiver may pass over frames of this kind.
  pub const fn may_pass_over(self) -> bool {
    matches!(self, Self::Unknown(_))
  }
}

const fn known_from_code(code: u8) -> Option<Kind> {
  match code {
    KIND_HELLO => Some(Kind::Hello),
    KIND_OPEN => Some(Kind::Open),
    KIND_ITEM_PIECE => Some(Kind::ItemPiece),
    KIND_ITEM => Some(Kind::Item),
    KIND_ITEM_LAST => Some(Kind::ItemLast),
    KIND_END => Some(Kind::End),
    KIND_FAIL => Some(Kind::Fail),
    KIND_STOP => Some(Kind::Stop),
    KIND_ROOM => Some(Kind::Room),
    KIND_EVENT_PIECE => Some(Kind::EventPiece),
    KIND_EVENT => Some(Kind::Event),
    KIND_TOPIC => Some(Kind::Topic),
    KIND_BLOB_PIECE => Some(Kind::BlobPiece),
    KIND_BLOB_LAST => Some(Kind::BlobLast),
    KIND_PING => Some(Kind::Ping),
    KIND_PONG => Some(Kind::Pong),
    KIND_AWAY => Some(Kind::Away),
    _ => None,
  }
}

const fn is_known_code(code: u8) -> bool {
  known_from_code(code).is_some()
}
