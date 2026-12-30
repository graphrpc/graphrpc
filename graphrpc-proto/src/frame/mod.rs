//! Wire frames, headers, plain-number bodies, call and topic numbers, WebSocket message packing,
//! and item/event piece reassembly.

mod body;
mod error;
mod header;
mod kind;
mod messages;
mod number;
mod pieces;
mod preface;
pub(crate) mod varint;

pub use body::{Away, End, Ping, Pong, Room, Stop, TopicBody, TopicLost};
pub use error::FrameError;
pub use header::{Form, Header};
pub use kind::{
  KIND_AWAY, KIND_BLOB_LAST, KIND_BLOB_PIECE, KIND_END, KIND_EVENT, KIND_EVENT_PIECE, KIND_FAIL,
  KIND_HELLO, KIND_ITEM, KIND_ITEM_LAST, KIND_ITEM_PIECE, KIND_MASK, KIND_OPEN, KIND_PING,
  KIND_PONG, KIND_ROOM, KIND_STOP, KIND_TOPIC, Kind, MAX_BODY, MAX_NUMBER, MAX_NUMBER_VARINT_LEN,
  MAX_U32_VARINT_LEN, MAY_PASS_OVER_BIT, NUMBER_BITS, PIPE_PREFACE, RawNumber, TOPIC_ATTACH,
  TOPIC_DETACH, TOPIC_LOST, UnknownKind,
};
pub use messages::{MAX_MESSAGE_LEN, MessageFrames, Messages, PackStatus};
pub use number::{Number, NumberOrder, Numbers, Side, Topic};
pub use pieces::{Buffer, PieceKind, PieceStatus, Pieces, ReserveError};
pub use preface::{read_pipe_preface, write_pipe_preface};

#[cfg(test)]
mod tests;
