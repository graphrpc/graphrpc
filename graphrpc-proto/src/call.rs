//! The state tables of a call: what a frame does to the asker and to the answerer.

#![deny(
  clippy::arithmetic_side_effects,
  clippy::expect_used,
  clippy::indexing_slicing,
  clippy::panic,
  clippy::todo,
  clippy::unreachable,
  clippy::unwrap_used
)]

use crate::frame::Kind;

/// The state of a call at the side that opened it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum Asker {
  /// Its request goes on.
  Asking,
  /// Its request has ended, or the other side wanted no more of it.
  Waiting,
  /// The call is over.
  Over,
}

/// The state of a call at the side that answers it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum Answerer {
  /// The request goes on.
  Asked,
  /// The request is whole.
  Whole,
  /// The request is not wanted any more.
  Enough,
  /// The call is over.
  Over,
}

/// What an incoming frame does to a call.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum Does {
  /// Takes an item or a piece of one.
  Take,
  /// Takes the last item, ending this direction.
  TakeLast,
  /// Ends this direction without another item.
  End,
  /// Ends the call with a failure.
  Fail,
  /// Peer wants no more request items.
  Enough,
  /// Caller gave up the call.
  GivenUp,
  /// Peer granted more room.
  More,
  /// Valid frame with no effect in this state.
  Nothing,
  /// Frame for a direction or call that is over; drop it.
  Drop,
  /// Frame breaks a wire rule.
  Protocol,
}

/// Moves an asker's state for an incoming frame of `kind`, and says what it does.
pub const fn asker(state: Asker, kind: Kind) -> (Asker, Does) {
  match (state, kind) {
    (Asker::Asking, Kind::ItemPiece | Kind::Item) => (Asker::Asking, Does::Take),
    (Asker::Asking, Kind::ItemLast) => (Asker::Over, Does::TakeLast),
    (Asker::Asking, Kind::End) => (Asker::Over, Does::End),
    (Asker::Asking, Kind::Fail) => (Asker::Over, Does::Fail),
    (Asker::Asking, Kind::Stop) => (Asker::Waiting, Does::Enough),
    (Asker::Asking, Kind::Room) => (Asker::Asking, Does::More),

    (Asker::Waiting, Kind::ItemPiece | Kind::Item) => (Asker::Waiting, Does::Take),
    (Asker::Waiting, Kind::ItemLast) => (Asker::Over, Does::TakeLast),
    (Asker::Waiting, Kind::End) => (Asker::Over, Does::End),
    (Asker::Waiting, Kind::Fail) => (Asker::Over, Does::Fail),
    (Asker::Waiting, Kind::Stop | Kind::Room) => (Asker::Waiting, Does::Nothing),

    (
      Asker::Over,
      Kind::ItemPiece
      | Kind::Item
      | Kind::ItemLast
      | Kind::End
      | Kind::Fail
      | Kind::Stop
      | Kind::Room,
    ) => (Asker::Over, Does::Drop),

    (state, _) => (state, Does::Protocol),
  }
}

/// Moves an answerer's state for an incoming frame of `kind`, and says what it does.
pub const fn answerer(state: Answerer, kind: Kind) -> (Answerer, Does) {
  match (state, kind) {
    (Answerer::Asked, Kind::ItemPiece | Kind::Item) => (Answerer::Asked, Does::Take),
    (Answerer::Asked, Kind::ItemLast) => (Answerer::Whole, Does::TakeLast),
    (Answerer::Asked, Kind::End) => (Answerer::Whole, Does::End),
    (Answerer::Asked, Kind::Stop) => (Answerer::Over, Does::GivenUp),
    (Answerer::Asked, Kind::Room) => (Answerer::Asked, Does::More),

    (Answerer::Whole, Kind::ItemPiece | Kind::Item | Kind::ItemLast | Kind::End) => {
      (Answerer::Whole, Does::Protocol)
    }
    (Answerer::Whole, Kind::Stop) => (Answerer::Over, Does::GivenUp),
    (Answerer::Whole, Kind::Room) => (Answerer::Whole, Does::More),

    (Answerer::Enough, Kind::ItemPiece | Kind::Item | Kind::ItemLast | Kind::End) => {
      (Answerer::Enough, Does::Drop)
    }
    (Answerer::Enough, Kind::Stop) => (Answerer::Over, Does::GivenUp),
    (Answerer::Enough, Kind::Room) => (Answerer::Enough, Does::More),

    (
      Answerer::Over,
      Kind::ItemPiece | Kind::Item | Kind::ItemLast | Kind::End | Kind::Stop | Kind::Room,
    ) => (Answerer::Over, Does::Drop),

    (state, _) => (state, Does::Protocol),
  }
}
