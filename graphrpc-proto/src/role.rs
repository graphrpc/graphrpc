//! The two sides of a connection, and the forms that it can have.

#![deny(
  clippy::arithmetic_side_effects,
  clippy::expect_used,
  clippy::indexing_slicing,
  clippy::panic,
  clippy::todo,
  clippy::unreachable,
  clippy::unwrap_used
)]

use crate::{ClientOptions, ServerOptions, frame::Side, options::Said};

/// Which side of a connection a machine is: [`Client`] or [`Server`].
///
/// The trait is sealed.
pub trait Role: sealed::OfRole {
  /// The side, as a value.
  const SIDE: Side;

  /// What a machine of this side is made with.
  type Options<'o>;
}

/// The side that connects, says who it is, and opens calls.
#[derive(Debug)]
pub enum Client {}

/// The side that is asked, and answers.
#[derive(Debug)]
pub enum Server {}

impl Role for Client {
  const SIDE: Side = Side::Client;

  type Options<'o> = ClientOptions<'o>;
}

impl Role for Server {
  const SIDE: Side = Side::Server;

  type Options<'o> = ServerOptions;
}

/// How a connection lies on its carrier: [`Pipe`](crate::Pipe).
///
/// The trait is sealed.
pub trait Form: sealed::OfForm {}

pub(crate) mod sealed {
  use super::Said;

  pub trait OfRole {
    fn said(options: <Self as super::Role>::Options<'_>) -> Said<'_>
    where
      Self: super::Role;
  }

  impl OfRole for super::Client {
    fn said(options: <Self as super::Role>::Options<'_>) -> Said<'_> {
      Said::Client(options)
    }
  }

  impl OfRole for super::Server {
    fn said(options: <Self as super::Role>::Options<'_>) -> Said<'_> {
      Said::Server(options)
    }
  }

  pub trait OfForm {
    /// A frame has begun, and its last octet has not gone.
    fn is_writing(&self) -> bool;

    /// Nothing is read any more; `is_over`: and nothing is written. What will never be whole is
    /// dropped. Says how many octets had been asked for it.
    fn let_go(&mut self, is_over: bool) -> usize;
  }
}
