//! Sans-I/O protocol state machine and wire framing for GraphRPC.
//!
//! `Connection` is the machine: octets go in, octets come out, and one moment says when it has to be
//! woken. [`frame`] and [`record`] are the codecs below it.
//!
//! # Features
//!
//! - `std` (default): enables standard library support.
//! - `alloc`: enables heap-allocated types without the standard library.
//! - `simulation`: lets a simulator look into a `Connection` (`check`, `digest` and `marks`). What
//!   stands behind it may change in any version.
//!
//! The `std` and `alloc` features are independent: neither implies the other, and all four
//! combinations build cleanly. With neither feature enabled, the crate is `no_std` without
//! allocation. `Connection` and its parts need one of the two, and a target with atomic pointers.

#![doc(
  html_logo_url = "https://raw.githubusercontent.com/graphrpc/graphrpc/main/art/logo.webp",
  html_favicon_url = "https://raw.githubusercontent.com/graphrpc/graphrpc/main/art/logo_72x72.png"
)]
#![cfg_attr(not(feature = "std"), no_std)]
#![cfg_attr(docsrs, feature(doc_cfg))]
#![cfg_attr(docsrs, allow(unused_attributes))]
#![forbid(unsafe_code)]
#![deny(missing_docs)]

#[cfg(all(not(feature = "std"), not(test), feature = "alloc"))]
extern crate alloc as std;

#[cfg(any(feature = "std", test))]
extern crate std;

pub mod frame;
pub mod record;

#[cfg(all(any(feature = "std", feature = "alloc"), target_has_atomic = "ptr"))]
mod call;
#[cfg(all(any(feature = "std", feature = "alloc"), target_has_atomic = "ptr"))]
mod connection;
#[cfg(all(any(feature = "std", feature = "alloc"), target_has_atomic = "ptr"))]
mod line;
#[cfg(all(any(feature = "std", feature = "alloc"), target_has_atomic = "ptr"))]
mod memory;
#[cfg(all(any(feature = "std", feature = "alloc"), target_has_atomic = "ptr"))]
mod options;
#[cfg(all(any(feature = "std", feature = "alloc"), target_has_atomic = "ptr"))]
mod parts;
#[cfg(all(any(feature = "std", feature = "alloc"), target_has_atomic = "ptr"))]
mod role;
#[cfg(all(any(feature = "std", feature = "alloc"), target_has_atomic = "ptr"))]
mod table;
#[cfg(all(any(feature = "std", feature = "alloc"), target_has_atomic = "ptr"))]
mod time;
#[cfg(all(any(feature = "std", feature = "alloc"), target_has_atomic = "ptr"))]
mod turns;

#[cfg(all(
  feature = "simulation",
  any(feature = "std", feature = "alloc"),
  target_has_atomic = "ptr"
))]
#[cfg_attr(docsrs, doc(cfg(feature = "simulation")))]
pub use connection::Broken;
#[cfg(all(any(feature = "std", feature = "alloc"), target_has_atomic = "ptr"))]
#[cfg_attr(docsrs, doc(cfg(any(feature = "std", feature = "alloc"))))]
pub use connection::{
  Connection, End, Ended, Ending, Event, Input, Left, Out, Pipe, PipeKind, Then, Took,
};
#[cfg(all(any(feature = "std", feature = "alloc"), target_has_atomic = "ptr"))]
#[cfg_attr(docsrs, doc(cfg(any(feature = "std", feature = "alloc"))))]
pub use line::{Failed, Taken};
#[cfg(all(any(feature = "std", feature = "alloc"), target_has_atomic = "ptr"))]
#[cfg_attr(docsrs, doc(cfg(any(feature = "std", feature = "alloc"))))]
pub use memory::{Budget, Growing, Memory, NoMemory};
#[cfg(all(any(feature = "std", feature = "alloc"), target_has_atomic = "ptr"))]
#[cfg_attr(docsrs, doc(cfg(any(feature = "std", feature = "alloc"))))]
pub use options::{ClientOptions, Limits, ServerOptions};
#[cfg(all(any(feature = "std", feature = "alloc"), target_has_atomic = "ptr"))]
#[cfg_attr(docsrs, doc(cfg(any(feature = "std", feature = "alloc"))))]
pub use parts::{Octets, Parts, Plain};
#[cfg(all(any(feature = "std", feature = "alloc"), target_has_atomic = "ptr"))]
#[cfg_attr(docsrs, doc(cfg(any(feature = "std", feature = "alloc"))))]
pub use role::{Client, Form, Role, Server};
#[cfg(all(any(feature = "std", feature = "alloc"), target_has_atomic = "ptr"))]
#[cfg_attr(docsrs, doc(cfg(any(feature = "std", feature = "alloc"))))]
pub use table::{Back, Call, Refused, When};
#[cfg(all(any(feature = "std", feature = "alloc"), target_has_atomic = "ptr"))]
#[cfg_attr(docsrs, doc(cfg(any(feature = "std", feature = "alloc"))))]
pub use time::Instant;
#[cfg(all(any(feature = "std", feature = "alloc"), target_has_atomic = "ptr"))]
#[cfg_attr(docsrs, doc(cfg(any(feature = "std", feature = "alloc"))))]
pub use turns::{Fair, Sender, Turns};

#[cfg(test)]
mod tests;
