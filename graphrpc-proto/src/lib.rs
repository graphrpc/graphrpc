//! Sans-I/O protocol state machine and wire framing for GraphRPC.
//!
//! # Features
//!
//! - `std` (default): enables standard library support.
//! - `alloc`: enables heap-allocated types without the standard library.
//!
//! The `std` and `alloc` features are independent: neither implies the other, and all four
//! combinations build cleanly. With neither feature enabled, the crate is `no_std` without
//! allocation.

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

#[cfg(test)]
mod tests;
