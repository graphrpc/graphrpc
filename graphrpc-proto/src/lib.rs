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

// Heap code spells types through `std::`; without `std`, that name aliases `alloc`. Allowed
// because a build checks one feature combination at a time and may have no heap code yet.
#[cfg(all(not(feature = "std"), not(test), feature = "alloc"))]
#[allow(unused_extern_crates)]
extern crate alloc as std;

#[cfg(any(feature = "std", test))]
extern crate std;

#[cfg(test)]
mod tests;
