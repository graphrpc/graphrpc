//! Deterministic sans-I/O simulation harness for peer-to-peer protocol machines.
//!
//! This crate drives any two machines implementing the five-call loop trait over:
//!
//! - an ordered lossless byte pipe with configurable rate, delay, maximum held octets, half-close,
//!   orderly end, and break ([`PipeSim`]);
//! - independent bidirectional and one-way ordered streams with open limits, per-stream windows,
//!   stop, and reset ([`StreamSim`]);
//! - ordered message-bordered delivery for WebSocket-like carriers ([`MessageSim`]);
//! - deterministic allocation refusal at the *k*-th request ([`MemoryGate`]).
//!
//! It knows nothing about frame formats.

#![doc(
  html_logo_url = "https://raw.githubusercontent.com/graphrpc/graphrpc/main/art/logo.webp",
  html_favicon_url = "https://raw.githubusercontent.com/graphrpc/graphrpc/main/art/logo_72x72.png"
)]
#![forbid(unsafe_code)]
#![deny(missing_docs)]

mod machine;
mod memory;
mod messages;
mod pipe;
mod rng;
mod rules;
mod streams;
mod time;
mod trace;

pub use machine::{
  EndReason, EndStatus, Ended, Input, InputNeed, Left, Machine, OutputNeed, ProgramAction, Room,
  Side, Took,
};
pub use memory::{MemoryGate, MemoryRefused, MemoryRule};
pub use messages::{MessageConfig, MessageSim};
pub use pipe::{PipeConfig, PipeSim};
pub use rng::Rng;
pub use streams::{
  StreamAction, StreamConfig, StreamDirection, StreamFin, StreamId, StreamMachine, StreamSim,
};
pub use time::Instant;
pub use trace::{
  EndTrace, InputTrace, MessageBreakTrace, MessageTrace, OutputTrace, PipeBreakTrace, ProgramTrace,
  ReadPauseTrace, SimError, SimErrorKind, SimReport, StreamInputTrace, StreamOutputTrace,
  StreamSignal, SweepSummary, TimeJumpTrace, TraceEvent, TraceKind,
};

#[cfg(test)]
mod tests;
