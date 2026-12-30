//! Record bodies carried by `HELLO`, `OPEN`, `FAIL`, `END`, and trailing `AWAY` words, plus
//! shared status codes.

mod code;
mod failure;
mod head;
mod hello;
mod read;
mod write;

pub use code::{Code, GoesAgain};
pub use failure::{AwayWords, Failure, read_end};
pub use head::{BlobPlace, Head, Hole, Method, Path, PathIter, Root, Step, What};
pub use hello::{Hello, Takes};
pub use read::{List, ListIter, RecordError};
pub use write::WriteError;

#[cfg(test)]
mod tests;
