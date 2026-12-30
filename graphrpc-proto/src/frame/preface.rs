//! Bare pipe connection preface reading and writing.

use super::{FrameError, PIPE_PREFACE};

/// Reads the four-octet bare pipe preface (`00 67 72 70`) from `input`.
///
/// Checks each available octet immediately so a non-matching protocol is rejected as soon as the
/// first mismatching octet arrives.
///
/// Returns `Ok(Some(4))` once all four octets match, or `Ok(None)` when `input` matches so far
/// and more octets are needed.
///
/// # Errors
///
/// Returns [`FrameError::InvalidPreface`] as soon as any octet disagrees with [`PIPE_PREFACE`].
pub const fn read_pipe_preface(input: &[u8]) -> Result<Option<usize>, FrameError> {
  let check_len = if input.len() < PIPE_PREFACE.len() {
    input.len()
  } else {
    PIPE_PREFACE.len()
  };

  let mut idx = 0;
  while idx < check_len {
    if input[idx] != PIPE_PREFACE[idx] {
      return Err(FrameError::InvalidPreface);
    }

    idx += 1;
  }

  if input.len() < PIPE_PREFACE.len() {
    Ok(None)
  } else {
    Ok(Some(PIPE_PREFACE.len()))
  }
}

/// Writes the four-octet bare pipe preface into `out` and returns the number of octets written.
pub const fn write_pipe_preface(out: &mut [u8; PIPE_PREFACE.len()]) -> usize {
  *out = PIPE_PREFACE;
  PIPE_PREFACE.len()
}
