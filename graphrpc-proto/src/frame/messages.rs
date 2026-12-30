//! Packing and unpacking whole frames in WebSocket messages of at most 32 KiB.

use super::{Form, FrameError, Header, MAX_BODY};

/// Maximum length in octets of a single WebSocket message carrying frames (32 KiB).
pub const MAX_MESSAGE_LEN: usize = 32 * 1024;

/// Result of attempting to pack one frame into a [`Messages`] buffer.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum PackStatus {
  /// The frame was appended to the current message.
  Added,
  /// The current message lacks room for this frame; flush it, call [`Messages::clear`], and
  /// retry pushing the frame.
  Full,
}

/// Packs whole [`Form::Pipe`] frames into WebSocket messages of at most 32 KiB, and reads packed
/// messages back.
#[derive(Debug)]
pub struct Messages<'a> {
  buf: &'a mut [u8],
  len: usize,
  limit: usize,
}

impl<'a> Messages<'a> {
  /// Creates a packer writing into `buf`, capped at [`Messages::MAX_LEN`].
  pub fn new(buf: &'a mut [u8]) -> Self {
    let limit = buf.len().min(Self::MAX_LEN);
    Self { buf, len: 0, limit }
  }
}

impl Messages<'_> {
  /// Maximum WebSocket message size in octets (32 KiB).
  pub const MAX_LEN: usize = MAX_MESSAGE_LEN;

  /// Appends one whole [`Form::Pipe`] frame (`header` + `body`) to the current message if it fits.
  ///
  /// Returns [`PackStatus::Full`] without modifying the buffer if the frame fits in an empty
  /// message but not in the remaining room of the current one.
  ///
  /// # Errors
  ///
  /// - [`FrameError::InvalidBody`] if `header` is not [`Form::Pipe`] or `body.len()` does not
  ///   match `header.length()`.
  /// - [`FrameError::TooLong`] if `header.length() > MAX_BODY` (16 KiB).
  /// - [`FrameError::MessageTooLong`] if the single frame exceeds the message capacity (at most
  ///   32 KiB).
  pub fn push(&mut self, header: Header, body: &[u8]) -> Result<PackStatus, FrameError> {
    if header.form() != Form::Pipe || body.len() != header.length() as usize {
      return Err(FrameError::InvalidBody);
    }

    if header.length() > MAX_BODY {
      return Err(FrameError::TooLong);
    }

    let header_len = header.encoded_len();
    let frame_len = header_len
      .checked_add(body.len())
      .ok_or(FrameError::MessageTooLong)?;

    if frame_len > self.limit {
      return Err(FrameError::MessageTooLong);
    }

    if frame_len > self.remaining() {
      return Ok(PackStatus::Full);
    }

    let mut head_buf = [0u8; Header::MAX_LEN];
    let written = header.write(&mut head_buf);
    self.buf[self.len..self.len + written].copy_from_slice(&head_buf[..written]);
    let body_start = self.len + written;
    self.buf[body_start..body_start + body.len()].copy_from_slice(body);
    self.len = body_start + body.len();

    Ok(PackStatus::Added)
  }

  /// Returns the currently packed message octets.
  pub fn as_bytes(&self) -> &[u8] {
    &self.buf[..self.len]
  }

  /// Returns the number of octets currently packed in the message.
  pub const fn len(&self) -> usize {
    self.len
  }

  /// Returns `true` if no frames are currently packed.
  pub const fn is_empty(&self) -> bool {
    self.len == 0
  }

  /// Returns the remaining octet capacity in the current message.
  pub const fn remaining(&self) -> usize {
    self.limit - self.len
  }

  /// Clears the current message so the buffer can be reused for the next message.
  pub fn clear(&mut self) {
    self.len = 0;
  }

  /// Starts reading whole [`Form::Pipe`] frames from a single WebSocket `message`.
  ///
  /// # Errors
  ///
  /// Returns [`FrameError::MessageTooLong`] immediately if `message.len() > 32 KiB`.
  pub const fn read<'a>(message: &'a [u8]) -> Result<MessageFrames<'a>, FrameError> {
    if message.len() > Self::MAX_LEN {
      return Err(FrameError::MessageTooLong);
    }

    Ok(MessageFrames {
      rest: message,
      done: false,
    })
  }
}

/// Iterator over whole [`Form::Pipe`] frames packed inside one WebSocket message.
///
/// Yields `Err(FrameError::FrameCrossesMessage)` if a frame header or body runs past the end of
/// the message.
#[derive(Clone, Debug)]
pub struct MessageFrames<'a> {
  rest: &'a [u8],
  done: bool,
}

impl<'a> Iterator for MessageFrames<'a> {
  type Item = Result<(Header, &'a [u8]), FrameError>;

  fn next(&mut self) -> Option<Self::Item> {
    if self.done || self.rest.is_empty() {
      return None;
    }

    let (header, header_len) = match Header::read(self.rest, Form::Pipe) {
      Ok(Some(pair)) => pair,
      Ok(None) => {
        self.done = true;
        return Some(Err(FrameError::FrameCrossesMessage));
      }
      Err(err) => {
        self.done = true;
        return Some(Err(err));
      }
    };

    let body_len = header.length() as usize;
    let Some(frame_end) = header_len.checked_add(body_len) else {
      self.done = true;
      return Some(Err(FrameError::FrameCrossesMessage));
    };

    if frame_end > self.rest.len() {
      self.done = true;
      return Some(Err(FrameError::FrameCrossesMessage));
    }

    let body = &self.rest[header_len..frame_end];
    self.rest = &self.rest[frame_end..];
    Some(Ok((header, body)))
  }
}
