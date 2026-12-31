//! The memory that a connection takes for itself, and the one door through which it asks for it.

#![deny(
  clippy::arithmetic_side_effects,
  clippy::expect_used,
  clippy::indexing_slicing,
  clippy::panic,
  clippy::todo,
  clippy::unreachable,
  clippy::unwrap_used
)]

use core::{
  fmt,
  sync::atomic::{AtomicUsize, Ordering},
};
use std::{collections::VecDeque, sync::Arc, vec::Vec};

use crate::Parts;

/// A table begins with so many places, and doubles from there.
const FIRST: usize = 8;

/// Memory was refused.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct NoMemory;

impl fmt::Display for NoMemory {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("memory was refused")
  }
}

impl core::error::Error for NoMemory {}

/// Says how much memory a connection may take.
///
/// Whenever a table or a buffer of a connection grows, the connection asks here first and the
/// allocator second. So all connections of a server can have one limit together, and every single
/// asking can be refused: the machine then does what its documentation says, and never aborts. What
/// a connection still has when it is dropped is given back then.
pub trait Memory {
  /// Takes `octets`.
  ///
  /// # Errors
  ///
  /// [`NoMemory`] when there are not so many left. Nothing is taken then.
  fn take(&mut self, octets: usize) -> Result<(), NoMemory>;

  /// Gives back `octets` that were taken.
  fn back(&mut self, octets: usize);
}

/// One sum of memory for many connections.
///
/// A clone counts on the same sum. A server makes one `Budget` and gives a clone of it to each of
/// its connections.
#[derive(Clone, Debug)]
pub struct Budget {
  taken: Arc<AtomicUsize>,
  most: usize,
}

impl Budget {
  /// A budget of which at most `most` octets are out at any moment.
  pub fn new(most: usize) -> Self {
    Self {
      taken: Arc::new(AtomicUsize::new(0)),
      most,
    }
  }

  #[cfg(test)]
  pub(crate) fn taken(&self) -> usize {
    self.taken.load(Ordering::Relaxed)
  }
}

// `Relaxed` is enough: the sum says how much is out and nothing else. No memory is read because of
// a value that is found in it.
impl Memory for Budget {
  fn take(&mut self, octets: usize) -> Result<(), NoMemory> {
    self
      .taken
      .try_update(Ordering::Relaxed, Ordering::Relaxed, |taken| {
        taken
          .checked_add(octets)
          .filter(|taken| *taken <= self.most)
      })
      .map(|_| ())
      .map_err(|_| NoMemory)
  }

  fn back(&mut self, octets: usize) {
    let _ = self
      .taken
      .try_update(Ordering::Relaxed, Ordering::Relaxed, |taken| {
        Some(taken.saturating_sub(octets))
      });
  }
}

/// What a connection has taken for itself. No other place asks for memory.
///
/// All of it goes back when the connection is dropped, at whatever moment that is.
pub(crate) struct Own<P: Parts> {
  parts: P,
  octets: usize,
}

impl<P: Parts> Own<P> {
  pub(crate) const fn new(parts: P) -> Self {
    Self { parts, octets: 0 }
  }

  /// An empty buffer with room for `octets`.
  pub(crate) fn buffer(&mut self, octets: usize) -> Result<Buffer, NoMemory> {
    let mut buffer = Buffer::new();
    self.ask(octets, || buffer.octets.try_reserve_exact(octets).is_ok())?;
    buffer.asked = octets;
    Ok(buffer)
  }

  /// A buffer that has `octets` in it.
  pub(crate) fn copy(&mut self, octets: &[u8]) -> Result<Buffer, NoMemory> {
    let mut buffer = self.buffer(octets.len())?;
    buffer.push(octets);
    Ok(buffer)
  }

  /// Gives back what was asked for a buffer.
  pub(crate) fn release(&mut self, buffer: Buffer) {
    self.octets = self.octets.saturating_sub(buffer.asked);
    self.parts.memory().back(buffer.asked);
  }

  /// Makes room for one row more in a table that has fewer than `most`: it doubles, up to `most`.
  ///
  /// A table that was refused is full at the length that it has, and nobody is asked again before one
  /// of its rows has gone. So what comes of it does not hang on how often it is tried.
  pub(crate) fn grow<T>(&mut self, table: &mut Table<T>, most: usize) -> Result<(), NoMemory> {
    let has = table.rows.capacity();
    if table.rows.len() < has {
      return Ok(());
    }
    if table.is_refused {
      return Err(NoMemory);
    }

    let more = has.max(FIRST).min(most.saturating_sub(has));
    let octets = more
      .checked_mul(size_of::<T>())
      .filter(|octets| *octets > 0)
      .ok_or(NoMemory)?;
    let asked = self.ask(octets, || table.rows.try_reserve_exact(more).is_ok());
    table.is_refused = asked.is_err();
    asked?;
    table.asked = table.asked.saturating_add(octets);
    Ok(())
  }

  /// `Memory` is asked before the allocator, and gets back what the allocator refuses.
  fn ask(&mut self, octets: usize, reserve: impl FnOnce() -> bool) -> Result<(), NoMemory> {
    self.parts.memory().take(octets)?;
    if !reserve() {
      self.parts.memory().back(octets);
      return Err(NoMemory);
    }

    self.octets = self.octets.saturating_add(octets);
    Ok(())
  }

  #[cfg(any(feature = "simulation", test))]
  pub(crate) const fn octets(&self) -> usize {
    self.octets
  }
}

#[cfg(test)]
impl<P: Parts> Own<P> {
  pub(crate) const fn parts(&self) -> &P {
    &self.parts
  }
}

impl<P: Parts> Drop for Own<P> {
  fn drop(&mut self) {
    self.parts.memory().back(self.octets);
  }
}

/// Octets in memory of the connection's own, and what was asked for them.
#[derive(Default)]
pub(crate) struct Buffer {
  octets: Vec<u8>,
  asked: usize,
}

impl Buffer {
  pub(crate) const fn new() -> Self {
    Self {
      octets: Vec::new(),
      asked: 0,
    }
  }

  pub(crate) const fn as_slice(&self) -> &[u8] {
    self.octets.as_slice()
  }

  pub(crate) const fn len(&self) -> usize {
    self.octets.len()
  }

  #[cfg(any(feature = "simulation", test))]
  pub(crate) const fn asked(&self) -> usize {
    self.asked
  }

  /// Adds as many of `octets` as there is room for. It never asks for more.
  pub(crate) fn push(&mut self, octets: &[u8]) {
    let room = self.asked.saturating_sub(self.octets.len());
    self
      .octets
      .extend_from_slice(octets.get(..room).unwrap_or(octets));
  }

  /// Puts in place of what it has what `write` makes of `len` octets of its room.
  pub(crate) fn fill<E>(
    &mut self,
    len: usize,
    write: impl FnOnce(&mut [u8]) -> Result<usize, E>,
  ) -> Result<(), E> {
    self.octets.clear();
    self.octets.resize(len.min(self.asked), 0);
    let written = write(&mut self.octets)?;
    self.octets.truncate(written);
    Ok(())
  }
}

/// Rows in the order in which they came, and what was asked for them.
pub(crate) struct Table<T> {
  rows: VecDeque<T>,
  asked: usize,
  /// More memory was refused, and no row has gone since.
  is_refused: bool,
}

impl<T> Table<T> {
  pub(crate) const fn new() -> Self {
    Self {
      rows: VecDeque::new(),
      asked: 0,
      is_refused: false,
    }
  }

  pub(crate) fn len(&self) -> usize {
    self.rows.len()
  }

  /// How many rows it has room for.
  pub(crate) fn room(&self) -> usize {
    self.rows.capacity()
  }

  pub(crate) fn first(&self) -> Option<&T> {
    self.rows.front()
  }

  pub(crate) fn take_first(&mut self) -> Option<T> {
    let row = self.rows.pop_front()?;
    self.is_refused = false;
    Some(row)
  }

  /// Adds a row where [`Own::grow`] has made room for one. Without room it is dropped.
  pub(crate) fn push(&mut self, row: T) {
    if self.rows.len() < self.rows.capacity() {
      self.rows.push_back(row);
    }
  }

  #[cfg(any(feature = "simulation", test))]
  pub(crate) const fn asked(&self) -> usize {
    self.asked
  }

  #[cfg(any(feature = "simulation", test))]
  pub(crate) const fn is_refused(&self) -> bool {
    self.is_refused
  }

  #[cfg(any(feature = "simulation", test))]
  pub(crate) fn iter(&self) -> impl Iterator<Item = &T> {
    self.rows.iter()
  }
}
