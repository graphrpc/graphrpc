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

use crate::{Octets, Parts};

/// A table begins with so many places, and doubles from there.
const FIRST: usize = 8;

/// So few rows a queue keeps when it is empty.
const FEW: usize = 2 * FIRST;

/// Memory was refused.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct NoMemory;

impl fmt::Display for NoMemory {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("memory was refused")
  }
}

impl core::error::Error for NoMemory {}

/// Says how much memory a connection may take, and makes the octets of its items.
///
/// Whenever a table or a buffer of a connection grows, the connection asks here first and the
/// allocator second. So all connections of a server can have one limit together, and every single
/// asking can be refused: the machine then does what its documentation says, and never aborts. What
/// a connection still has when it is dropped is given back then.
///
/// What [`take`](Self::take) took comes back by [`back`](Self::back), and in no other way. Nothing is
/// said of an item: whoever counts the octets of [`Growing`](Self::Growing) and of
/// [`Octets`](Self::Octets) gives them back where these are dropped, as [`Budget`] does. An item that
/// is broken off is dropped while it grows.
pub trait Memory {
  /// A whole item: owned, and shared by a count.
  type Octets: Clone + AsRef<[u8]>;

  /// An item that is being put together.
  type Growing;

  /// Takes `octets`.
  ///
  /// # Errors
  ///
  /// [`NoMemory`] when there are not so many left. Nothing is taken then.
  fn take(&mut self, octets: usize) -> Result<(), NoMemory>;

  /// Gives back `octets` that were taken.
  fn back(&mut self, octets: usize);

  /// Begins an item with room for `first` octets and at most `most` in all.
  ///
  /// # Errors
  ///
  /// [`NoMemory`] when memory is refused or `first > most`.
  fn begin(&mut self, first: usize, most: usize) -> Result<Self::Growing, NoMemory>;

  /// Makes room for `more` octets behind those that an item has.
  ///
  /// A connection says it at the head of each further frame of an item, with the length that stands
  /// there. So what an item costs, and whether there is memory for it, does not hang on where the
  /// carrier has cut the frame.
  ///
  /// # Errors
  ///
  /// [`NoMemory`] when growing past `most` or when memory is refused.
  fn reserve(&mut self, to: &mut Self::Growing, more: usize) -> Result<(), NoMemory>;

  /// Appends `octets` to an item that is being put together.
  ///
  /// # Errors
  ///
  /// [`NoMemory`] when growing past `most` or when memory is refused.
  fn add(&mut self, to: &mut Self::Growing, octets: &[u8]) -> Result<(), NoMemory>;

  /// Finishes an item and turns it into shared owned octets.
  ///
  /// # Errors
  ///
  /// [`NoMemory`] when memory is refused.
  fn whole(&mut self, item: Self::Growing) -> Result<Self::Octets, NoMemory>;

  /// Whether nine tenths of the budget are out. No new call is taken then, and the last tenth is for
  /// those that run.
  ///
  /// `kept`: so many of the octets that are out are the tables of the connection that asks, and those
  /// of its [`Turns`](crate::Turns). They stay when its calls have gone and serve the next ones. So
  /// they count neither as out nor as a part of the budget.
  fn is_tight(&self, kept: usize) -> bool;
}

/// One sum of memory for many connections.
///
/// A clone counts on the same sum. A server makes one `Budget` and gives a clone of it to each of
/// its connections.
///
/// A short item lies in its handle and counts for nothing. Every other one counts its octets and the
/// block that keeps them until its last clone is dropped.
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

impl Budget {
  /// An item that came in many frames may have been given twice its octets. What lies beyond them goes
  /// back, by a move into a block of the right size. Without memory for that one it stays as it is, and
  /// counts what it has.
  fn fits(&mut self, item: &mut Counted) {
    let len = item.octets.len();
    if item.asked <= len {
      return;
    }
    let mut octets = Vec::new();
    if ask(self, len, || octets.try_reserve_exact(len).is_ok()).is_err() {
      return;
    }
    octets.extend_from_slice(&item.octets);
    item.octets = octets;
    self.back(core::mem::replace(&mut item.asked, len));
  }
}

/// Gives `octets` back to the shared sum.
fn give_back(taken: &AtomicUsize, octets: usize) {
  if octets == 0 {
    return;
  }
  let _ = taken.try_update(Ordering::Relaxed, Ordering::Relaxed, |sum| {
    Some(sum.saturating_sub(octets))
  });
}

/// Owned octets backed by a [`Budget`]; dropping returns what was counted for them.
struct Counted {
  octets: Vec<u8>,
  taken: Arc<AtomicUsize>,
  asked: usize,
}

impl Counted {
  /// An item that does not lie in place has a block of its own: the count of its clones, how it is
  /// dropped, and this.
  const BLOCK: usize = size_of::<Self>() + 2 * size_of::<usize>();
}

impl AsRef<[u8]> for Counted {
  fn as_ref(&self) -> &[u8] {
    self.octets.as_slice()
  }
}

impl Drop for Counted {
  fn drop(&mut self) {
    give_back(&self.taken, self.asked);
  }
}

/// An item that is being put together out of a [`Budget`].
///
/// Dropping it before [`Memory::whole`] returns whatever octets were counted for it.
pub struct Growing {
  inner: Counted,
  most: usize,
}

impl fmt::Debug for Growing {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Growing")
      .field("len", &self.inner.octets.len())
      .field("asked", &self.inner.asked)
      .field("most", &self.most)
      .finish()
  }
}

// `Relaxed` is enough: the sum says how much is out and nothing else. No memory is read because of
// a value that is found in it.
impl Memory for Budget {
  type Octets = packvec::Bytes;
  type Growing = Growing;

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
    give_back(&self.taken, octets);
  }

  fn begin(&mut self, first: usize, most: usize) -> Result<Self::Growing, NoMemory> {
    if first > most {
      return Err(NoMemory);
    }
    let mut octets = Vec::new();
    if first > 0 {
      self.take(first)?;
      if octets.try_reserve_exact(first).is_err() {
        self.back(first);
        return Err(NoMemory);
      }
    }
    Ok(Growing {
      inner: Counted {
        octets,
        taken: Arc::clone(&self.taken),
        asked: first,
      },
      most,
    })
  }

  fn reserve(&mut self, to: &mut Self::Growing, more: usize) -> Result<(), NoMemory> {
    let Growing { inner, most } = to;
    let has = inner.octets.len();
    let need = has
      .checked_add(more)
      .filter(|need| need <= most)
      .ok_or(NoMemory)?;
    if need <= inner.asked {
      return Ok(());
    }

    let room = inner.asked.saturating_mul(2).max(need).min(*most);
    let asked = room.saturating_sub(inner.asked);
    let beyond = room.saturating_sub(has);
    ask(self, asked, || {
      inner.octets.try_reserve_exact(beyond).is_ok()
    })?;
    inner.asked = room;
    Ok(())
  }

  fn add(&mut self, to: &mut Self::Growing, octets: &[u8]) -> Result<(), NoMemory> {
    self.reserve(to, octets.len())?;
    to.inner.octets.extend_from_slice(octets);
    Ok(())
  }

  fn whole(&mut self, mut item: Self::Growing) -> Result<Self::Octets, NoMemory> {
    if let Some(inline) = packvec::Bytes::try_inline_from_slice(item.inner.octets.as_slice()) {
      drop(item);
      return Ok(inline);
    }
    self.fits(&mut item.inner);
    self.take(Counted::BLOCK)?;
    item.inner.asked = item.inner.asked.saturating_add(Counted::BLOCK);
    packvec::Bytes::try_from_owner_in(item.inner, packvec::DEFAULT_ALLOC).map_err(|_| NoMemory)
  }

  fn is_tight(&self, kept: usize) -> bool {
    let taken = self.taken.load(Ordering::Relaxed).saturating_sub(kept);
    let most = self.most.saturating_sub(kept);
    let taken = u128::try_from(taken).unwrap_or(u128::MAX);
    let most = u128::try_from(most).unwrap_or(u128::MAX);
    taken.saturating_mul(10) >= most.saturating_mul(9)
  }
}

/// Makes room for one row more in a `Vec` that has fewer than `most`, and says how many octets that
/// has taken.
pub(crate) fn grow_vec<T, M: Memory>(
  memory: &mut M,
  vec: &mut Vec<T>,
  most: usize,
) -> Result<usize, NoMemory> {
  grow::<T, M>(memory, vec.len(), vec.capacity(), most, |more| {
    vec.try_reserve_exact(more).is_ok()
  })
}

/// Makes room for one row more behind `len` of them in a place for `has`: it doubles, from [`FIRST`]
/// up to `most`. Says how many octets that has taken.
fn grow<T, M: Memory>(
  memory: &mut M,
  len: usize,
  has: usize,
  most: usize,
  reserve: impl FnOnce(usize) -> bool,
) -> Result<usize, NoMemory> {
  if len < has {
    return Ok(0);
  }
  let more = has.max(FIRST).min(most.saturating_sub(has));
  let octets = more
    .checked_mul(size_of::<T>())
    .filter(|octets| *octets > 0)
    .ok_or(NoMemory)?;
  ask(memory, octets, || reserve(more))?;
  Ok(octets)
}

/// `Memory` is asked before the allocator, and gets back what the allocator refuses.
fn ask<M: Memory>(
  memory: &mut M,
  octets: usize,
  reserve: impl FnOnce() -> bool,
) -> Result<(), NoMemory> {
  memory.take(octets)?;
  if !reserve() {
    memory.back(octets);
    return Err(NoMemory);
  }
  Ok(())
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

  pub(crate) fn memory(&mut self) -> &mut P::Memory {
    self.parts.memory()
  }

  pub(crate) fn turns(&mut self) -> &mut P::Turns {
    self.parts.turns()
  }

  pub(crate) fn is_tight(&mut self, kept: usize) -> bool {
    self.parts.memory().is_tight(kept)
  }

  /// Stores a whole slice as shared [`Octets`] through [`Memory::begin`], [`Memory::add`] and
  /// [`Memory::whole`].
  pub(crate) fn store_octets(&mut self, octets: &[u8]) -> Result<Octets<P>, NoMemory> {
    let memory = self.parts.memory();
    let mut growing = memory.begin(octets.len(), octets.len())?;
    if !octets.is_empty() {
      memory.add(&mut growing, octets)?;
    }
    memory.whole(growing)
  }

  /// An empty buffer with room for `octets`.
  pub(crate) fn buffer(&mut self, octets: usize) -> Result<Buffer, NoMemory> {
    let mut buffer = Buffer::new();
    ask(self.parts.memory(), octets, || {
      buffer.octets.try_reserve_exact(octets).is_ok()
    })?;
    self.octets = self.octets.saturating_add(octets);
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
  pub(crate) fn release(&mut self, mut buffer: Buffer) {
    self.uncount(&mut buffer);
  }

  /// A buffer that is read now for the last time counts no more, as if its octets still lay with the
  /// carrier. Nothing can be added to it.
  pub(crate) fn uncount(&mut self, buffer: &mut Buffer) {
    self.back(core::mem::take(&mut buffer.asked));
  }

  /// Gives back what was asked for a table.
  pub(crate) fn release_table<T>(&mut self, table: Table<T>) {
    self.back(table.asked);
  }

  /// Takes the first row of a queue. One that is empty then gives its rows back, unless they are few:
  /// what a burst has taken does not stay as long as a call lives.
  ///
  /// A queue has more than [`FEW`] places only when so many rows have stood in it at once. So between
  /// two times of giving back more rows have come than that, and they have paid for the askings by
  /// which the queue doubles to its length again. A stream whose program keeps up never gets there.
  pub(crate) fn take_first<T>(&mut self, queue: &mut Table<T>) -> Option<T> {
    let first = queue.rows.pop_front();
    if queue.is_empty() && queue.room() > FEW {
      let queue = core::mem::replace(queue, Table::new());
      self.release_table(queue);
    }
    first
  }

  /// Gives back what was asked for something that is no more.
  pub(crate) fn back(&mut self, octets: usize) {
    if octets > 0 {
      self.octets = self.octets.saturating_sub(octets);
      self.parts.memory().back(octets);
    }
  }

  /// Makes room for one row more in a table that has fewer than `most`: it doubles, up to `most`.
  pub(crate) fn grow<T>(&mut self, table: &mut Table<T>, most: usize) -> Result<(), NoMemory> {
    let rows = &mut table.rows;
    let more = grow::<T, _>(
      self.parts.memory(),
      rows.len(),
      rows.capacity(),
      most,
      |more| rows.try_reserve_exact(more).is_ok(),
    )?;
    table.asked = table.asked.saturating_add(more);
    self.octets = self.octets.saturating_add(more);
    Ok(())
  }

  /// Makes room for `rows` rows in all.
  pub(crate) fn reserve<T>(&mut self, table: &mut Table<T>, rows: usize) -> Result<(), NoMemory> {
    let more = rows.saturating_sub(table.room());
    if more == 0 {
      return Ok(());
    }
    let octets = more.checked_mul(size_of::<T>()).ok_or(NoMemory)?;
    let beyond = rows.saturating_sub(table.len());
    ask(self.parts.memory(), octets, || {
      table.rows.try_reserve_exact(beyond).is_ok()
    })?;
    table.asked = table.asked.saturating_add(octets);
    self.octets = self.octets.saturating_add(octets);
    Ok(())
  }

  /// [`grow`](Self::grow) for a `Vec`, for which `asked` octets were taken.
  pub(crate) fn grow_vec<T>(
    &mut self,
    vec: &mut Vec<T>,
    asked: &mut usize,
    most: usize,
  ) -> Result<(), NoMemory> {
    let more = grow_vec(self.parts.memory(), vec, most)?;
    *asked = asked.saturating_add(more);
    self.octets = self.octets.saturating_add(more);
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
}

impl<T> Table<T> {
  pub(crate) const fn new() -> Self {
    Self {
      rows: VecDeque::new(),
      asked: 0,
    }
  }

  pub(crate) fn len(&self) -> usize {
    self.rows.len()
  }

  pub(crate) fn is_empty(&self) -> bool {
    self.rows.is_empty()
  }

  /// How many rows it has room for.
  pub(crate) fn room(&self) -> usize {
    self.rows.capacity()
  }

  pub(crate) fn first(&self) -> Option<&T> {
    self.rows.front()
  }

  pub(crate) fn get(&self, index: usize) -> Option<&T> {
    self.rows.get(index)
  }

  /// The first row, whose place stays. See [`Own::take_first`] for a queue that gives it back.
  pub(crate) fn take_first(&mut self) -> Option<T> {
    self.rows.pop_front()
  }

  /// Takes rows from the end, as long as `is_gone` says so of the last one.
  pub(crate) fn trim(&mut self, mut is_gone: impl FnMut(&T) -> bool) {
    while self.rows.back().is_some_and(&mut is_gone) {
      let _ = self.rows.pop_back();
    }
  }

  pub(crate) fn retain(&mut self, keep: impl FnMut(&T) -> bool) {
    self.rows.retain(keep);
  }

  /// Where the row with this key stands, when the rows lie in the order of their keys.
  pub(crate) fn place_of<K: Ord>(&self, key: &K, of: impl FnMut(&T) -> K) -> Option<usize> {
    self.rows.binary_search_by_key(key, of).ok()
  }

  /// How many rows lie in front of the first one for which `is_in_front` says no.
  pub(crate) fn in_front(&self, is_in_front: impl FnMut(&T) -> bool) -> usize {
    self.rows.partition_point(is_in_front)
  }

  /// Adds a row where [`Own::grow`] has made room for one. Without room it is dropped.
  pub(crate) fn push(&mut self, row: T) {
    if self.rows.len() < self.rows.capacity() {
      self.rows.push_back(row);
    }
  }

  pub(crate) const fn asked(&self) -> usize {
    self.asked
  }

  #[cfg(any(feature = "simulation", test))]
  pub(crate) fn iter(&self) -> impl Iterator<Item = &T> {
    self.rows.iter()
  }
}
