//! A few octets in place, without a buffer of their own.

/// Up to `N` octets.
#[derive(Clone, Copy)]
pub(super) struct Few<const N: usize> {
  octets: [u8; N],
  len: usize,
}

impl<const N: usize> Few<N> {
  pub(super) const fn new() -> Self {
    Self {
      octets: [0; N],
      len: 0,
    }
  }

  pub(super) fn as_slice(&self) -> &[u8] {
    self.octets.get(..self.len).unwrap_or_default()
  }

  pub(super) const fn len(&self) -> usize {
    self.len
  }

  pub(super) const fn is_empty(&self) -> bool {
    self.len == 0
  }

  /// Adds as many of `octets` as there is room for.
  pub(super) fn push(&mut self, octets: &[u8]) {
    let room = self.octets.get_mut(self.len..).unwrap_or_default();
    self.len = self.len.saturating_add(put(room, octets));
  }

  pub(super) const fn clear(&mut self) {
    self.len = 0;
  }
}

/// Copies as many of `octets` as `room` has a place for, and says how many.
pub(super) fn put(room: &mut [u8], octets: &[u8]) -> usize {
  let len = room.len().min(octets.len());
  if let (Some(room), Some(octets)) = (room.get_mut(..len), octets.get(..len)) {
    room.copy_from_slice(octets);
  }
  len
}
