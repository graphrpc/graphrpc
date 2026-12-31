//! Seeded deterministic pseudo-random generator (SplitMix64).

/// Deterministic pseudo-random generator driven by a single `u64` seed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Rng {
  state: u64,
}

impl Rng {
  /// Creates a generator initialized with `seed`.
  pub const fn new(seed: u64) -> Self {
    Self { state: seed }
  }

  /// Returns the next pseudo-random `u64`.
  pub fn next_u64(&mut self) -> u64 {
    self.state = self.state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = self.state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
  }

  /// Returns a pseudo-random `u64` in the inclusive range `low..=high`.
  pub fn range_u64(&mut self, low: u64, high: u64) -> u64 {
    if low >= high {
      return low;
    }

    let span = high - low;
    if span == u64::MAX {
      return self.next_u64();
    }

    low + (self.next_u64() % (span + 1))
  }

  /// Returns a pseudo-random `usize` in the inclusive range `low..=high`.
  pub fn range_usize(&mut self, low: usize, high: usize) -> usize {
    if low >= high {
      return low;
    }

    let span = (high - low) as u64;
    let offset = if span == u64::MAX {
      self.next_u64()
    } else {
      self.next_u64() % (span + 1)
    };
    low + (offset as usize)
  }

  /// Returns `true` with probability `percent / 100`.
  pub fn chance_percent(&mut self, percent: u32) -> bool {
    if percent == 0 {
      return false;
    }

    if percent >= 100 {
      return true;
    }

    (self.next_u64() % 100) < u64::from(percent)
  }
}
