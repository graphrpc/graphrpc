//! Process-wide counting global allocator wrapping [`std::alloc::System`], attributing
//! allocations per side (`Client` / `Server`) even in one-process mode.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering};

/// Side bucket for attributing allocations in both one-process and two-process runs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum AllocSide {
  /// Unattributed or client-side thread.
  Client = 0,
  /// Server-side runtime thread.
  Server = 1,
}

thread_local! {
  static CURRENT_SIDE: Cell<u8> = const { Cell::new(AllocSide::Client as u8) };
}

/// Marks the current OS thread as belonging to `side` for allocation accounting.
pub fn set_thread_side(side: AllocSide) {
  CURRENT_SIDE.with(|cell| cell.set(side as u8));
}

/// Snapshot of cumulative allocations and requested bytes recorded by [`CountingAllocator`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct AllocSnapshot {
  allocs: u64,
  bytes: u64,
}

impl AllocSnapshot {
  /// Creates a snapshot from raw counts.
  pub const fn new(allocs: u64, bytes: u64) -> Self {
    Self { allocs, bytes }
  }

  /// Returns the number of allocations (including reallocations).
  pub const fn allocs(self) -> u64 {
    self.allocs
  }

  /// Returns the total bytes allocated.
  pub const fn bytes(self) -> u64 {
    self.bytes
  }

  /// Returns the difference `self - earlier`, saturating at zero.
  pub const fn saturating_sub(self, earlier: Self) -> Self {
    Self {
      allocs: self.allocs.saturating_sub(earlier.allocs),
      bytes: self.bytes.saturating_sub(earlier.bytes),
    }
  }
}

static CLIENT_ALLOCS: AtomicU64 = AtomicU64::new(0);
static CLIENT_BYTES: AtomicU64 = AtomicU64::new(0);
static SERVER_ALLOCS: AtomicU64 = AtomicU64::new(0);
static SERVER_BYTES: AtomicU64 = AtomicU64::new(0);

#[inline]
fn record_alloc(size: usize) {
  let side = CURRENT_SIDE.try_with(Cell::get).unwrap_or(0);
  if side == AllocSide::Server as u8 {
    SERVER_ALLOCS.fetch_add(1, Ordering::Relaxed);
    SERVER_BYTES.fetch_add(size as u64, Ordering::Relaxed);
  } else {
    CLIENT_ALLOCS.fetch_add(1, Ordering::Relaxed);
    CLIENT_BYTES.fetch_add(size as u64, Ordering::Relaxed);
  }
}

/// Global allocator that forwards every allocation to [`System`] while counting allocations and
/// bytes separately for client and server threads.
pub struct CountingAllocator;

impl CountingAllocator {
  /// Reads the cumulative allocation snapshot for `side`.
  pub fn snapshot_side(side: AllocSide) -> AllocSnapshot {
    match side {
      AllocSide::Client => AllocSnapshot {
        allocs: CLIENT_ALLOCS.load(Ordering::Relaxed),
        bytes: CLIENT_BYTES.load(Ordering::Relaxed),
      },
      AllocSide::Server => AllocSnapshot {
        allocs: SERVER_ALLOCS.load(Ordering::Relaxed),
        bytes: SERVER_BYTES.load(Ordering::Relaxed),
      },
    }
  }

  /// Reads the combined cumulative allocation snapshot across all threads in this process.
  pub fn snapshot() -> AllocSnapshot {
    AllocSnapshot {
      allocs: CLIENT_ALLOCS.load(Ordering::Relaxed) + SERVER_ALLOCS.load(Ordering::Relaxed),
      bytes: CLIENT_BYTES.load(Ordering::Relaxed) + SERVER_BYTES.load(Ordering::Relaxed),
    }
  }
}

// SAFETY: Every method delegates directly to `std::alloc::System` with identical layout and
// pointer arguments, adding only relaxed atomic counter increments.
unsafe impl GlobalAlloc for CountingAllocator {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    record_alloc(layout.size());
    // SAFETY: Caller upholds `GlobalAlloc::alloc` preconditions for `System`.
    unsafe { System.alloc(layout) }
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    record_alloc(layout.size());
    // SAFETY: Caller upholds `GlobalAlloc::alloc_zeroed` preconditions for `System`.
    unsafe { System.alloc_zeroed(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: Caller upholds `GlobalAlloc::dealloc` preconditions for `System`.
    unsafe { System.dealloc(ptr, layout) }
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    record_alloc(new_size);
    // SAFETY: Caller upholds `GlobalAlloc::realloc` preconditions for `System`.
    unsafe { System.realloc(ptr, layout, new_size) }
  }
}
