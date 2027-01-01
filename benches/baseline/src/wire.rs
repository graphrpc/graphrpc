//! Counting `AsyncRead` / `AsyncWrite` wrapper measuring exact octets on the wire.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// Shared atomic counters for bytes written to and read from a socket.
#[derive(Debug, Default)]
pub struct WireCounters {
  tx: AtomicU64,
  rx: AtomicU64,
}

impl WireCounters {
  /// Returns `(tx_bytes, rx_bytes)`.
  pub fn snapshot(&self) -> (u64, u64) {
    (
      self.tx.load(Ordering::Relaxed),
      self.rx.load(Ordering::Relaxed),
    )
  }

  /// Adds `n` transmitted octets.
  pub fn add_tx(&self, n: u64) {
    self.tx.fetch_add(n, Ordering::Relaxed);
  }

  /// Adds `n` received octets.
  pub fn add_rx(&self, n: u64) {
    self.rx.fetch_add(n, Ordering::Relaxed);
  }
}

/// Transparent I/O wrapper counting every octet read or written on the underlying stream.
#[derive(Debug)]
pub struct CountingStream<T> {
  inner: T,
  counters: Arc<WireCounters>,
}

impl<T> CountingStream<T> {
  /// Wraps `inner` with shared `counters`.
  pub fn new(inner: T, counters: Arc<WireCounters>) -> Self {
    Self { inner, counters }
  }
}

impl<T: AsyncRead + Unpin> AsyncRead for CountingStream<T> {
  fn poll_read(
    mut self: Pin<&mut Self>,
    cx: &mut Context<'_>,
    buf: &mut ReadBuf<'_>,
  ) -> Poll<io::Result<()>> {
    let before = buf.filled().len();
    let poll = Pin::new(&mut self.inner).poll_read(cx, buf);
    if let Poll::Ready(Ok(())) = &poll {
      let delta = buf.filled().len().saturating_sub(before);
      self.counters.add_rx(delta as u64);
    }
    poll
  }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for CountingStream<T> {
  fn poll_write(
    mut self: Pin<&mut Self>,
    cx: &mut Context<'_>,
    buf: &[u8],
  ) -> Poll<io::Result<usize>> {
    let poll = Pin::new(&mut self.inner).poll_write(cx, buf);
    if let Poll::Ready(Ok(n)) = &poll {
      self.counters.add_tx(*n as u64);
    }
    poll
  }

  fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
    Pin::new(&mut self.inner).poll_flush(cx)
  }

  fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
    Pin::new(&mut self.inner).poll_shutdown(cx)
  }
}
