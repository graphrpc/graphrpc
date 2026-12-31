//! B1: bare length + call-number + body loop over one TCP connection on loopback with one reader
//! task and one writer task per side.

use std::collections::HashMap;
use std::hint::black_box;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, mpsc, oneshot};

use crate::model::{
  EXPORT_CHUNK_BYTES, EXPORT_CHUNK_COUNT, EXPORT_CONTENTION_CALLS, USER_LIST_LEN,
  decode_user_list_manual, decode_user_manual, encode_user_list_manual, encode_user_manual,
  make_user, make_user_list,
};
use crate::stats::LatencySummary;
use crate::wire::{CountingStream, WireCounters};

const OP_USER: u8 = 0;
const OP_LIST: u8 = 1;
const OP_EXPORT: u8 = 2;

struct OutFrame {
  call_id: u32,
  body: Vec<u8>,
}

/// Runs the B1 TCP server on `listener` until the listener closes or the task is aborted.
pub async fn serve(listener: TcpListener) {
  let export_chunk = vec![0x5au8; EXPORT_CHUNK_BYTES];

  while let Ok((stream, _)) = listener.accept().await {
    let _ = stream.set_nodelay(true);
    let chunk_template = export_chunk.clone();

    tokio::spawn(async move {
      let (mut reader, mut writer) = stream.into_split();
      let (tx, mut rx) = mpsc::channel::<OutFrame>(256);

      // Single writer task for this connection.
      let write_task = tokio::spawn(async move {
        let mut head = [0u8; 8];
        while let Some(frame) = rx.recv().await {
          head[..4].copy_from_slice(&(frame.body.len() as u32).to_le_bytes());
          head[4..8].copy_from_slice(&frame.call_id.to_le_bytes());
          if writer.write_all(&head).await.is_err() {
            break;
          }
          if !frame.body.is_empty() && writer.write_all(&frame.body).await.is_err() {
            break;
          }
          while let Ok(next) = rx.try_recv() {
            head[..4].copy_from_slice(&(next.body.len() as u32).to_le_bytes());
            head[4..8].copy_from_slice(&next.call_id.to_le_bytes());
            if writer.write_all(&head).await.is_err() {
              return;
            }
            if !next.body.is_empty() && writer.write_all(&next.body).await.is_err() {
              return;
            }
          }
          if writer.flush().await.is_err() {
            break;
          }
        }
      });

      // Single reader task for this connection.
      let mut head = [0u8; 8];
      let mut req_buf = Vec::with_capacity(64);
      while reader.read_exact(&mut head).await.is_ok() {
        let len = u32::from_le_bytes([head[0], head[1], head[2], head[3]]) as usize;
        let call_id = u32::from_le_bytes([head[4], head[5], head[6], head[7]]);
        req_buf.resize(len, 0);
        if len > 0 && reader.read_exact(&mut req_buf).await.is_err() {
          break;
        }
        if req_buf.len() < 9 {
          break;
        }
        let op = req_buf[0];
        let arg = u64::from_le_bytes([
          req_buf[1], req_buf[2], req_buf[3], req_buf[4], req_buf[5], req_buf[6], req_buf[7],
          req_buf[8],
        ]);

        match op {
          OP_USER => {
            let user = make_user(arg);
            let mut body = Vec::with_capacity(64);
            encode_user_manual(&user, &mut body);
            if tx.send(OutFrame { call_id, body }).await.is_err() {
              break;
            }
          }
          OP_LIST => {
            let list = make_user_list(arg, USER_LIST_LEN);
            let mut body = Vec::with_capacity(64 * 1024);
            encode_user_list_manual(&list, &mut body);
            if tx.send(OutFrame { call_id, body }).await.is_err() {
              break;
            }
          }
          OP_EXPORT => {
            let chunks = arg;
            let export_tx = tx.clone();
            let tpl = chunk_template.clone();
            tokio::spawn(async move {
              for _ in 0..chunks {
                if export_tx
                  .send(OutFrame {
                    call_id,
                    body: tpl.clone(),
                  })
                  .await
                  .is_err()
                {
                  return;
                }
              }
              let _ = export_tx
                .send(OutFrame {
                  call_id,
                  body: Vec::new(),
                })
                .await;
            });
          }
          _ => break,
        }
      }

      drop(tx);
      let _ = write_task.await;
    });
  }
}

enum Waiter {
  Unary(oneshot::Sender<Vec<u8>>),
  Stream(mpsc::Sender<Vec<u8>>),
}

/// Single-connection B1 TCP client with one reader task and one writer task.
pub struct B1Client {
  next_id: AtomicU32,
  tx: mpsc::Sender<OutFrame>,
  waiters: Arc<Mutex<HashMap<u32, Waiter>>>,
  wire: Arc<WireCounters>,
}

impl B1Client {
  /// Opens one TCP connection to `addr`.
  pub async fn connect(addr: SocketAddr) -> Self {
    let stream = TcpStream::connect(addr).await.expect("connect b1");
    stream.set_nodelay(true).expect("set nodelay");
    let wire = Arc::new(WireCounters::default());
    let counted = CountingStream::new(stream, Arc::clone(&wire));
    let (mut reader, mut writer) = tokio::io::split(counted);

    let (tx, mut rx) = mpsc::channel::<OutFrame>(256);
    let waiters: Arc<Mutex<HashMap<u32, Waiter>>> = Arc::new(Mutex::new(HashMap::new()));

    // Single writer task.
    tokio::spawn(async move {
      let mut head = [0u8; 8];
      while let Some(frame) = rx.recv().await {
        head[..4].copy_from_slice(&(frame.body.len() as u32).to_le_bytes());
        head[4..8].copy_from_slice(&frame.call_id.to_le_bytes());
        if writer.write_all(&head).await.is_err() {
          break;
        }
        if !frame.body.is_empty() && writer.write_all(&frame.body).await.is_err() {
          break;
        }
        while let Ok(next) = rx.try_recv() {
          head[..4].copy_from_slice(&(next.body.len() as u32).to_le_bytes());
          head[4..8].copy_from_slice(&next.call_id.to_le_bytes());
          if writer.write_all(&head).await.is_err() {
            return;
          }
          if !next.body.is_empty() && writer.write_all(&next.body).await.is_err() {
            return;
          }
        }
        if writer.flush().await.is_err() {
          break;
        }
      }
    });

    // Single reader task.
    let read_waiters = Arc::clone(&waiters);
    tokio::spawn(async move {
      let mut head = [0u8; 8];
      while reader.read_exact(&mut head).await.is_ok() {
        let len = u32::from_le_bytes([head[0], head[1], head[2], head[3]]) as usize;
        let call_id = u32::from_le_bytes([head[4], head[5], head[6], head[7]]);
        let mut body = vec![0u8; len];
        if len > 0 && reader.read_exact(&mut body).await.is_err() {
          break;
        }

        let mut map = read_waiters.lock().await;
        match map.remove(&call_id) {
          Some(Waiter::Unary(sender)) => {
            drop(map);
            let _ = sender.send(body);
          }
          Some(Waiter::Stream(sender)) => {
            let is_end = body.is_empty();
            if !is_end {
              map.insert(call_id, Waiter::Stream(sender.clone()));
            }
            drop(map);
            let _ = sender.send(body).await;
          }
          None => {}
        }
      }
    });

    Self {
      next_id: AtomicU32::new(2),
      tx,
      waiters,
      wire,
    }
  }

  /// Returns `(tx_bytes, rx_bytes)` observed on this connection so far.
  pub fn wire_snapshot(&self) -> (u64, u64) {
    self.wire.snapshot()
  }

  /// Calls `user(id)` once and decodes the response.
  pub async fn call_user(&self, id: u64) {
    let call_id = self.next_id.fetch_add(2, Ordering::Relaxed);
    let (resp_tx, resp_rx) = oneshot::channel();
    self
      .waiters
      .lock()
      .await
      .insert(call_id, Waiter::Unary(resp_tx));
    let mut body = Vec::with_capacity(9);
    body.push(OP_USER);
    body.extend_from_slice(&id.to_le_bytes());
    self
      .tx
      .send(OutFrame { call_id, body })
      .await
      .expect("send b1 user");
    let raw = resp_rx.await.expect("recv b1 user");
    let mut slice = raw.as_slice();
    let user = decode_user_manual(&mut slice).expect("decode b1 user");
    black_box(user);
  }

  /// Calls `users(1000)` once and decodes the response.
  pub async fn call_list(&self, base_id: u64) {
    let call_id = self.next_id.fetch_add(2, Ordering::Relaxed);
    let (resp_tx, resp_rx) = oneshot::channel();
    self
      .waiters
      .lock()
      .await
      .insert(call_id, Waiter::Unary(resp_tx));
    let mut body = Vec::with_capacity(9);
    body.push(OP_LIST);
    body.extend_from_slice(&base_id.to_le_bytes());
    self
      .tx
      .send(OutFrame { call_id, body })
      .await
      .expect("send b1 list");
    let raw = resp_rx.await.expect("recv b1 list");
    let mut slice = raw.as_slice();
    let list = decode_user_list_manual(&mut slice).expect("decode b1 list");
    black_box(list);
  }

  /// Runs 1,000 small `user(id)` calls while a 1 GiB export streams in 16 KiB pieces over the
  /// same connection, returning the small calls' latency summary and export duration.
  pub async fn run_export_contention(&self) -> (LatencySummary, Duration) {
    let call_id = self.next_id.fetch_add(2, Ordering::Relaxed);
    let (chunk_tx, mut chunk_rx) = mpsc::channel::<Vec<u8>>(64);
    self
      .waiters
      .lock()
      .await
      .insert(call_id, Waiter::Stream(chunk_tx));
    let mut body = Vec::with_capacity(9);
    body.push(OP_EXPORT);
    body.extend_from_slice(&EXPORT_CHUNK_COUNT.to_le_bytes());
    let export_start = Instant::now();
    self
      .tx
      .send(OutFrame { call_id, body })
      .await
      .expect("send b1 export");

    // Wait for first export piece so the 1 GiB export is actively flowing.
    let first = chunk_rx.recv().await.expect("first export chunk");
    assert_eq!(first.len(), EXPORT_CHUNK_BYTES);

    let (first_done_tx, first_done_rx) = oneshot::channel::<u64>();
    let drain_task = tokio::spawn(async move {
      let mut total = first.len() as u64;
      while let Some(chunk) = chunk_rx.recv().await {
        if chunk.is_empty() {
          break;
        }
        total += chunk.len() as u64;
      }
      let _ = first_done_tx.send(total);
    });

    let mut samples_ns = Vec::with_capacity(EXPORT_CONTENTION_CALLS);
    for i in 0..EXPORT_CONTENTION_CALLS {
      let t0 = Instant::now();
      self.call_user(i as u64).await;
      samples_ns.push(t0.elapsed().as_nanos() as u64);
    }

    let exported = first_done_rx.await.expect("export finished");
    let _ = drain_task.await;
    assert_eq!(exported, EXPORT_CHUNK_COUNT * EXPORT_CHUNK_BYTES as u64);
    (
      LatencySummary::from_samples(&mut samples_ns),
      export_start.elapsed(),
    )
  }
}
