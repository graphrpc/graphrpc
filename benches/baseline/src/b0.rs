//! B0: handler as a direct function with hand encoding/decoding and no socket.

use std::hint::black_box;
use std::time::{Duration, Instant};

use crate::alloc_count::CountingAllocator;
use crate::model::{
  USER_LIST_LEN, decode_user_list_manual, decode_user_manual, encode_user_list_manual,
  encode_user_manual, make_user, make_user_list,
};
use crate::stats::{LatencySummary, RoundResult};

/// Runs one round of B0 for single-user calls (`1` at a time + `64`-batch throughput + allocs).
pub fn run_user_round(round_duration: Duration) -> RoundResult {
  // Warmup
  let mut buf = Vec::with_capacity(256);
  for i in 0..1_000u64 {
    buf.clear();
    let u = make_user(black_box(i));
    encode_user_manual(&u, &mut buf);
    let mut slice = buf.as_slice();
    let decoded = decode_user_manual(&mut slice).expect("valid user");
    black_box(decoded);
  }

  let wire_bytes = (8 + buf.len()) as f64;

  // Measure allocations separately on server (handler + encode) and client (decode),
  // reusing one encode buffer per side just like the timed loop.
  const ALLOC_CALLS: u64 = 1_000;
  let mut encoded_samples = Vec::with_capacity(ALLOC_CALLS as usize);
  let mut scratch = Vec::with_capacity(256);
  let s_before = CountingAllocator::snapshot();
  for i in 0..ALLOC_CALLS {
    scratch.clear();
    let u = make_user(black_box(i));
    encode_user_manual(&u, &mut scratch);
    black_box(scratch.as_slice());
  }
  let s_after = CountingAllocator::snapshot();
  let s_delta = s_after.saturating_sub(s_before);

  for i in 0..ALLOC_CALLS {
    let mut out = Vec::with_capacity(256);
    let u = make_user(i);
    encode_user_manual(&u, &mut out);
    encoded_samples.push(out);
  }

  let c_before = CountingAllocator::snapshot();
  for sample in &encoded_samples {
    let mut slice = sample.as_slice();
    let decoded = decode_user_manual(&mut slice).expect("valid user");
    black_box(decoded);
  }
  let c_after = CountingAllocator::snapshot();
  let c_delta = c_after.saturating_sub(c_before);

  // Single-caller latency (micro-batched by 16 to avoid timer quantization below 100 ns).
  const MICRO: u64 = 16;
  let mut samples_ns = Vec::with_capacity(65_536);
  let deadline = Instant::now() + round_duration;
  let mut id = 0u64;
  while Instant::now() < deadline {
    let t0 = Instant::now();
    for _ in 0..MICRO {
      buf.clear();
      let u = make_user(black_box(id));
      encode_user_manual(&u, &mut buf);
      let mut slice = buf.as_slice();
      let decoded = decode_user_manual(&mut slice).expect("valid user");
      black_box(decoded);
      id = id.wrapping_add(1);
    }
    let dt = t0.elapsed().as_nanos() as u64 / MICRO;
    samples_ns.push(dt);
  }
  let lat = LatencySummary::from_samples(&mut samples_ns);

  // 64-at-once throughput (64 calls per batch over round_duration).
  let t_start = Instant::now();
  let deadline = t_start + round_duration;
  let mut total_calls = 0u64;
  while Instant::now() < deadline {
    for _ in 0..64 {
      buf.clear();
      let u = make_user(black_box(total_calls));
      encode_user_manual(&u, &mut buf);
      let mut slice = buf.as_slice();
      let decoded = decode_user_manual(&mut slice).expect("valid user");
      black_box(decoded);
      total_calls += 1;
    }
  }
  let elapsed = t_start.elapsed().as_secs_f64();

  RoundResult {
    median_ns: lat.median_ns as f64,
    p99_ns: lat.p99_ns as f64,
    calls_per_sec: total_calls as f64 / elapsed,
    wire_bytes_per_call: wire_bytes,
    client_allocs_per_call: c_delta.allocs() as f64 / ALLOC_CALLS as f64,
    client_bytes_per_call: c_delta.bytes() as f64 / ALLOC_CALLS as f64,
    server_allocs_per_call: s_delta.allocs() as f64 / ALLOC_CALLS as f64,
    server_bytes_per_call: s_delta.bytes() as f64 / ALLOC_CALLS as f64,
  }
}

/// Runs one round of B0 for the 1,000-user list response.
pub fn run_list_round(round_duration: Duration) -> RoundResult {
  let mut buf = Vec::with_capacity(64 * 1024);
  for i in 0..10u64 {
    buf.clear();
    let list = make_user_list(black_box(i), USER_LIST_LEN);
    encode_user_list_manual(&list, &mut buf);
    let mut slice = buf.as_slice();
    let decoded = decode_user_list_manual(&mut slice).expect("valid list");
    black_box(decoded);
  }

  let wire_bytes = (8 + buf.len()) as f64;

  const ALLOC_CALLS: u64 = 20;
  let mut encoded_samples = Vec::with_capacity(ALLOC_CALLS as usize);
  let mut scratch = Vec::with_capacity(64 * 1024);
  let s_before = CountingAllocator::snapshot();
  for i in 0..ALLOC_CALLS {
    scratch.clear();
    let list = make_user_list(black_box(i), USER_LIST_LEN);
    encode_user_list_manual(&list, &mut scratch);
    black_box(scratch.as_slice());
  }
  let s_after = CountingAllocator::snapshot();
  let s_delta = s_after.saturating_sub(s_before);

  for i in 0..ALLOC_CALLS {
    let mut out = Vec::with_capacity(64 * 1024);
    let list = make_user_list(i, USER_LIST_LEN);
    encode_user_list_manual(&list, &mut out);
    encoded_samples.push(out);
  }

  let c_before = CountingAllocator::snapshot();
  for sample in &encoded_samples {
    let mut slice = sample.as_slice();
    let decoded = decode_user_list_manual(&mut slice).expect("valid list");
    black_box(decoded);
  }
  let c_after = CountingAllocator::snapshot();
  let c_delta = c_after.saturating_sub(c_before);

  let mut samples_ns = Vec::with_capacity(4_096);
  let deadline = Instant::now() + round_duration;
  let mut id = 0u64;
  while Instant::now() < deadline {
    let t0 = Instant::now();
    buf.clear();
    let list = make_user_list(black_box(id), USER_LIST_LEN);
    encode_user_list_manual(&list, &mut buf);
    let mut slice = buf.as_slice();
    let decoded = decode_user_list_manual(&mut slice).expect("valid list");
    black_box(decoded);
    samples_ns.push(t0.elapsed().as_nanos() as u64);
    id = id.wrapping_add(1);
  }
  let lat = LatencySummary::from_samples(&mut samples_ns);

  let t_start = Instant::now();
  let deadline = t_start + round_duration;
  let mut total_calls = 0u64;
  while Instant::now() < deadline {
    for _ in 0..64 {
      buf.clear();
      let list = make_user_list(black_box(total_calls), USER_LIST_LEN);
      encode_user_list_manual(&list, &mut buf);
      let mut slice = buf.as_slice();
      let decoded = decode_user_list_manual(&mut slice).expect("valid list");
      black_box(decoded);
      total_calls += 1;
    }
  }
  let elapsed = t_start.elapsed().as_secs_f64();

  RoundResult {
    median_ns: lat.median_ns as f64,
    p99_ns: lat.p99_ns as f64,
    calls_per_sec: total_calls as f64 / elapsed,
    wire_bytes_per_call: wire_bytes,
    client_allocs_per_call: c_delta.allocs() as f64 / ALLOC_CALLS as f64,
    client_bytes_per_call: c_delta.bytes() as f64 / ALLOC_CALLS as f64,
    server_allocs_per_call: s_delta.allocs() as f64 / ALLOC_CALLS as f64,
    server_bytes_per_call: s_delta.bytes() as f64 / ALLOC_CALLS as f64,
  }
}
