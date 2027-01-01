//! Interleaved baseline benchmark runner for B0, B1, B2 (`tonic`), and B3 (`axum` HTTP/1.1 &
//! HTTP/2) in both one-process (separate client/server runtimes) and two-process modes.

mod alloc_count;
mod b0;
mod b1;
mod b2;
mod b3;
mod model;
mod stats;
mod wire;

use std::io::{BufRead, BufReader, Write};
use std::net::SocketAddr;
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use tokio::net::TcpListener;
use tokio::runtime::Runtime;
use tokio::task::JoinSet;

use crate::alloc_count::{AllocSide, AllocSnapshot, CountingAllocator, set_thread_side};
use crate::stats::{LatencySummary, RoundResult, RoundSummary};

#[global_allocator]
static GLOBAL_ALLOC: CountingAllocator = CountingAllocator;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ServerKind {
  B1,
  B2,
  B3,
}

impl ServerKind {
  fn as_arg(self) -> &'static str {
    match self {
      Self::B1 => "b1",
      Self::B2 => "b2",
      Self::B3 => "b3",
    }
  }

  fn from_arg(s: &str) -> Option<Self> {
    match s {
      "b1" => Some(Self::B1),
      "b2" => Some(Self::B2),
      "b3" => Some(Self::B3),
      _ => None,
    }
  }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Mode {
  InProcess,
  TwoProcess,
  Both,
}

struct ChildServer {
  addr: SocketAddr,
  child: Child,
  stdin: ChildStdin,
  stdout: BufReader<ChildStdout>,
}

impl ChildServer {
  fn spawn(kind: ServerKind) -> Self {
    let exe = std::env::current_exe().expect("current exe");
    let mut child = Command::new(exe)
      .arg("--serve")
      .arg(kind.as_arg())
      .stdin(Stdio::piped())
      .stdout(Stdio::piped())
      .stderr(Stdio::inherit())
      .spawn()
      .expect("spawn server child");
    let stdin = child.stdin.take().expect("child stdin");
    let mut stdout = BufReader::new(child.stdout.take().expect("child stdout"));
    let mut line = String::new();
    stdout.read_line(&mut line).expect("read READY line");
    let addr_str = line
      .trim()
      .strip_prefix("READY ")
      .expect("expected READY <addr>");
    let addr: SocketAddr = addr_str.parse().expect("valid socket addr");
    Self {
      addr,
      child,
      stdin,
      stdout,
    }
  }

  fn snapshot_allocs(&mut self) -> AllocSnapshot {
    writeln!(self.stdin, "SNAP").expect("write SNAP");
    self.stdin.flush().expect("flush SNAP");
    let mut line = String::new();
    self.stdout.read_line(&mut line).expect("read SNAP line");
    let rest = line
      .trim()
      .strip_prefix("SNAP ")
      .expect("expected SNAP <allocs> <bytes>");
    let mut parts = rest.split_whitespace();
    let allocs: u64 = parts.next().expect("allocs").parse().expect("u64");
    let bytes: u64 = parts.next().expect("bytes").parse().expect("u64");
    AllocSnapshot::new(allocs, bytes)
  }
}

impl Drop for ChildServer {
  fn drop(&mut self) {
    let _ = writeln!(self.stdin, "QUIT");
    let _ = self.stdin.flush();
    let _ = self.child.wait();
  }
}

enum ServerHandle {
  InProcess { addr: SocketAddr, _runtime: Runtime },
  TwoProcess(ChildServer),
}

impl ServerHandle {
  fn start(kind: ServerKind, two_process: bool) -> Self {
    if two_process {
      Self::TwoProcess(ChildServer::spawn(kind))
    } else {
      let rt = build_runtime("server", AllocSide::Server);
      let (addr_tx, addr_rx) = std::sync::mpsc::channel();
      rt.spawn(async move {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let _ = addr_tx.send(addr);
        match kind {
          ServerKind::B1 => b1::serve(listener).await,
          ServerKind::B2 => b2::serve(listener).await,
          ServerKind::B3 => b3::serve(listener).await,
        }
      });
      let addr = addr_rx.recv().expect("server ready");
      Self::InProcess { addr, _runtime: rt }
    }
  }

  fn addr(&self) -> SocketAddr {
    match self {
      Self::InProcess { addr, .. } => *addr,
      Self::TwoProcess(c) => c.addr,
    }
  }

  fn snapshot_server_allocs(&mut self) -> AllocSnapshot {
    match self {
      Self::InProcess { .. } => CountingAllocator::snapshot_side(AllocSide::Server),
      Self::TwoProcess(c) => c.snapshot_allocs(),
    }
  }
}

fn build_runtime(name: &str, side: AllocSide) -> Runtime {
  tokio::runtime::Builder::new_multi_thread()
    .worker_threads(2)
    .thread_name(name)
    .on_thread_start(move || set_thread_side(side))
    .enable_all()
    .build()
    .expect("build tokio runtime")
}

fn run_server_process(kind: ServerKind) {
  let rt = build_runtime("server", AllocSide::Server);
  let (addr_tx, addr_rx) = std::sync::mpsc::channel();
  rt.spawn(async move {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local addr");
    let _ = addr_tx.send(addr);
    match kind {
      ServerKind::B1 => b1::serve(listener).await,
      ServerKind::B2 => b2::serve(listener).await,
      ServerKind::B3 => b3::serve(listener).await,
    }
  });
  let addr = addr_rx.recv().expect("server bound");
  println!("READY {addr}");
  let _ = std::io::stdout().flush();

  let stdin = std::io::stdin();
  for line in stdin.lock().lines() {
    let Ok(line) = line else {
      break;
    };
    match line.trim() {
      "SNAP" => {
        let snap = CountingAllocator::snapshot();
        println!("SNAP {} {}", snap.allocs(), snap.bytes());
        let _ = std::io::stdout().flush();
      }
      "QUIT" => break,
      _ => {}
    }
  }
}

fn measure_network_user_round<F, Fut>(
  rt: &Runtime,
  server: &mut ServerHandle,
  wire_fn: impl Fn() -> (u64, u64),
  call: F,
  round_duration: Duration,
) -> RoundResult
where
  F: Fn(u64) -> Fut + Clone + Send + Sync + 'static,
  Fut: std::future::Future<Output = ()> + Send + 'static,
{
  // Warmup
  rt.block_on(async {
    for i in 0..100u64 {
      call(i).await;
    }
  });

  // Allocations & wire octets over a fixed batch of sequential calls.
  const MEASURED_CALLS: u64 = 500;
  let (tx0, rx0) = wire_fn();
  let s_before = server.snapshot_server_allocs();
  let c_before = CountingAllocator::snapshot_side(AllocSide::Client);
  rt.block_on(async {
    for i in 0..MEASURED_CALLS {
      call(i).await;
    }
  });
  let c_after = CountingAllocator::snapshot_side(AllocSide::Client);
  let s_after = server.snapshot_server_allocs();
  let (tx1, rx1) = wire_fn();
  let wire_bytes = ((tx1 - tx0) + (rx1 - rx0)) as f64 / MEASURED_CALLS as f64;
  let c_delta = c_after.saturating_sub(c_before);
  let s_delta = s_after.saturating_sub(s_before);
  let s_allocs = s_delta.allocs() as f64 / MEASURED_CALLS as f64;
  let s_bytes = s_delta.bytes() as f64 / MEASURED_CALLS as f64;

  // Single caller, one call at a time for round_duration.
  let lat = rt.block_on(async {
    let mut samples_ns = Vec::with_capacity(65_536);
    let deadline = Instant::now() + round_duration;
    let mut id = 0u64;
    while Instant::now() < deadline {
      let t0 = Instant::now();
      call(id).await;
      samples_ns.push(t0.elapsed().as_nanos() as u64);
      id = id.wrapping_add(1);
    }
    LatencySummary::from_samples(&mut samples_ns)
  });

  // 64 concurrent callers on the same single connection for round_duration.
  let calls_per_sec = rt.block_on(async {
    let stop = Arc::new(AtomicBool::new(false));
    let total = Arc::new(AtomicU64::new(0));
    let mut set = JoinSet::new();
    let t_start = Instant::now();
    for worker in 0..64u64 {
      let stop = Arc::clone(&stop);
      let total = Arc::clone(&total);
      let call = call.clone();
      set.spawn(async move {
        let mut id = worker.wrapping_mul(1_000_000);
        while !stop.load(Ordering::Relaxed) {
          call(id).await;
          total.fetch_add(1, Ordering::Relaxed);
          id = id.wrapping_add(1);
        }
      });
    }
    tokio::time::sleep(round_duration).await;
    stop.store(true, Ordering::Relaxed);
    while set.join_next().await.is_some() {}
    let elapsed = t_start.elapsed().as_secs_f64();
    total.load(Ordering::Relaxed) as f64 / elapsed
  });

  RoundResult {
    median_ns: lat.median_ns as f64,
    p99_ns: lat.p99_ns as f64,
    calls_per_sec,
    wire_bytes_per_call: wire_bytes,
    client_allocs_per_call: c_delta.allocs() as f64 / MEASURED_CALLS as f64,
    client_bytes_per_call: c_delta.bytes() as f64 / MEASURED_CALLS as f64,
    server_allocs_per_call: s_allocs,
    server_bytes_per_call: s_bytes,
  }
}

fn measure_network_list_round<F, Fut>(
  rt: &Runtime,
  server: &mut ServerHandle,
  wire_fn: impl Fn() -> (u64, u64),
  call: F,
  round_duration: Duration,
) -> RoundResult
where
  F: Fn(u64) -> Fut + Clone + Send + Sync + 'static,
  Fut: std::future::Future<Output = ()> + Send + 'static,
{
  rt.block_on(async {
    for i in 0..5u64 {
      call(i).await;
    }
  });

  const MEASURED_CALLS: u64 = 20;
  let (tx0, rx0) = wire_fn();
  let s_before = server.snapshot_server_allocs();
  let c_before = CountingAllocator::snapshot_side(AllocSide::Client);
  rt.block_on(async {
    for i in 0..MEASURED_CALLS {
      call(i).await;
    }
  });
  let c_after = CountingAllocator::snapshot_side(AllocSide::Client);
  let s_after = server.snapshot_server_allocs();
  let (tx1, rx1) = wire_fn();
  let wire_bytes = ((tx1 - tx0) + (rx1 - rx0)) as f64 / MEASURED_CALLS as f64;
  let c_delta = c_after.saturating_sub(c_before);
  let s_delta = s_after.saturating_sub(s_before);
  let s_allocs = s_delta.allocs() as f64 / MEASURED_CALLS as f64;
  let s_bytes = s_delta.bytes() as f64 / MEASURED_CALLS as f64;

  let lat = rt.block_on(async {
    let mut samples_ns = Vec::with_capacity(4_096);
    let deadline = Instant::now() + round_duration;
    let mut id = 0u64;
    while Instant::now() < deadline {
      let t0 = Instant::now();
      call(id).await;
      samples_ns.push(t0.elapsed().as_nanos() as u64);
      id = id.wrapping_add(1);
    }
    LatencySummary::from_samples(&mut samples_ns)
  });

  let calls_per_sec = rt.block_on(async {
    let stop = Arc::new(AtomicBool::new(false));
    let total = Arc::new(AtomicU64::new(0));
    let mut set = JoinSet::new();
    let t_start = Instant::now();
    for worker in 0..64u64 {
      let stop = Arc::clone(&stop);
      let total = Arc::clone(&total);
      let call = call.clone();
      set.spawn(async move {
        let mut id = worker.wrapping_mul(1_000_000);
        while !stop.load(Ordering::Relaxed) {
          call(id).await;
          total.fetch_add(1, Ordering::Relaxed);
          id = id.wrapping_add(1);
        }
      });
    }
    tokio::time::sleep(round_duration).await;
    stop.store(true, Ordering::Relaxed);
    while set.join_next().await.is_some() {}
    let elapsed = t_start.elapsed().as_secs_f64();
    total.load(Ordering::Relaxed) as f64 / elapsed
  });

  RoundResult {
    median_ns: lat.median_ns as f64,
    p99_ns: lat.p99_ns as f64,
    calls_per_sec,
    wire_bytes_per_call: wire_bytes,
    client_allocs_per_call: c_delta.allocs() as f64 / MEASURED_CALLS as f64,
    client_bytes_per_call: c_delta.bytes() as f64 / MEASURED_CALLS as f64,
    server_allocs_per_call: s_allocs,
    server_bytes_per_call: s_bytes,
  }
}

fn summarize_metric(rounds: &[RoundResult], f: impl Fn(&RoundResult) -> f64) -> RoundSummary {
  let vals: Vec<f64> = rounds.iter().map(f).collect();
  RoundSummary::from_values(&vals)
}

fn print_summary_table(label: &str, rows: &[(&str, &[RoundResult])]) {
  println!("\n=== {label} ===");
  println!(
    "{:<10} | {:<26} | {:<26} | {:<28} | {:<10} | client allocs/B | server allocs/B",
    "Baseline",
    "1-caller p50 us (min..max)",
    "1-caller p99 us (min..max)",
    "64-conc calls/s (min..max)",
    "wire B",
  );
  for &(name, rounds) in rows {
    let p50 = summarize_metric(rounds, |r| r.median_ns / 1_000.0);
    let p99 = summarize_metric(rounds, |r| r.p99_ns / 1_000.0);
    let cps = summarize_metric(rounds, |r| r.calls_per_sec);
    let wire = summarize_metric(rounds, |r| r.wire_bytes_per_call);
    let ca = summarize_metric(rounds, |r| r.client_allocs_per_call);
    let cb = summarize_metric(rounds, |r| r.client_bytes_per_call);
    let sa = summarize_metric(rounds, |r| r.server_allocs_per_call);
    let sb = summarize_metric(rounds, |r| r.server_bytes_per_call);
    println!(
      "{:<10} | {:>7.2} ({:>6.2}..{:>6.2}) | {:>7.2} ({:>6.2}..{:>6.2}) | {:>9.0} ({:>7.0}..{:>7.0}) | {:>10.1} | {:>6.1}/{:>8.0} | {:>6.1}/{:>8.0}",
      name,
      p50.median,
      p50.min,
      p50.max,
      p99.median,
      p99.min,
      p99.max,
      cps.median,
      cps.min,
      cps.max,
      wire.median,
      ca.median,
      cb.median,
      sa.median,
      sb.median,
    );
  }
}

fn run_suite(rounds: usize, round_duration: Duration, two_process: bool) {
  let mode_label = if two_process {
    "two-process"
  } else {
    "one-process (two runtimes)"
  };
  println!(
    "\n>>> Starting {mode_label}: {rounds} interleaved rounds x {}s each",
    round_duration.as_secs()
  );

  let client_rt = build_runtime("client", AllocSide::Client);
  let mut b1_server = ServerHandle::start(ServerKind::B1, two_process);
  let mut b2_server = ServerHandle::start(ServerKind::B2, two_process);
  let mut b3_server = ServerHandle::start(ServerKind::B3, two_process);

  let b1_client = Arc::new(client_rt.block_on(b1::B1Client::connect(b1_server.addr())));
  let b2_client = client_rt.block_on(b2::B2Client::connect(b2_server.addr()));
  let b3_h1_client = client_rt.block_on(b3::B3H1Client::connect(b3_server.addr()));
  let b3_h2_client = client_rt.block_on(b3::B3H2Client::connect(b3_server.addr()));

  let mut b0_u = Vec::with_capacity(rounds);
  let mut b1_u = Vec::with_capacity(rounds);
  let mut b2_u = Vec::with_capacity(rounds);
  let mut b3_h1_u = Vec::with_capacity(rounds);
  let mut b3_h2_u = Vec::with_capacity(rounds);

  let mut b0_l = Vec::with_capacity(rounds);
  let mut b1_l = Vec::with_capacity(rounds);
  let mut b2_l = Vec::with_capacity(rounds);
  let mut b3_h1_l = Vec::with_capacity(rounds);
  let mut b3_h2_l = Vec::with_capacity(rounds);

  let mut b1_exp_p50 = Vec::with_capacity(rounds);
  let mut b1_exp_p99 = Vec::with_capacity(rounds);
  let mut b2_exp_p50 = Vec::with_capacity(rounds);
  let mut b2_exp_p99 = Vec::with_capacity(rounds);

  // Interleaved rounds: in each round, every baseline takes one turn before the next round starts.
  for round in 1..=rounds {
    println!("  [{mode_label}] round {round}/{rounds}: user(id)");
    b0_u.push(b0::run_user_round(round_duration));
    {
      let c = Arc::clone(&b1_client);
      let c_wire = Arc::clone(&b1_client);
      b1_u.push(measure_network_user_round(
        &client_rt,
        &mut b1_server,
        move || c_wire.wire_snapshot(),
        move |id| {
          let c = Arc::clone(&c);
          async move { c.call_user(id).await }
        },
        round_duration,
      ));
    }
    {
      let c = b2_client.clone();
      let c_wire = b2_client.clone();
      b2_u.push(measure_network_user_round(
        &client_rt,
        &mut b2_server,
        move || c_wire.wire_snapshot(),
        move |id| {
          let c = c.clone();
          async move { c.call_user(id).await }
        },
        round_duration,
      ));
    }
    {
      let c = b3_h1_client.clone();
      let c_wire = b3_h1_client.clone();
      b3_h1_u.push(measure_network_user_round(
        &client_rt,
        &mut b3_server,
        move || c_wire.wire_snapshot(),
        move |id| {
          let c = c.clone();
          async move { c.call_user(id).await }
        },
        round_duration,
      ));
    }
    {
      let c = b3_h2_client.clone();
      let c_wire = b3_h2_client.clone();
      b3_h2_u.push(measure_network_user_round(
        &client_rt,
        &mut b3_server,
        move || c_wire.wire_snapshot(),
        move |id| {
          let c = c.clone();
          async move { c.call_user(id).await }
        },
        round_duration,
      ));
    }

    println!("  [{mode_label}] round {round}/{rounds}: list(1000)");
    b0_l.push(b0::run_list_round(round_duration));
    {
      let c = Arc::clone(&b1_client);
      let c_wire = Arc::clone(&b1_client);
      b1_l.push(measure_network_list_round(
        &client_rt,
        &mut b1_server,
        move || c_wire.wire_snapshot(),
        move |id| {
          let c = Arc::clone(&c);
          async move { c.call_list(id).await }
        },
        round_duration,
      ));
    }
    {
      let c = b2_client.clone();
      let c_wire = b2_client.clone();
      b2_l.push(measure_network_list_round(
        &client_rt,
        &mut b2_server,
        move || c_wire.wire_snapshot(),
        move |id| {
          let c = c.clone();
          async move { c.call_list(id).await }
        },
        round_duration,
      ));
    }
    {
      let c = b3_h1_client.clone();
      let c_wire = b3_h1_client.clone();
      b3_h1_l.push(measure_network_list_round(
        &client_rt,
        &mut b3_server,
        move || c_wire.wire_snapshot(),
        move |id| {
          let c = c.clone();
          async move { c.call_list(id).await }
        },
        round_duration,
      ));
    }
    {
      let c = b3_h2_client.clone();
      let c_wire = b3_h2_client.clone();
      b3_h2_l.push(measure_network_list_round(
        &client_rt,
        &mut b3_server,
        move || c_wire.wire_snapshot(),
        move |id| {
          let c = c.clone();
          async move { c.call_list(id).await }
        },
        round_duration,
      ));
    }

    println!("  [{mode_label}] round {round}/{rounds}: 1 GiB export contention (B1, B2)");
    let (lat1, _) = client_rt.block_on(b1_client.run_export_contention());
    b1_exp_p50.push(lat1.median_ns as f64 / 1_000.0);
    b1_exp_p99.push(lat1.p99_ns as f64 / 1_000.0);

    let (lat2, _) = client_rt.block_on(b2_client.run_export_contention());
    b2_exp_p50.push(lat2.median_ns as f64 / 1_000.0);
    b2_exp_p99.push(lat2.p99_ns as f64 / 1_000.0);
  }

  print_summary_table(
    &format!("Single user(id) — {mode_label}"),
    &[
      ("B0", &b0_u),
      ("B1", &b1_u),
      ("B2", &b2_u),
      ("B3-h1", &b3_h1_u),
      ("B3-h2", &b3_h2_u),
    ],
  );
  print_summary_table(
    &format!("List of 1,000 users — {mode_label}"),
    &[
      ("B0", &b0_l),
      ("B1", &b1_l),
      ("B2", &b2_l),
      ("B3-h1", &b3_h1_l),
      ("B3-h2", &b3_h2_l),
    ],
  );

  let b1_s50 = RoundSummary::from_values(&b1_exp_p50);
  let b1_s99 = RoundSummary::from_values(&b1_exp_p99);
  let b2_s50 = RoundSummary::from_values(&b2_exp_p50);
  let b2_s99 = RoundSummary::from_values(&b2_exp_p99);
  println!("\n=== 1 GiB export (16 KiB pieces) beside 1,000 small calls — {mode_label} ===");
  println!(
    "B1: small-call p50 = {:.2} us ({:.2}..{:.2}), p99 = {:.2} us ({:.2}..{:.2})",
    b1_s50.median, b1_s50.min, b1_s50.max, b1_s99.median, b1_s99.min, b1_s99.max
  );
  println!(
    "B2: small-call p50 = {:.2} us ({:.2}..{:.2}), p99 = {:.2} us ({:.2}..{:.2})",
    b2_s50.median, b2_s50.min, b2_s50.max, b2_s99.median, b2_s99.min, b2_s99.max
  );

  println!("\n=== Per-round details — {mode_label} ===");
  for round in 0..rounds {
    let r = round + 1;
    println!(
      "round {r:02} user: B0={:.2}/{:.2}us/{:.0}cps | B1={:.2}/{:.2}us/{:.0}cps | B2={:.2}/{:.2}us/{:.0}cps | B3-h1={:.2}/{:.2}us/{:.0}cps | B3-h2={:.2}/{:.2}us/{:.0}cps",
      b0_u[round].median_ns / 1_000.0,
      b0_u[round].p99_ns / 1_000.0,
      b0_u[round].calls_per_sec,
      b1_u[round].median_ns / 1_000.0,
      b1_u[round].p99_ns / 1_000.0,
      b1_u[round].calls_per_sec,
      b2_u[round].median_ns / 1_000.0,
      b2_u[round].p99_ns / 1_000.0,
      b2_u[round].calls_per_sec,
      b3_h1_u[round].median_ns / 1_000.0,
      b3_h1_u[round].p99_ns / 1_000.0,
      b3_h1_u[round].calls_per_sec,
      b3_h2_u[round].median_ns / 1_000.0,
      b3_h2_u[round].p99_ns / 1_000.0,
      b3_h2_u[round].calls_per_sec,
    );
    println!(
      "round {r:02} list: B0={:.2}/{:.2}us/{:.0}cps | B1={:.2}/{:.2}us/{:.0}cps | B2={:.2}/{:.2}us/{:.0}cps | B3-h1={:.2}/{:.2}us/{:.0}cps | B3-h2={:.2}/{:.2}us/{:.0}cps",
      b0_l[round].median_ns / 1_000.0,
      b0_l[round].p99_ns / 1_000.0,
      b0_l[round].calls_per_sec,
      b1_l[round].median_ns / 1_000.0,
      b1_l[round].p99_ns / 1_000.0,
      b1_l[round].calls_per_sec,
      b2_l[round].median_ns / 1_000.0,
      b2_l[round].p99_ns / 1_000.0,
      b2_l[round].calls_per_sec,
      b3_h1_l[round].median_ns / 1_000.0,
      b3_h1_l[round].p99_ns / 1_000.0,
      b3_h1_l[round].calls_per_sec,
      b3_h2_l[round].median_ns / 1_000.0,
      b3_h2_l[round].p99_ns / 1_000.0,
      b3_h2_l[round].calls_per_sec,
    );
    println!(
      "round {r:02} export: B1={:.2}/{:.2}us | B2={:.2}/{:.2}us",
      b1_exp_p50[round], b1_exp_p99[round], b2_exp_p50[round], b2_exp_p99[round],
    );
  }
}

fn main() {
  let args: Vec<String> = std::env::args().skip(1).collect();
  let mut rounds = 10usize;
  let mut round_secs = 3u64;
  let mut mode = Mode::Both;

  let mut idx = 0;
  while idx < args.len() {
    match args[idx].as_str() {
      "--serve" => {
        let kind_str = args.get(idx + 1).expect("--serve requires b1|b2|b3");
        let kind = ServerKind::from_arg(kind_str).expect("invalid server kind");
        run_server_process(kind);
        return;
      }
      "--rounds" => {
        rounds = args
          .get(idx + 1)
          .expect("--rounds requires a number")
          .parse()
          .expect("valid rounds");
        idx += 2;
      }
      "--round-secs" => {
        round_secs = args
          .get(idx + 1)
          .expect("--round-secs requires a number")
          .parse()
          .expect("valid round-secs");
        idx += 2;
      }
      "--mode" => {
        mode = match args.get(idx + 1).map(String::as_str) {
          Some("in-process") => Mode::InProcess,
          Some("two-process") => Mode::TwoProcess,
          Some("both") => Mode::Both,
          _ => panic!("--mode must be in-process, two-process, or both"),
        };
        idx += 2;
      }
      other => panic!("unknown argument: {other}"),
    }
  }

  let round_duration = Duration::from_secs(round_secs);
  match mode {
    Mode::InProcess => run_suite(rounds, round_duration, false),
    Mode::TwoProcess => run_suite(rounds, round_duration, true),
    Mode::Both => {
      run_suite(rounds, round_duration, false);
      run_suite(rounds, round_duration, true);
    }
  }
}
