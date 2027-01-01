//! Summary statistics across samples and across interleaved benchmark rounds.

/// Percentile summary of a latency sample set in nanoseconds.
#[derive(Clone, Copy, Debug, Default)]
pub struct LatencySummary {
  pub median_ns: u64,
  pub p99_ns: u64,
}

impl LatencySummary {
  /// Computes median (p50) and p99 from `samples_ns` (sorting in place).
  pub fn from_samples(samples_ns: &mut [u64]) -> Self {
    if samples_ns.is_empty() {
      return Self::default();
    }
    samples_ns.sort_unstable();
    let n = samples_ns.len();
    let median_ns = samples_ns[n / 2];
    let p99_idx = ((n.saturating_mul(99)).div_ceil(100))
      .saturating_sub(1)
      .min(n - 1);
    let p99_ns = samples_ns[p99_idx];
    Self { median_ns, p99_ns }
  }
}

/// Median, minimum (least), and maximum (most) across benchmark rounds.
#[derive(Clone, Copy, Debug, Default)]
pub struct RoundSummary {
  pub median: f64,
  pub min: f64,
  pub max: f64,
}

impl RoundSummary {
  /// Computes median, min, and max from `values` without dropping any round.
  pub fn from_values(values: &[f64]) -> Self {
    if values.is_empty() {
      return Self::default();
    }
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    let n = sorted.len();
    let median = if n % 2 == 1 {
      sorted[n / 2]
    } else {
      0.5 * (sorted[n / 2 - 1] + sorted[n / 2])
    };
    Self {
      median,
      min: sorted[0],
      max: sorted[n - 1],
    }
  }
}

/// Measurement result for one benchmark round on one baseline and workload.
#[derive(Clone, Copy, Debug, Default)]
pub struct RoundResult {
  pub median_ns: f64,
  pub p99_ns: f64,
  pub calls_per_sec: f64,
  pub wire_bytes_per_call: f64,
  pub client_allocs_per_call: f64,
  pub client_bytes_per_call: f64,
  pub server_allocs_per_call: f64,
  pub server_bytes_per_call: f64,
}
