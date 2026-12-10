use crate::metrics::{ProcDelta, ProcSnapshot, SystemDelta, SystemSnapshot};
use anyhow::{Result, bail};
use hdrhistogram::{Histogram, errors::CreationError};
use serde::Serialize;
use std::{
    fs,
    future::Future,
    path::Path,
    time::{Duration, Instant},
};

/// Timing of the database preparation phases shared by the benchmark lanes.
#[derive(Debug, Serialize)]
pub struct SetupTimings {
    #[serde(rename = "open_s")]
    pub open: f64,
    #[serde(rename = "prefill_s")]
    pub prefill: f64,
    #[serde(rename = "warmup_s")]
    pub warmup: f64,
}

/// Start/finish boundary for a measured single-client workload or database open.
pub struct MeasurementInterval {
    system_before: SystemSnapshot,
    process_before: ProcSnapshot,
    started: Instant,
}

#[derive(Debug)]
pub struct MeasuredInterval {
    pub elapsed: Duration,
    pub process: ProcDelta,
    pub system_before: SystemSnapshot,
    pub system_after: SystemSnapshot,
    pub system_delta: SystemDelta,
}

impl MeasurementInterval {
    #[must_use = "the interval retains the initial measurements needed to measure elapsed work"]
    pub fn start() -> Self {
        let system_before = SystemSnapshot::capture();
        let process_before = ProcSnapshot::capture();
        let started = Instant::now();
        Self {
            system_before,
            process_before,
            started,
        }
    }

    #[must_use = "the completed measurement contains elapsed time and resource deltas"]
    pub fn finish(self) -> MeasuredInterval {
        let elapsed = self.started.elapsed();
        let process_after = ProcSnapshot::capture();
        let system_after = SystemSnapshot::capture();
        MeasuredInterval {
            elapsed,
            process: self.process_before.delta(&process_after, elapsed),
            system_delta: self.system_before.delta(&system_after),
            system_before: self.system_before,
            system_after,
        }
    }
}

/// Flat fixed-work measurement fields shared by single-client lanes.
#[derive(Debug, Serialize)]
pub struct WorkMeasurement {
    ops_requested: u64,
    ops_completed: u64,
    elapsed_s: f64,
    ops_per_s: f64,
    measured_process: ProcDelta,
    system_before: SystemSnapshot,
    system_after: SystemSnapshot,
    measured_system_delta: SystemDelta,
}

impl MeasuredInterval {
    /// Validate the actual operation count before publishing a measurement.
    ///
    /// # Errors
    /// Rejects empty, incomplete, or zero-duration work.
    pub fn fixed_work(self, requested: u64, completed: u64) -> Result<WorkMeasurement> {
        if requested == 0 || requested != completed || self.elapsed.is_zero() {
            bail!(
                "invalid fixed-work measurement: requested={requested}, completed={completed}, elapsed={:?}",
                self.elapsed
            );
        }
        Ok(WorkMeasurement {
            ops_requested: requested,
            ops_completed: completed,
            elapsed_s: self.elapsed.as_secs_f64(),
            ops_per_s: count_as_f64(completed) / self.elapsed.as_secs_f64(),
            measured_process: self.process,
            system_before: self.system_before,
            system_after: self.system_after,
            measured_system_delta: self.system_delta,
        })
    }
}

const HIST_MAX_NS: u64 = 60_000_000_000;

#[derive(Debug, Serialize)]
pub struct Quantiles {
    count: u64,
    p50_us: f64,
    p95_us: f64,
    p99_us: f64,
    p999_us: f64,
    max_us: f64,
}

/// Create the bounded latency histogram used by benchmark measurements.
///
/// # Errors
/// Returns [`CreationError`] if the fixed histogram configuration is rejected by hdrhistogram.
pub fn histogram() -> Result<Histogram<u64>, CreationError> {
    Histogram::new_with_bounds(1, HIST_MAX_NS, 3)
}

fn duration_millis_u64(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

#[must_use = "the converted count is used to calculate benchmark rates"]
#[expect(
    clippy::cast_precision_loss,
    reason = "benchmark rates are reported as f64; sub-unit precision above 2^53 operations is immaterial"
)]
pub const fn count_as_f64(value: u64) -> f64 {
    value as f64
}

pub fn record_duration(histogram: &mut Histogram<u64>, duration: Duration) {
    let ns = u64::try_from(duration.as_nanos().min(u128::from(HIST_MAX_NS))).unwrap_or(HIST_MAX_NS);
    let _ = histogram.record(ns.max(1));
}

#[must_use = "the returned quantiles describe recorded latency samples"]
pub fn quantiles(histogram: &Histogram<u64>) -> Quantiles {
    let us = |value: u64| Duration::from_nanos(value).as_secs_f64() * 1_000_000.0;
    if histogram.is_empty() {
        return Quantiles {
            count: 0,
            p50_us: 0.0,
            p95_us: 0.0,
            p99_us: 0.0,
            p999_us: 0.0,
            max_us: 0.0,
        };
    }
    Quantiles {
        count: histogram.len(),
        p50_us: us(histogram.value_at_quantile(0.50)),
        p95_us: us(histogram.value_at_quantile(0.95)),
        p99_us: us(histogram.value_at_quantile(0.99)),
        p999_us: us(histogram.value_at_quantile(0.999)),
        max_us: us(histogram.max()),
    }
}

#[must_use = "the returned peak resident size is a benchmark memory measurement"]
pub fn peak_rss_kib() -> u64 {
    let Ok(status) = fs::read_to_string("/proc/self/status") else {
        return 0;
    };
    status
        .lines()
        .find_map(|line| {
            let rest = line.strip_prefix("VmHWM:")?;
            rest.split_whitespace().next()?.parse().ok()
        })
        .unwrap_or(0)
}

#[must_use = "the returned byte count is a benchmark storage measurement"]
pub fn dir_size(path: &Path) -> u64 {
    fn walk(path: &Path, sum: &mut u64) {
        let Ok(metadata) = fs::symlink_metadata(path) else {
            return;
        };
        if metadata.is_file() {
            *sum = sum.saturating_add(metadata.len());
            return;
        }
        let Ok(entries) = fs::read_dir(path) else {
            return;
        };
        for entry in entries.flatten() {
            walk(&entry.path(), sum);
        }
    }

    let mut bytes = 0;
    walk(path, &mut bytes);
    bytes
}

#[derive(Debug, Serialize)]
pub struct SettleSample {
    elapsed_ms: u64,
    interval_ms: u64,
    db_bytes: u64,
    process: ProcDelta,
    system: SystemDelta,
}

#[derive(Debug, Serialize)]
pub struct SettleMeasurement {
    requested_ms: u64,
    sample_ms: u64,
    elapsed_s: f64,
    db_bytes_before: u64,
    db_bytes_after: u64,
    process: ProcDelta,
    system: SystemDelta,
    samples: Vec<SettleSample>,
}

pub async fn measure_settle<S, F>(
    path: &Path,
    requested_ms: u64,
    sample_ms: u64,
    mut sleep: S,
) -> Option<SettleMeasurement>
where
    S: FnMut(Duration) -> F,
    F: Future<Output = ()>,
{
    if requested_ms == 0 {
        return None;
    }

    let sample_ms = sample_ms.max(1);
    let started = Instant::now();
    let total_proc_before = ProcSnapshot::capture();
    let total_sys_before = SystemSnapshot::capture();
    let db_bytes_before = dir_size(path);
    let mut prev_proc = total_proc_before.clone();
    let mut prev_sys = total_sys_before.clone();
    let mut prev_elapsed = Duration::ZERO;
    let mut samples = Vec::new();

    while duration_millis_u64(started.elapsed()) < requested_ms {
        let elapsed = started.elapsed();
        let remaining_ms = requested_ms
            .saturating_sub(duration_millis_u64(elapsed))
            .max(1);
        sleep(Duration::from_millis(remaining_ms.min(sample_ms))).await;

        let now_elapsed = started.elapsed();
        let now_proc = ProcSnapshot::capture();
        let now_sys = SystemSnapshot::capture();
        let interval = now_elapsed.saturating_sub(prev_elapsed);
        samples.push(SettleSample {
            elapsed_ms: duration_millis_u64(now_elapsed),
            interval_ms: duration_millis_u64(interval),
            db_bytes: dir_size(path),
            process: prev_proc.delta(&now_proc, interval),
            system: prev_sys.delta(&now_sys),
        });
        prev_proc = now_proc;
        prev_sys = now_sys;
        prev_elapsed = now_elapsed;
    }

    let total_elapsed = started.elapsed();
    let total_proc_after = ProcSnapshot::capture();
    let total_sys_after = SystemSnapshot::capture();
    Some(SettleMeasurement {
        requested_ms,
        sample_ms,
        elapsed_s: total_elapsed.as_secs_f64(),
        db_bytes_before,
        db_bytes_after: dir_size(path),
        process: total_proc_before.delta(&total_proc_after, total_elapsed),
        system: total_sys_before.delta(&total_sys_after),
        samples,
    })
}

#[cfg(test)]
mod interval_tests {
    use super::{MeasuredInterval, MeasurementInterval};
    use anyhow::Result;
    use std::time::Duration;

    #[test]
    fn fixed_work_is_complete_and_serializes_existing_field_names() -> Result<()> {
        let interval = || MeasuredInterval {
            elapsed: Duration::from_secs(2),
            process: crate::metrics::ProcDelta::default(),
            system_before: crate::metrics::SystemSnapshot::default(),
            system_after: crate::metrics::SystemSnapshot::default(),
            system_delta: crate::metrics::SystemDelta::default(),
        };
        assert!(interval().fixed_work(7, 6).is_err());
        assert!(interval().fixed_work(0, 0).is_err());
        let work = serde_json::to_value(interval().fixed_work(8, 8)?)?;
        assert_eq!(work["ops_requested"], 8);
        assert_eq!(work["ops_completed"], 8);
        assert_eq!(work["elapsed_s"], 2.0);
        assert_eq!(work["ops_per_s"], 4.0);
        assert!(work["measured_process"].is_object());
        assert!(work["system_before"].is_object());
        assert!(work["system_after"].is_object());
        assert!(work["measured_system_delta"].is_object());
        let _captured = MeasurementInterval::start().finish();
        Ok(())
    }
}
