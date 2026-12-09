//! Rolling statistics: fixed windows, nearest-rank percentiles, weighted TPS.
//!
//! Ports spark's `RollingAverage` (`spark-common`, `util/RollingAverage.java`)
//! and PaperMC's `TpsRollingAverage` (`SparkTickStatistics.TpsRollingAverage`).
//! Percentiles are nearest-rank (`ceil(p * (n - 1))`), never interpolated, so a
//! `/spark tps` comparison against the JVM plugin agrees digit-for-digit.

use std::collections::VecDeque;

use crate::{Error, Nanos, Result, Summary};

const NANOS_PER_SEC: f64 = 1_000_000_000.0;

/// A fixed-size rolling window of `f64` samples with an O(1) running mean.
///
/// New samples evict the oldest once the capacity is reached. An empty window
/// reports `0.0` for every statistic, matching spark's `RollingAverage`.
#[derive(Debug, Clone)]
pub struct RollingWindow {
    capacity: usize,
    values: VecDeque<f64>,
    total: f64,
}

impl RollingWindow {
    /// Creates a window holding at most `window` samples (0 is treated as 1).
    pub fn new(window: usize) -> Self {
        let capacity = window.max(1);
        Self {
            capacity,
            values: VecDeque::with_capacity(capacity),
            total: 0.0,
        }
    }

    /// Appends a sample, evicting the oldest when the window is full.
    pub fn push(&mut self, value: f64) {
        self.total += value;
        self.values.push_back(value);
        if self.values.len() > self.capacity
            && let Some(old) = self.values.pop_front()
        {
            self.total -= old;
        }
    }

    /// Number of live samples.
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// Whether no sample has been pushed.
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// Maximum number of samples the window retains.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Arithmetic mean of the live samples, or `0.0` when empty.
    pub fn mean(&self) -> f64 {
        if self.values.is_empty() {
            0.0
        } else {
            self.total / self.values.len() as f64
        }
    }

    /// The sample at the nearest rank for `percentile` in `[0, 1]`.
    ///
    /// Returns [`Error::InvalidArgument`] outside that range. An empty window
    /// yields `0.0`, as spark's `RollingAverage.percentile` does.
    pub fn percentile(&self, percentile: f64) -> Result<f64> {
        if !(0.0..=1.0).contains(&percentile) {
            return Err(Error::InvalidArgument(format!(
                "invalid percentile {percentile}"
            )));
        }
        if self.values.is_empty() {
            return Ok(0.0);
        }
        let mut sorted: Vec<f64> = self.values.iter().copied().collect();
        sorted.sort_by(f64::total_cmp);
        Ok(nearest_rank(&sorted, percentile))
    }

    /// min / median / p95 / max / mean snapshot; empty yields [`Summary::ZERO`].
    pub fn summary(&self) -> Summary {
        if self.values.is_empty() {
            return Summary::ZERO;
        }
        let mut sorted: Vec<f64> = self.values.iter().copied().collect();
        sorted.sort_by(f64::total_cmp);
        Summary {
            mean: self.mean(),
            min: sorted[0],
            max: sorted[sorted.len() - 1],
            median: nearest_rank(&sorted, 0.5),
            p95: nearest_rank(&sorted, 0.95),
        }
    }
}

/// spark/PaperMC's time-weighted TPS average, seeded with a healthy baseline.
///
/// Each slot starts as `target_tps` over one second, so early readings blend
/// towards 20 TPS instead of spiking from zero. `add` replaces one slot per
/// sample and the average is `sum(tps * elapsed) / sum(elapsed)`.
#[derive(Debug, Clone)]
pub struct TpsWindow {
    samples: Vec<f64>,
    times: Vec<f64>,
    index: usize,
    time: f64,
    total: f64,
}

impl TpsWindow {
    /// Creates a window of `samples` slots seeded with `target_tps` per second.
    pub fn new(samples: usize, target_tps: u32) -> Self {
        let size = samples.max(1);
        let target = target_tps as f64;
        Self {
            samples: vec![target; size],
            times: vec![NANOS_PER_SEC; size],
            index: 0,
            time: NANOS_PER_SEC * size as f64,
            total: target * NANOS_PER_SEC * size as f64,
        }
    }

    /// Records one `tps` reading that spanned `elapsed` nanoseconds.
    pub fn add(&mut self, tps: f64, elapsed: Nanos) {
        let elapsed = elapsed as f64;
        self.time -= self.times[self.index];
        self.total -= self.samples[self.index] * self.times[self.index];
        self.samples[self.index] = tps;
        self.times[self.index] = elapsed;
        self.time += elapsed;
        self.total += tps * elapsed;
        self.index = (self.index + 1) % self.samples.len();
    }

    /// Time-weighted average TPS over the live slots.
    pub fn average(&self) -> f64 {
        if self.time <= 0.0 {
            0.0
        } else {
            self.total / self.time
        }
    }

    /// Number of slots in the window.
    pub fn len(&self) -> usize {
        self.samples.len()
    }

    /// Whether the window has no slots (never true; present for clippy).
    pub fn is_empty(&self) -> bool {
        self.samples.is_empty()
    }
}

fn nearest_rank(sorted: &[f64], percentile: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let rank = (percentile * (sorted.len() - 1) as f64).ceil() as usize;
    sorted[rank.min(sorted.len() - 1)]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn approx(a: f64, b: f64) {
        assert!((a - b).abs() < 1e-9, "expected {b}, got {a}");
    }

    #[test]
    fn window_wraps() {
        let mut window = RollingWindow::new(2);
        window.push(1.0);
        window.push(2.0);
        window.push(3.0);
        assert_eq!(window.len(), 2);
        approx(window.mean(), 2.5);
    }

    #[test]
    fn mean_after_eviction() {
        let mut window = RollingWindow::new(3);
        for value in [10.0, 20.0, 30.0, 40.0] {
            window.push(value);
        }
        approx(window.mean(), 30.0);
    }

    #[test]
    fn empty_window_is_zero() {
        let window = RollingWindow::new(4);
        assert!(window.is_empty());
        approx(window.mean(), 0.0);
        assert_eq!(window.summary(), Summary::ZERO);
        approx(window.percentile(0.5).unwrap(), 0.0);
    }

    #[test]
    fn median_even_count() {
        let mut window = RollingWindow::new(4);
        for value in [1.0, 2.0, 3.0, 4.0] {
            window.push(value);
        }
        // nearest rank of 0.5 over n=4 is ceil(0.5*3)=2 -> the upper middle.
        approx(window.percentile(0.5).unwrap(), 3.0);
    }

    #[test]
    fn p95_nearest_rank() {
        let mut window = RollingWindow::new(20);
        for value in 1..=20 {
            window.push(value as f64);
        }
        // ceil(0.95 * 19) = 19 -> the last (index 19) value.
        approx(window.percentile(0.95).unwrap(), 20.0);
        approx(window.percentile(0.5).unwrap(), 11.0);
    }

    #[test]
    fn percentile_out_of_range_errors() {
        let mut window = RollingWindow::new(2);
        window.push(1.0);
        assert!(matches!(
            window.percentile(1.1),
            Err(Error::InvalidArgument(_))
        ));
        assert!(matches!(
            window.percentile(-0.1),
            Err(Error::InvalidArgument(_))
        ));
        assert!(matches!(
            window.percentile(f64::NAN),
            Err(Error::InvalidArgument(_))
        ));
    }

    #[test]
    fn summary_from_window_matches_individual_getters() {
        let mut window = RollingWindow::new(10);
        for value in [5.0, 1.0, 9.0, 3.0, 7.0] {
            window.push(value);
        }
        let summary = window.summary();
        approx(summary.mean, window.mean());
        approx(summary.min, 1.0);
        approx(summary.max, 9.0);
        approx(summary.median, window.percentile(0.5).unwrap());
        approx(summary.p95, window.percentile(0.95).unwrap());
    }

    #[test]
    fn seed_blends_with_first_samples() {
        let mut window = TpsWindow::new(5, 20);
        approx(window.average(), 20.0);
        window.add(10.0, 1_000_000_000);
        // total = 20*5s - 20*1s + 10*1s over 5s = 18 tps.
        approx(window.average(), 18.0);
    }

    #[test]
    fn weighted_not_arithmetic() {
        let mut window = TpsWindow::new(3, 20);
        window.add(0.0, 3_000_000_000);
        // Weighted: (20*1s*3 - 20*1s + 0*3s) / (3s - 1s + 3s) = 8 tps.
        // A plain average of the slots would be (0+20+20)/3 = 13.33.
        approx(window.average(), 8.0);
    }

    #[test]
    fn window_rollover() {
        let mut window = TpsWindow::new(1, 20);
        approx(window.average(), 20.0);
        window.add(10.0, 1_000_000_000);
        approx(window.average(), 10.0);
        window.add(30.0, 1_000_000_000);
        approx(window.average(), 30.0);
    }
}
