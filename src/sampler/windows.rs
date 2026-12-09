//! Per-window statistics and the GC/allocator baseline shape.
//!
//! Ports spark's `WindowStatisticsCollector`: one entry per 60 s profiling
//! window carrying TPS, tick duration, tick count, CPU and census counts so a
//! viewer can correlate a spike with the right slice. JVM GC counters do not
//! exist here; [`GcBaseline`] keeps the delta shape for the host's allocator
//! counters when it has them.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::sampler::trie::WINDOW_SIZE_MILLIS;

/// The value snapshot recorded when a window closes.
///
/// Upstream fills these from live platform providers; hosts that lack one
/// leave the corresponding field at zero.
#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize)]
pub struct WindowSample {
    pub tps: f64,
    pub mspt_median: f64,
    pub mspt_max: f64,
    pub cpu_process: f64,
    pub cpu_system: f64,
    pub players: u32,
    pub entities: u32,
    pub tile_entities: u32,
    pub chunks: u32,
}

/// One exported 60 s window.
#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize)]
pub struct WindowStatistics {
    pub start_time: f64,
    pub end_time: f64,
    pub duration: u64,
    pub tps: f64,
    pub mspt_median: f64,
    pub mspt_max: f64,
    pub ticks: u32,
    pub cpu_process: f64,
    pub cpu_system: f64,
    pub players: u32,
    pub entities: u32,
    pub tile_entities: u32,
    pub chunks: u32,
}

/// A monotonic counter snapshot whose difference describes one profiler run.
///
/// On the JVM these are GC collections and pause milliseconds; on a Rust
/// server the same shape carries allocator counters when the host exposes
/// them. A missing source leaves both at zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct GcBaseline {
    pub collections: u64,
    pub pause_millis: u64,
}

impl GcBaseline {
    /// Counters accumulated since this baseline, saturating at zero.
    pub fn delta(self, later: GcBaseline) -> GcBaseline {
        GcBaseline {
            collections: later.collections.saturating_sub(self.collections),
            pause_millis: later.pause_millis.saturating_sub(self.pause_millis),
        }
    }
}

/// Records one row per profiler window, plus the tick counter window deltas.
#[derive(Debug, Clone, Default)]
pub struct WindowStatisticsCollector {
    start_times: BTreeMap<u32, f64>,
    stats: BTreeMap<u32, WindowStatistics>,
    pending_ticks: u32,
    total_ticks: u32,
    gc_baseline: GcBaseline,
    has_gc_baseline: bool,
}

impl WindowStatisticsCollector {
    pub fn new() -> Self {
        Self::default()
    }

    /// Notes when a window began (spark's `recordWindowStartTime`).
    pub fn record_start_time(&mut self, window: u32, at_ms: f64) {
        self.start_times.insert(window, at_ms);
    }

    /// When a window began, if it was recorded.
    pub fn start_time(&self, window: u32) -> Option<f64> {
        self.start_times.get(&window).copied()
    }

    /// Counts one completed tick.
    pub fn count_tick(&mut self) {
        self.pending_ticks = self.pending_ticks.saturating_add(1);
        self.total_ticks = self.total_ticks.saturating_add(1);
    }

    /// Ticks counted since the last measurement, without resetting.
    pub fn pending_ticks(&self) -> u32 {
        self.pending_ticks
    }

    /// Every tick counted during the profile.
    pub fn total_ticks(&self) -> u32 {
        self.total_ticks
    }

    /// Records a window once; later calls are ignored (spark's `computeIfAbsent`).
    pub fn measure_now(&mut self, window: u32, at_ms: f64, sample: WindowSample) {
        if self.stats.contains_key(&window) {
            return;
        }

        let start_time = self
            .start_times
            .get(&window)
            .copied()
            .unwrap_or(at_ms - WINDOW_SIZE_MILLIS as f64);
        let duration = (at_ms - start_time).max(0.0) as u64;
        let ticks = std::mem::take(&mut self.pending_ticks);

        self.stats.insert(
            window,
            WindowStatistics {
                start_time,
                end_time: at_ms,
                duration,
                tps: sample.tps,
                mspt_median: sample.mspt_median,
                mspt_max: sample.mspt_max,
                ticks,
                cpu_process: sample.cpu_process,
                cpu_system: sample.cpu_system,
                players: sample.players,
                entities: sample.entities,
                tile_entities: sample.tile_entities,
                chunks: sample.chunks,
            },
        );
    }

    /// Adds zeroed rows for windows the exporter must include.
    pub fn ensure_all(&mut self, windows: &[u32]) {
        for window in windows {
            self.stats.entry(*window).or_insert(WindowStatistics {
                duration: WINDOW_SIZE_MILLIS as u64,
                ..WindowStatistics::default()
            });
        }
    }

    /// Drops windows for which `keep` is false, including their start times.
    pub fn prune(&mut self, keep: impl Fn(u32) -> bool) {
        self.stats.retain(|window, _| keep(*window));
        self.start_times.retain(|window, _| keep(*window));
    }

    /// Recorded windows in stable order.
    pub fn export(&self) -> &BTreeMap<u32, WindowStatistics> {
        &self.stats
    }

    pub fn len(&self) -> usize {
        self.stats.len()
    }

    pub fn is_empty(&self) -> bool {
        self.stats.is_empty()
    }

    /// Reads the first counter snapshot of the profile.
    pub fn set_gc_baseline(&mut self, baseline: GcBaseline) {
        self.gc_baseline = baseline;
        self.has_gc_baseline = true;
    }

    pub fn has_gc_baseline(&self) -> bool {
        self.has_gc_baseline
    }

    /// Counters accumulated since [`Self::set_gc_baseline`]; zero without one.
    pub fn gc_delta(&self, current: GcBaseline) -> GcBaseline {
        if self.has_gc_baseline {
            self.gc_baseline.delta(current)
        } else {
            GcBaseline::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn measure_records_and_resets_ticks() {
        let mut collector = WindowStatisticsCollector::new();
        collector.record_start_time(10, 0.0);
        collector.count_tick();
        collector.count_tick();
        collector.measure_now(
            10,
            60_000.0,
            WindowSample {
                tps: 19.5,
                mspt_median: 49.0,
                mspt_max: 80.0,
                ..WindowSample::default()
            },
        );

        let window = collector.export().get(&10).unwrap();
        assert_eq!(window.start_time, 0.0);
        assert_eq!(window.end_time, 60_000.0);
        assert_eq!(window.duration, 60_000);
        assert_eq!(window.ticks, 2);
        assert_eq!(window.tps, 19.5);
        assert_eq!(collector.pending_ticks(), 0);
        assert_eq!(collector.total_ticks(), 2);
    }

    #[test]
    fn missing_start_time_is_guessed() {
        let mut collector = WindowStatisticsCollector::new();
        collector.measure_now(3, 120_000.0, WindowSample::default());
        let window = collector.export().get(&3).unwrap();
        assert_eq!(window.start_time, 60_000.0);
        assert_eq!(window.duration, 60_000);
    }

    #[test]
    fn measure_is_once_per_window() {
        let mut collector = WindowStatisticsCollector::new();
        collector.measure_now(
            1,
            60_000.0,
            WindowSample {
                tps: 20.0,
                ..Default::default()
            },
        );
        collector.measure_now(
            1,
            61_000.0,
            WindowSample {
                tps: 10.0,
                ..Default::default()
            },
        );
        assert_eq!(collector.export().get(&1).unwrap().tps, 20.0);
    }

    #[test]
    fn ensure_adds_zero_windows() {
        let mut collector = WindowStatisticsCollector::new();
        collector.ensure_all(&[1, 2]);
        assert_eq!(collector.len(), 2);
        assert_eq!(collector.export().get(&1).unwrap().duration, 60_000);
        assert!(collector.export().get(&2).unwrap().tps == 0.0);
    }

    #[test]
    fn prune_removes_windows_and_start_times() {
        let mut collector = WindowStatisticsCollector::new();
        collector.record_start_time(1, 0.0);
        collector.record_start_time(5, 240_000.0);
        collector.measure_now(1, 60_000.0, WindowSample::default());
        collector.measure_now(5, 300_000.0, WindowSample::default());
        collector.prune(|window| window >= 5);
        assert!(collector.export().get(&1).is_none());
        assert!(collector.export().get(&5).is_some());
        assert!(collector.start_time(1).is_none());
    }

    #[test]
    fn gc_baseline_delta() {
        let baseline = GcBaseline {
            collections: 10,
            pause_millis: 500,
        };
        let later = GcBaseline {
            collections: 14,
            pause_millis: 750,
        };
        assert_eq!(
            baseline.delta(later),
            GcBaseline {
                collections: 4,
                pause_millis: 250
            }
        );
        assert_eq!(later.delta(baseline), GcBaseline::default());

        let mut collector = WindowStatisticsCollector::new();
        assert_eq!(collector.gc_delta(later), GcBaseline::default());
        collector.set_gc_baseline(baseline);
        assert!(collector.has_gc_baseline());
        assert_eq!(collector.gc_delta(later).collections, 4);
    }

    #[test]
    fn total_ticks_counts_every_tick() {
        let mut collector = WindowStatisticsCollector::new();
        for _ in 0..7 {
            collector.count_tick();
        }
        collector.measure_now(1, 60_000.0, WindowSample::default());
        collector.count_tick();
        assert_eq!(collector.total_ticks(), 8);
        assert_eq!(collector.pending_ticks(), 1);
    }
}
