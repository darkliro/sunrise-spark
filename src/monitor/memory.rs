//! System and process memory: RSS, virtual, physical, swap, allocation rate.
//!
//! Ports spark's `SystemMemoryInfo` and `MemoryMonitor`
//! (`monitor/memory/*.java`). The host supplies counters through
//! `ServerMetricsHost::memory_stats` or explicit [`MemoryMonitor::observe`]
//! calls; this crate never reads process tables itself.

use sunrise_plugin_sdk::server_metrics::MemoryStats;

use crate::Nanos;

/// System-wide memory figures in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MemoryInfo {
    pub total_physical: u64,
    pub available_physical: u64,
    pub total_swap: u64,
    pub free_swap: u64,
}

impl MemoryInfo {
    /// Physical memory in use (total minus available).
    pub fn used_physical(&self) -> u64 {
        self.total_physical.saturating_sub(self.available_physical)
    }

    /// Swap in use (total minus free).
    pub fn used_swap(&self) -> u64 {
        self.total_swap.saturating_sub(self.free_swap)
    }
}

/// Process memory figures in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ProcessMemory {
    pub rss: u64,
    pub virtual_size: u64,
}

/// One memory reading.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct MemorySample {
    pub used_physical: u64,
    pub total_physical: u64,
    pub used_swap: u64,
    pub total_swap: u64,
    pub rss: u64,
    pub virtual_size: u64,
    /// RSS growth in bytes per second since the previous poll.
    pub allocation_rate: f64,
}

/// One process's memory footprint, polled along with system memory.
#[derive(Debug, Clone, Default)]
pub struct MemoryMonitor {
    last: Option<(Nanos, u64)>,
    latest: Option<MemorySample>,
}

impl MemoryMonitor {
    pub fn new() -> Self {
        Self::default()
    }

    /// The most recent reading.
    pub fn latest(&self) -> Option<MemorySample> {
        self.latest
    }

    /// Feeds one reading, deriving the allocation rate from the RSS delta.
    pub fn observe(&mut self, at: Nanos, info: MemoryInfo, process: ProcessMemory) -> MemorySample {
        let allocation_rate = match self.last {
            Some((previous_at, previous_rss)) if at > previous_at => {
                let seconds = (at - previous_at) as f64 / 1_000_000_000.0;
                let growth = process.rss.saturating_sub(previous_rss);
                growth as f64 / seconds
            }
            _ => 0.0,
        };
        self.last = Some((at, process.rss));

        let sample = MemorySample {
            used_physical: info.used_physical(),
            total_physical: info.total_physical,
            used_swap: info.used_swap(),
            total_swap: info.total_swap,
            rss: process.rss,
            virtual_size: process.virtual_size,
            allocation_rate,
        };
        self.latest = Some(sample);
        sample
    }

    /// Maps host `MemoryStats` counters into a monitor sample.
    pub fn observe_host(&mut self, at: Nanos, stats: MemoryStats) -> MemorySample {
        let info = MemoryInfo {
            total_physical: stats.heap_max_bytes.max(stats.heap_used_bytes),
            available_physical: stats
                .heap_max_bytes
                .max(stats.heap_used_bytes)
                .saturating_sub(stats.heap_used_bytes),
            total_swap: 0,
            free_swap: 0,
        };
        let process = ProcessMemory {
            rss: stats.heap_used_bytes,
            virtual_size: stats.heap_committed_bytes,
        };
        self.observe(at, info, process)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const INFO: MemoryInfo = MemoryInfo {
        total_physical: 16_324_548 * 1024,
        available_physical: 8_000_000 * 1024,
        total_swap: 2_000_000 * 1024,
        free_swap: 1_500_000 * 1024,
    };

    const PROCESS: ProcessMemory = ProcessMemory {
        rss: 512_000 * 1024,
        virtual_size: 2_048_000 * 1024,
    };

    #[test]
    fn usage_helpers() {
        assert_eq!(INFO.used_physical(), (16_324_548 - 8_000_000) * 1024);
        assert_eq!(INFO.used_swap(), 500_000 * 1024);
    }

    #[test]
    fn rate_from_deltas() {
        let mut monitor = MemoryMonitor::new();
        let first = monitor.observe(0, INFO, PROCESS);
        assert!((first.allocation_rate).abs() < f64::EPSILON);

        let grown = ProcessMemory {
            rss: 513_000 * 1024,
            ..PROCESS
        };
        let second = monitor.observe(1_000_000_000, INFO, grown);
        assert!((second.allocation_rate - 1024.0 * 1000.0).abs() < 1e-6);
    }

    #[test]
    fn host_stats_map_to_sample() {
        let mut monitor = MemoryMonitor::new();
        let sample = monitor.observe_host(0, MemoryStats::new(1024, 2048, 4096, 1024, 3, 15));
        assert_eq!(sample.used_physical, 1024);
        assert_eq!(sample.total_physical, 4096);
        assert_eq!(sample.rss, 1024);
        assert_eq!(sample.virtual_size, 2048);
        assert_eq!(monitor.latest(), Some(sample));
    }
}
