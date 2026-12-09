//! Process and system memory: RSS, virtual, physical, swap, allocation rate.
//!
//! Ports spark's `SystemMemoryInfo` and `MemoryMonitor`
//! (`monitor/memory/*.java`). The JVM reads MXBeans; here physical and swap
//! figures come from `/proc/meminfo` and the process figures from
//! `/proc/self/status`. Rust has no managed heap, so the allocation rate is the
//! delta of the process RSS between polls.

use std::collections::BTreeMap;

use crate::{Nanos, Result};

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

/// Parses `/proc/meminfo`, preferring `MemAvailable` when the kernel exposes it.
pub fn parse_proc_meminfo(contents: &str) -> MemoryInfo {
    let mut values = BTreeMap::new();
    for line in contents.lines() {
        let Some((label, rest)) = line.split_once(':') else {
            continue;
        };
        let Some(value) = rest
            .split_whitespace()
            .next()
            .and_then(|value| value.parse::<u64>().ok())
        else {
            continue;
        };
        values.insert(label, value.saturating_mul(1024));
    }

    let available = values.get("MemAvailable").copied().unwrap_or_else(|| {
        ["MemFree", "Buffers", "Cached", "SReclaimable"]
            .iter()
            .filter_map(|label| values.get(label))
            .sum()
    });
    MemoryInfo {
        total_physical: values.get("MemTotal").copied().unwrap_or(0),
        available_physical: available,
        total_swap: values.get("SwapTotal").copied().unwrap_or(0),
        free_swap: values.get("SwapFree").copied().unwrap_or(0),
    }
}

/// Parses `VmRSS` and `VmSize` out of `/proc/self/status`.
pub fn parse_status(contents: &str) -> ProcessMemory {
    let mut memory = ProcessMemory::default();
    for line in contents.lines() {
        let Some((label, rest)) = line.split_once(':') else {
            continue;
        };
        let Some(value) = rest
            .split_whitespace()
            .next()
            .and_then(|value| value.parse::<u64>().ok())
            .map(|value| value.saturating_mul(1024))
        else {
            continue;
        };
        match label {
            "VmRSS" => memory.rss = value,
            "VmSize" => memory.virtual_size = value,
            _ => {}
        }
    }
    memory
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

    /// Reads `/proc/meminfo` and `/proc/self/status`.
    #[cfg(target_os = "linux")]
    pub fn poll(&mut self, at: Nanos) -> Result<MemorySample> {
        let info = parse_proc_meminfo(&std::fs::read_to_string("/proc/meminfo")?);
        let process = parse_status(&std::fs::read_to_string("/proc/self/status")?);
        Ok(self.observe(at, info, process))
    }

    /// Procfs memory figures are only available on Linux.
    #[cfg(not(target_os = "linux"))]
    pub fn poll(&mut self, _at: Nanos) -> Result<MemorySample> {
        Err(crate::Error::Unsupported("process memory counters"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MEMINFO: &str = "\
MemTotal:       16324548 kB
MemFree:         1000000 kB
MemAvailable:    8000000 kB
Buffers:          200000 kB
Cached:          3000000 kB
SwapTotal:       2000000 kB
SwapFree:        1500000 kB
";

    const STATUS: &str = "\
Name:\tserver
VmSize:\t  2048000 kB
VmRSS:\t   512000 kB
";

    #[test]
    fn parse_proc_meminfo() {
        let info = super::parse_proc_meminfo(MEMINFO);
        assert_eq!(info.total_physical, 16_324_548 * 1024);
        assert_eq!(info.available_physical, 8_000_000 * 1024);
        assert_eq!(info.used_physical(), (16_324_548 - 8_000_000) * 1024);
        assert_eq!(info.total_swap, 2_000_000 * 1024);
        assert_eq!(info.used_swap(), 500_000 * 1024);
    }

    #[test]
    fn meminfo_falls_back_without_mem_available() {
        let fixture = "MemTotal: 1000 kB\nMemFree: 100 kB\nBuffers: 50 kB\nCached: 150 kB\nSReclaimable: 50 kB\n";
        let info = super::parse_proc_meminfo(fixture);
        assert_eq!(info.available_physical, 350 * 1024);
    }

    #[test]
    fn rss_from_status() {
        let process = parse_status(STATUS);
        assert_eq!(process.rss, 512_000 * 1024);
        assert_eq!(process.virtual_size, 2_048_000 * 1024);
    }

    #[test]
    fn rate_from_deltas() {
        let mut monitor = MemoryMonitor::new();
        let info = super::parse_proc_meminfo(MEMINFO);
        let first = monitor.observe(0, info, parse_status(STATUS));
        assert!((first.allocation_rate).abs() < f64::EPSILON);

        let grown = parse_status("VmRSS:\t 513000 kB\n");
        let second = monitor.observe(1_000_000_000, info, grown);
        assert!((second.allocation_rate - 1024.0 * 1000.0).abs() < 1e-6);
    }
}
