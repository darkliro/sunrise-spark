//! CPU load: process and system, normalised across cores.
//!
//! Ports spark's `CpuMonitor` (`monitor/cpu/CpuMonitor.java`). The JVM reads
//! the operating-system MXBean; here the same deltas come from `/proc/stat`
//! and `/proc/self/stat`, normalised to `[0, 1]` across the available cores.

use std::collections::BTreeMap;
use std::sync::OnceLock;

use crate::stats::RollingWindow;
use crate::{Nanos, Result, StatWindow};

/// Windows spark keeps for both system and process CPU.
pub const CPU_WINDOWS: [StatWindow; 3] = [StatWindow::Sec10, StatWindow::Min1, StatWindow::Min15];

/// Absolute CPU times from `/proc/stat`, in clock ticks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SystemTimes {
    /// Ticks spent doing work (everything except idle and iowait).
    pub busy: u64,
    /// Total ticks across every state.
    pub total: u64,
}

/// Process CPU time from `/proc/self/stat`, in clock ticks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ProcessTimes {
    /// User plus system ticks consumed by the process.
    pub ticks: u64,
}

/// One CPU reading as a `[0, 1]` fraction of all cores.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct CpuSample {
    pub system: f64,
    pub process: f64,
}

/// A pair of absolute counters plus the instant they were read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CpuCounters {
    pub at: Nanos,
    pub system: SystemTimes,
    pub process: ProcessTimes,
}

/// Parses the `cpu` aggregate line of `/proc/stat`.
///
/// Fields are user, nice, system, idle, iowait, irq, softirq, steal. Busy is
/// everything except idle and iowait, matching spark's `getSystemCpuLoad`.
pub fn parse_proc_stat(contents: &str) -> Option<SystemTimes> {
    let line = contents.lines().find(|line| line.starts_with("cpu "))?;
    let mut values = Vec::new();
    for token in line.split_whitespace().skip(1).take(8) {
        values.push(token.parse::<u64>().ok()?);
    }
    if values.len() < 4 {
        return None;
    }
    let total: u64 = values.iter().sum();
    let idle = values[3] + values.get(4).copied().unwrap_or(0);
    Some(SystemTimes {
        busy: total.saturating_sub(idle),
        total,
    })
}

/// Parses `utime` and `stime` out of one `/proc/<pid>/stat` line.
pub fn parse_proc_self_stat(contents: &str) -> Option<ProcessTimes> {
    let close = contents.rfind(')')?;
    let fields: Vec<&str> = contents[close + 1..].split_whitespace().collect();
    // After the comm field, `state` is field 3, so utime (14) is index 11.
    let user = fields.get(11)?.parse::<u64>().ok()?;
    let system = fields.get(12)?.parse::<u64>().ok()?;
    Some(ProcessTimes {
        ticks: user + system,
    })
}

/// Normalises a tick delta to a `[0, 1]` fraction of all cores.
pub fn normalise_by_core_count(cpu_ticks: u64, elapsed_nanos: u64, cores: u32) -> f64 {
    let seconds = elapsed_nanos as f64 / 1_000_000_000.0;
    let capacity = clock_ticks_per_second() * seconds * cores.max(1) as f64;
    if capacity <= 0.0 {
        return 0.0;
    }
    (cpu_ticks as f64 / capacity).clamp(0.0, 1.0)
}

fn clock_ticks_per_second() -> f64 {
    static TICKS: OnceLock<f64> = OnceLock::new();
    *TICKS.get_or_init(|| {
        #[cfg(unix)]
        {
            // SAFETY: sysconf has no preconditions for _SC_CLK_TCK.
            let ticks = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
            if ticks > 0 {
                return ticks as f64;
            }
        }
        100.0
    })
}

impl CpuCounters {
    /// Reads the current counters from `/proc` on Linux.
    #[cfg(target_os = "linux")]
    pub fn read(at: Nanos) -> Result<Self> {
        let stat = std::fs::read_to_string("/proc/stat")?;
        let process = std::fs::read_to_string("/proc/self/stat")?;
        let system = parse_proc_stat(&stat)
            .ok_or_else(|| crate::Error::Message("/proc/stat has no cpu line".to_owned()))?;
        let process = parse_proc_self_stat(&process)
            .ok_or_else(|| crate::Error::Message("/proc/self/stat is malformed".to_owned()))?;
        Ok(Self {
            at,
            system,
            process,
        })
    }

    /// Procfs counters are only available on Linux.
    #[cfg(not(target_os = "linux"))]
    pub fn read(_at: Nanos) -> Result<Self> {
        Err(crate::Error::Unsupported("CPU counters"))
    }
}

/// System and process CPU averages over spark's 10 s / 1 min / 15 min windows.
#[derive(Debug, Clone)]
pub struct CpuMonitor {
    cores: u32,
    last: Option<CpuCounters>,
    system: [RollingWindow; CPU_WINDOWS.len()],
    process: [RollingWindow; CPU_WINDOWS.len()],
    latest: CpuSample,
}

impl Default for CpuMonitor {
    fn default() -> Self {
        Self::new()
    }
}

impl CpuMonitor {
    /// A monitor sampling every second.
    pub fn new() -> Self {
        let cores = std::thread::available_parallelism()
            .map(|cores| cores.get() as u32)
            .unwrap_or(1);
        Self {
            cores,
            last: None,
            system: std::array::from_fn(|index| {
                RollingWindow::new(CPU_WINDOWS[index].secs() as usize)
            }),
            process: std::array::from_fn(|index| {
                RollingWindow::new(CPU_WINDOWS[index].secs() as usize)
            }),
            latest: CpuSample::default(),
        }
    }

    /// Number of cores the process fraction is normalised against.
    pub fn cores(&self) -> u32 {
        self.cores
    }

    /// The most recent reading (zero before the first sample).
    pub fn latest(&self) -> CpuSample {
        self.latest
    }

    /// Feeds absolute counters; returns a reading once there is a previous one.
    pub fn observe(&mut self, counters: CpuCounters) -> Option<CpuSample> {
        let previous = self.last.replace(counters)?;
        if counters.at <= previous.at {
            return None;
        }

        let total_delta = counters.system.total.saturating_sub(previous.system.total);
        let busy_delta = counters.system.busy.saturating_sub(previous.system.busy);
        let system = if total_delta == 0 {
            0.0
        } else {
            (busy_delta as f64 / total_delta as f64).clamp(0.0, 1.0)
        };
        let process = normalise_by_core_count(
            counters
                .process
                .ticks
                .saturating_sub(previous.process.ticks),
            counters.at - previous.at,
            self.cores,
        );

        let sample = CpuSample { system, process };
        for window in &mut self.system {
            window.push(system);
        }
        for window in &mut self.process {
            window.push(process);
        }
        self.latest = sample;
        Some(sample)
    }

    /// Reads the counters and feeds them.
    pub fn poll(&mut self, at: Nanos) -> Option<CpuSample> {
        let counters = CpuCounters::read(at).ok()?;
        self.observe(counters)
    }

    /// System average for one CPU window.
    pub fn system_average(&self, window: StatWindow) -> f64 {
        cpu_window_index(window)
            .map(|index| self.system[index].mean())
            .unwrap_or(0.0)
    }

    /// Process average for one CPU window.
    pub fn process_average(&self, window: StatWindow) -> f64 {
        cpu_window_index(window)
            .map(|index| self.process[index].mean())
            .unwrap_or(0.0)
    }

    /// Every system average, keyed by window.
    pub fn system_averages(&self) -> BTreeMap<StatWindow, f64> {
        CPU_WINDOWS
            .into_iter()
            .map(|window| (window, self.system_average(window)))
            .collect()
    }

    /// Every process average, keyed by window.
    pub fn process_averages(&self) -> BTreeMap<StatWindow, f64> {
        CPU_WINDOWS
            .into_iter()
            .map(|window| (window, self.process_average(window)))
            .collect()
    }
}

fn cpu_window_index(window: StatWindow) -> Option<usize> {
    CPU_WINDOWS
        .iter()
        .position(|candidate| *candidate == window)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECOND: Nanos = 1_000_000_000;

    fn counters(at: Nanos, busy: u64, total: u64, ticks: u64) -> CpuCounters {
        CpuCounters {
            at,
            system: SystemTimes { busy, total },
            process: ProcessTimes { ticks },
        }
    }

    #[test]
    fn parse_proc_stat() {
        let fixture = "cpu  100 0 50 800 50 0 0 0 0 0\ncpu0 1 2 3 4 5 6 7 8\n";
        let times = super::parse_proc_stat(fixture).unwrap();
        assert_eq!(times.total, 1000);
        assert_eq!(times.busy, 150);
        assert!(super::parse_proc_stat("intr 1 2 3\n").is_none());
    }

    #[test]
    fn parse_proc_self_stat() {
        let fixture =
            "123 (odd name) S 1 1 1 0 -1 4194560 100 0 0 0 40 20 0 0 20 0 1 0 99 1000 1\n";
        let times = super::parse_proc_self_stat(fixture).unwrap();
        assert_eq!(times.ticks, 60);
    }

    #[test]
    fn normalise_by_core_count() {
        let ticks = clock_ticks_per_second() as u64;
        assert!((super::normalise_by_core_count(ticks, SECOND, 4) - 0.25).abs() < 1e-9);
        assert!((super::normalise_by_core_count(2 * ticks, SECOND, 1) - 1.0).abs() < 1e-9);
        assert!((super::normalise_by_core_count(ticks, 0, 1)).abs() < f64::EPSILON);
    }

    #[test]
    fn first_sample_is_none() {
        let mut monitor = CpuMonitor::new();
        assert!(monitor.observe(counters(0, 100, 1000, 10)).is_none());
        assert_eq!(monitor.latest(), CpuSample::default());
    }

    #[test]
    fn poll_feeds_all_windows() {
        let mut monitor = CpuMonitor::new();
        let ticks = clock_ticks_per_second() as u64;
        let mut at = 0;
        let mut busy = 500;
        let mut total = 1000;
        for _ in 0..20 {
            monitor.observe(counters(at, busy, total, 0));
            at += SECOND;
            busy += 50;
            total += 100;
        }
        monitor.observe(counters(at, busy, total, ticks));
        for window in CPU_WINDOWS {
            assert!(monitor.system_average(window) > 0.0, "{window:?}");
            assert!(monitor.process_average(window) > 0.0, "{window:?}");
        }
    }

    #[test]
    fn averages_converge() {
        let mut monitor = CpuMonitor::new();
        let mut at = 0;
        let mut busy = 500;
        let mut total = 1000;
        for _ in 0..45 {
            monitor.observe(counters(at, busy, total, 0));
            at += SECOND;
            busy += 50;
            total += 100;
        }
        for window in CPU_WINDOWS {
            assert!(
                (monitor.system_average(window) - 0.5).abs() < 1e-9,
                "{window:?}"
            );
        }
    }
}
