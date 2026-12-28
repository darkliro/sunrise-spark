//! Per-interface network counters and rates.
//!
//! Ports spark's `NetworkMonitor` (`monitor/net/NetworkMonitor.java`). Counter
//! snapshots are supplied by the host; rates are deltas over the poll
//! interval, averaged over spark's 15-minute window.

use std::collections::BTreeMap;

use crate::Nanos;
use crate::stats::RollingWindow;

/// Polls per average slot: one minute, fifteen slots in the 15-minute window.
pub const POLL_INTERVAL_SECONDS: u64 = 60;
/// Number of slots kept per interface.
pub const WINDOW_SIZE: usize = 15;

/// Absolute counters for one interface.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct NetworkCounters {
    pub rx_bytes: u64,
    pub rx_packets: u64,
    pub tx_bytes: u64,
    pub tx_packets: u64,
}

/// Per-second rates for one interface.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct NetworkRates {
    pub rx_bytes_per_sec: f64,
    pub rx_packets_per_sec: f64,
    pub tx_bytes_per_sec: f64,
    pub tx_packets_per_sec: f64,
}

#[derive(Debug, Clone)]
struct InterfaceWindows {
    rx_bytes: RollingWindow,
    rx_packets: RollingWindow,
    tx_bytes: RollingWindow,
    tx_packets: RollingWindow,
}

impl InterfaceWindows {
    fn new() -> Self {
        Self {
            rx_bytes: RollingWindow::new(WINDOW_SIZE),
            rx_packets: RollingWindow::new(WINDOW_SIZE),
            tx_bytes: RollingWindow::new(WINDOW_SIZE),
            tx_packets: RollingWindow::new(WINDOW_SIZE),
        }
    }

    fn push(&mut self, rates: NetworkRates) {
        self.rx_bytes.push(rates.rx_bytes_per_sec);
        self.rx_packets.push(rates.rx_packets_per_sec);
        self.tx_bytes.push(rates.tx_bytes_per_sec);
        self.tx_packets.push(rates.tx_packets_per_sec);
    }

    fn average(&self) -> NetworkRates {
        NetworkRates {
            rx_bytes_per_sec: self.rx_bytes.mean(),
            rx_packets_per_sec: self.rx_packets.mean(),
            tx_bytes_per_sec: self.tx_bytes.mean(),
            tx_packets_per_sec: self.tx_packets.mean(),
        }
    }
}

/// Snapshot-difference rates and 15-minute averages per interface.
#[derive(Debug, Clone, Default)]
pub struct NetworkMonitor {
    last: Option<(Nanos, BTreeMap<String, NetworkCounters>)>,
    windows: BTreeMap<String, InterfaceWindows>,
    latest: BTreeMap<String, NetworkRates>,
}

impl NetworkMonitor {
    pub fn new() -> Self {
        Self::default()
    }

    /// Rates from the most recent poll.
    pub fn latest(&self) -> &BTreeMap<String, NetworkRates> {
        &self.latest
    }

    /// Rolling 15-minute average rates per interface.
    pub fn averages(&self) -> BTreeMap<String, NetworkRates> {
        self.windows
            .iter()
            .map(|(name, windows)| (name.clone(), windows.average()))
            .collect()
    }

    /// Feeds a counter snapshot; returns per-interface rates once a baseline
    /// exists.
    pub fn observe(
        &mut self,
        at: Nanos,
        counters: BTreeMap<String, NetworkCounters>,
    ) -> BTreeMap<String, NetworkRates> {
        let Some((previous_at, previous)) = self.last.replace((at, counters.clone())) else {
            return BTreeMap::new();
        };
        if at <= previous_at {
            return BTreeMap::new();
        }
        let seconds = (at - previous_at) as f64 / 1_000_000_000.0;

        let mut rates = BTreeMap::new();
        for (name, current) in &counters {
            let before = previous.get(name).copied().unwrap_or_default();
            let rate = NetworkRates {
                rx_bytes_per_sec: delta(current.rx_bytes, before.rx_bytes) / seconds,
                rx_packets_per_sec: delta(current.rx_packets, before.rx_packets) / seconds,
                tx_bytes_per_sec: delta(current.tx_bytes, before.tx_bytes) / seconds,
                tx_packets_per_sec: delta(current.tx_packets, before.tx_packets) / seconds,
            };
            self.windows
                .entry(name.clone())
                .or_insert_with(InterfaceWindows::new)
                .push(rate);
            rates.insert(name.clone(), rate);
        }
        self.latest = rates.clone();
        rates
    }
}

fn delta(current: u64, previous: u64) -> f64 {
    current.saturating_sub(previous) as f64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn counters(rx_bytes: u64, tx_bytes: u64) -> BTreeMap<String, NetworkCounters> {
        BTreeMap::from([(
            "eth0".to_owned(),
            NetworkCounters {
                rx_bytes,
                rx_packets: 1,
                tx_bytes,
                tx_packets: 1,
            },
        )])
    }

    #[test]
    fn delta_per_second() {
        let mut monitor = NetworkMonitor::new();
        assert!(monitor.observe(0, counters(1000, 2000)).is_empty());
        let rates = monitor.observe(1_000_000_000, counters(1100, 2400));
        let eth0 = rates.get("eth0").unwrap();
        assert!((eth0.rx_bytes_per_sec - 100.0).abs() < 1e-9);
        assert!((eth0.tx_bytes_per_sec - 400.0).abs() < 1e-9);
        assert_eq!(monitor.averages().len(), 1);
    }
}
