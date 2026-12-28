//! Player ping aggregation over a 15-minute window.
//!
//! Ports spark's `PingMonitor` (`monitor/ping/*.java`): one rolling average
//! per player-visible name plus an aggregate across online samples.

use std::collections::BTreeMap;

use crate::Summary;
use crate::stats::RollingWindow;

/// Samples retained per player for the 15-minute rolling window.
pub const PING_WINDOW_SAMPLES: usize = 900;

#[derive(Debug, Clone)]
struct PlayerPing {
    name: String,
    window: RollingWindow,
}

/// Rolling per-player ping averages fed by the host on every poll.
#[derive(Debug, Clone, Default)]
pub struct PingMonitor {
    players: BTreeMap<String, PlayerPing>,
}

impl PingMonitor {
    pub fn new() -> Self {
        Self::default()
    }

    /// Records one ping reading in milliseconds for a player (`name` is
    /// matched case-insensitively, preserving the first spelling seen).
    pub fn observe(&mut self, name: &str, ping_ms: f64) -> f64 {
        let key = name.to_ascii_lowercase();
        let entry = self.players.entry(key).or_insert_with(|| PlayerPing {
            name: name.to_owned(),
            window: RollingWindow::new(PING_WINDOW_SAMPLES),
        });
        entry.window.push(ping_ms.max(0.0));
        entry.window.mean()
    }

    /// Removes players that are no longer online, keeping their window only
    /// while the host keeps reporting them.
    pub fn retain_online(&mut self, online: &[String]) {
        let mut keep: Vec<String> = online
            .iter()
            .map(|name| name.to_ascii_lowercase())
            .collect();
        keep.sort();
        keep.dedup();
        self.players
            .retain(|key, _| keep.binary_search(key).is_ok());
    }

    /// Rolling average ping for one player, matched case-insensitively.
    pub fn player_average(&self, name: &str) -> Option<f64> {
        self.players
            .get(&name.to_ascii_lowercase())
            .filter(|entry| !entry.window.is_empty())
            .map(|entry| entry.window.mean())
    }

    /// Display name recorded for a player, if known.
    pub fn player_name(&self, name: &str) -> Option<&str> {
        self.players
            .get(&name.to_ascii_lowercase())
            .map(|entry| entry.name.as_str())
    }

    /// Every tracked player's rolling average, sorted by name.
    pub fn averages(&self) -> BTreeMap<String, f64> {
        self.players
            .iter()
            .filter(|(_, entry)| !entry.window.is_empty())
            .map(|(_, entry)| (entry.name.clone(), entry.window.mean()))
            .collect()
    }

    /// Whether any ping reading has been recorded.
    pub fn is_empty(&self) -> bool {
        self.players.values().all(|entry| entry.window.is_empty())
    }

    /// Aggregate average across all tracked player windows, if any.
    pub fn average(&self) -> Option<f64> {
        let entries: Vec<&RollingWindow> = self
            .players
            .values()
            .map(|entry| &entry.window)
            .filter(|window| !window.is_empty())
            .collect();
        if entries.is_empty() {
            return None;
        }
        let total: f64 = entries.iter().map(|window| window.mean()).sum();
        Some(total / entries.len() as f64)
    }

    /// Aggregate min/median/p95/max/mean across per-player averages.
    pub fn summary(&self) -> Option<Summary> {
        let mut values: Vec<f64> = self
            .players
            .values()
            .filter(|entry| !entry.window.is_empty())
            .map(|entry| entry.window.mean())
            .collect();
        if values.is_empty() {
            return None;
        }
        values.sort_by(f64::total_cmp);
        let mean = values.iter().sum::<f64>() / values.len() as f64;
        let rank = |p: f64| {
            let index = ((p * (values.len() - 1) as f64).ceil() as usize).min(values.len() - 1);
            values[index]
        };
        Some(Summary {
            mean,
            min: values[0],
            max: values[values.len() - 1],
            median: rank(0.5),
            p95: rank(0.95),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn averages_per_player_and_aggregate() {
        let mut monitor = PingMonitor::new();
        assert!(monitor.is_empty());
        assert_eq!(monitor.average(), None);
        assert_eq!(monitor.player_average("Steve"), None);

        monitor.observe("Steve", 30.0);
        monitor.observe("Steve", 50.0);
        monitor.observe("Alex", 100.0);

        assert!(!monitor.is_empty());
        assert!((monitor.player_average("steve").unwrap() - 40.0).abs() < 1e-9);
        assert!((monitor.average().unwrap() - 70.0).abs() < 1e-9);
        assert_eq!(monitor.player_name("STEVE"), Some("Steve"));
        let summary = monitor.summary().unwrap();
        assert!((summary.min - 40.0).abs() < 1e-9);
        assert!((summary.max - 100.0).abs() < 1e-9);
        assert!((summary.median - 100.0).abs() < 1e-9);
    }

    #[test]
    fn retain_online_drops_departed_players() {
        let mut monitor = PingMonitor::new();
        monitor.observe("Steve", 10.0);
        monitor.observe("Alex", 20.0);
        monitor.retain_online(&["steve".to_owned()]);
        assert!(monitor.player_average("Steve").is_some());
        assert!(monitor.player_average("Alex").is_none());
    }

    #[test]
    fn window_is_bounded_to_fifteen_minutes() {
        let mut monitor = PingMonitor::new();
        for _ in 0..PING_WINDOW_SAMPLES + 100 {
            monitor.observe("Steve", 50.0);
        }
        monitor.observe("Steve", 150.0);
        let expected =
            (50.0 * (PING_WINDOW_SAMPLES - 1) as f64 + 150.0) / PING_WINDOW_SAMPLES as f64;
        assert!((monitor.player_average("Steve").unwrap() - expected).abs() < 1e-9);
    }
}
