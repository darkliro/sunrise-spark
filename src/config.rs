//! Persistent plugin configuration loaded through the SDK `ConfigStore`.

use serde::{Deserialize, Serialize};
use sunrise_plugin_sdk::config::ConfigStore;
use sunrise_plugin_sdk::error::{SdkError, SdkResult};

pub const CONFIG_PATH: &str = "spark.toml";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SparkConfig {
    pub enabled: bool,
    pub target_tps: u32,
    pub tick_monitor_baseline_ticks: u32,
    pub tick_monitor_enabled: bool,
    pub tick_monitor_threshold_ms: f64,
    pub time_series_limit: usize,
    pub persist_interval_ticks: u64,
}

impl Default for SparkConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            target_tps: crate::TARGET_TPS,
            tick_monitor_baseline_ticks: crate::engine::DEFAULT_TICK_MONITOR_BASELINE_TICKS,
            tick_monitor_enabled: false,
            tick_monitor_threshold_ms: 50.0,
            time_series_limit: crate::engine::RECENT_TICK_LIMIT,
            persist_interval_ticks: 200,
        }
    }
}

impl SparkConfig {
    #[must_use]
    pub fn normalized(mut self) -> Self {
        self.target_tps = self.target_tps.clamp(1, 200);
        self.tick_monitor_baseline_ticks = self.tick_monitor_baseline_ticks.clamp(1, 10_000);
        if !self.tick_monitor_threshold_ms.is_finite() || self.tick_monitor_threshold_ms <= 0.0 {
            self.tick_monitor_threshold_ms = 50.0;
        }
        self.tick_monitor_threshold_ms = self.tick_monitor_threshold_ms.clamp(1.0, 60_000.0);
        self.time_series_limit = self.time_series_limit.clamp(10, 600);
        self.persist_interval_ticks = self.persist_interval_ticks.clamp(1, 72_000);
        self
    }

    #[must_use]
    pub fn engine_config(&self) -> crate::engine::EngineConfig {
        crate::engine::EngineConfig {
            target_tps: self.target_tps,
            tick_monitor_baseline_ticks: self.tick_monitor_baseline_ticks,
            tick_monitor_predicate: crate::monitor::tick::ReportPredicate::duration(
                self.tick_monitor_threshold_ms,
            ),
        }
    }

    pub fn apply_pair(&mut self, key: &str, value: &str) -> Result<(), String> {
        let key = key.trim().to_ascii_lowercase();
        let parse_bool = |raw: &str| -> Result<bool, String> {
            match raw.trim().to_ascii_lowercase().as_str() {
                "true" | "on" | "yes" | "1" => Ok(true),
                "false" | "off" | "no" | "0" => Ok(false),
                other => Err(format!("invalid boolean '{other}'")),
            }
        };
        match key.as_str() {
            "enabled" => self.enabled = parse_bool(value)?,
            "target_tps" => {
                self.target_tps = value
                    .trim()
                    .parse::<u32>()
                    .map_err(|_| format!("invalid integer '{value}'"))?;
            }
            "tick_monitor_baseline_ticks" => {
                self.tick_monitor_baseline_ticks = value
                    .trim()
                    .parse::<u32>()
                    .map_err(|_| format!("invalid integer '{value}'"))?;
            }
            "tick_monitor_enabled" => self.tick_monitor_enabled = parse_bool(value)?,
            "tick_monitor_threshold_ms" => {
                let parsed = value
                    .trim()
                    .parse::<f64>()
                    .map_err(|_| format!("invalid number '{value}'"))?;
                if !parsed.is_finite() {
                    return Err(format!("number must be finite: '{value}'"));
                }
                self.tick_monitor_threshold_ms = parsed;
            }
            "time_series_limit" => {
                self.time_series_limit = value
                    .trim()
                    .parse::<usize>()
                    .map_err(|_| format!("invalid integer '{value}'"))?;
            }
            "persist_interval_ticks" => {
                self.persist_interval_ticks = value
                    .trim()
                    .parse::<u64>()
                    .map_err(|_| format!("invalid integer '{value}'"))?;
            }
            other => return Err(format!("unknown config key '{other}'")),
        }
        Ok(())
    }
}

/// Loads `spark.toml` from the plugin-scoped store, returning defaults when absent.
pub fn load_config(store: &dyn ConfigStore) -> SdkResult<SparkConfig> {
    match store.load_raw(CONFIG_PATH)? {
        Some(raw) => toml::from_str::<SparkConfig>(&raw)
            .map(SparkConfig::normalized)
            .map_err(|err| SdkError::ConfigError(format!("invalid {CONFIG_PATH}: {err}"))),
        None => Ok(SparkConfig::default().normalized()),
    }
}

/// Serializes and stores the configuration atomically through `ConfigStore`.
pub fn save_config(store: &dyn ConfigStore, config: &SparkConfig) -> SdkResult<()> {
    let normalized = config.clone().normalized();
    let raw = toml::to_string(&normalized)
        .map_err(|err| SdkError::ConfigError(format!("failed to render {CONFIG_PATH}: {err}")))?;
    store.save_raw(CONFIG_PATH, &raw)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sunrise_plugin_sdk::config::MemoryConfigStore;

    #[test]
    fn defaults_are_normalized() {
        let config = SparkConfig::default().normalized();
        assert!(config.enabled);
        assert_eq!(config.target_tps, crate::TARGET_TPS);
        assert_eq!(config.tick_monitor_baseline_ticks, 120);
        assert_eq!(config.time_series_limit, 120);
        assert_eq!(config.persist_interval_ticks, 200);
    }

    #[test]
    fn normalization_clamps_and_round_trips() -> SdkResult<()> {
        let store = MemoryConfigStore::new();
        let config = SparkConfig {
            target_tps: 0,
            tick_monitor_baseline_ticks: 0,
            tick_monitor_threshold_ms: f64::NAN,
            time_series_limit: 1,
            persist_interval_ticks: 0,
            ..SparkConfig::default()
        };
        save_config(&store, &config)?;
        let loaded = load_config(&store)?;
        assert_eq!(loaded.target_tps, 1);
        assert_eq!(loaded.tick_monitor_baseline_ticks, 1);
        assert_eq!(loaded.tick_monitor_threshold_ms, 50.0);
        assert_eq!(loaded.time_series_limit, 10);
        assert_eq!(loaded.persist_interval_ticks, 1);

        let mut next = loaded;
        next.apply_pair("tick_monitor_enabled", "on").unwrap();
        next.apply_pair("time_series_limit", "50").unwrap();
        save_config(&store, &next)?;
        assert_eq!(load_config(&store)?, next.normalized());
        Ok(())
    }
}
