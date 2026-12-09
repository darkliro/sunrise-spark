//! Sampler settings, modes and validation.
//!
//! Mirrors spark's `SamplerSettings`/`SamplerMode`. Execution is the only
//! supported mode; allocation and lock profiling are async-profiler features
//! with no meaning here, so they fail loudly instead of degrading.

use crate::{Error, Result, SamplerMode, ThreadGrouper, ThreadSelector};

/// Shortest timeout spark accepts for a useful profile.
pub const MIN_TIMEOUT_MS: u64 = 10_000;
/// Below this spark warns that the profile is probably too short.
pub const RECOMMENDED_TIMEOUT_MS: u64 = 30_000;
/// Default sampling interval in milliseconds (spark's 4 ms execution interval).
pub const DEFAULT_INTERVAL_MS: f64 = 4.0;

/// Everything needed to start one sampler run.
///
/// `interval_ms` is the wall-clock sampling interval for execution mode;
/// upstream stores microseconds, the command layer takes milliseconds.
#[derive(Debug, Clone, PartialEq)]
pub struct SamplerSettings {
    pub interval_ms: f64,
    pub selector: ThreadSelector,
    pub grouper: ThreadGrouper,
    /// Stop automatically after this many milliseconds.
    pub auto_end_ms: Option<u64>,
    /// Unattended sampler that a new start may replace.
    pub background: bool,
    /// Drop parked threads (execution mode only).
    pub ignore_sleeping: bool,
    /// Only aggregate samples from ticks longer than this many milliseconds.
    pub ticks_over_ms: Option<f64>,
    pub comment: Option<String>,
}

impl Default for SamplerSettings {
    fn default() -> Self {
        Self {
            interval_ms: DEFAULT_INTERVAL_MS,
            selector: ThreadSelector::All,
            grouper: ThreadGrouper::ByPool,
            auto_end_ms: None,
            background: false,
            ignore_sleeping: false,
            ticks_over_ms: None,
            comment: None,
        }
    }
}

impl SamplerSettings {
    /// Whether the mode can be sampled on this platform.
    pub fn validate_mode(mode: SamplerMode) -> Result<()> {
        match mode {
            SamplerMode::Execution => Ok(()),
            SamplerMode::Allocation => Err(Error::Unsupported("allocation profiling")),
            SamplerMode::Lock => Err(Error::Unsupported("lock profiling")),
        }
    }

    /// Default settings for a mode, failing for JVM-only modes.
    pub fn for_mode(mode: SamplerMode) -> Result<Self> {
        Self::validate_mode(mode)?;
        Ok(Self {
            interval_ms: mode.default_interval().max(DEFAULT_INTERVAL_MS),
            ..Self::default()
        })
    }

    /// Rejects values that would make the sampler spin or never fire.
    pub fn validate(&self) -> Result<()> {
        if !self.interval_ms.is_finite() || self.interval_ms <= 0.0 {
            return Err(Error::InvalidArgument(format!(
                "invalid sampling interval '{}'",
                self.interval_ms
            )));
        }
        if let Some(end) = self.auto_end_ms
            && end == 0
        {
            return Err(Error::InvalidArgument(
                "timeout must be greater than zero".to_owned(),
            ));
        }
        if let Some(threshold) = self.ticks_over_ms
            && (!threshold.is_finite() || threshold <= 0.0)
        {
            return Err(Error::InvalidArgument(format!(
                "invalid only-ticks-over threshold '{threshold}'"
            )));
        }
        Ok(())
    }

    /// Whether a sample without a tick duration can be aggregated.
    pub fn needs_tick_duration(&self) -> bool {
        self.ticks_over_ms.is_some()
    }

    pub fn with_selector(mut self, selector: ThreadSelector) -> Self {
        self.selector = selector;
        self
    }

    pub fn with_grouper(mut self, grouper: ThreadGrouper) -> Self {
        self.grouper = grouper;
        self
    }

    pub fn with_interval_ms(mut self, interval_ms: f64) -> Self {
        self.interval_ms = interval_ms;
        self
    }

    pub fn with_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.auto_end_ms = Some(timeout_ms);
        self
    }

    pub fn with_background(mut self, background: bool) -> Self {
        self.background = background;
        self
    }

    pub fn with_ignore_sleeping(mut self, ignore_sleeping: bool) -> Self {
        self.ignore_sleeping = ignore_sleeping;
        self
    }

    pub fn with_ticks_over_ms(mut self, threshold_ms: f64) -> Self {
        self.ticks_over_ms = Some(threshold_ms);
        self
    }

    pub fn with_comment(mut self, comment: impl Into<String>) -> Self {
        self.comment = Some(comment.into());
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_intervals_per_mode() {
        assert_eq!(
            SamplerSettings::for_mode(SamplerMode::Execution)
                .unwrap()
                .interval_ms,
            DEFAULT_INTERVAL_MS
        );
        assert_eq!(SamplerMode::Allocation.default_interval(), 524_287.0);
        assert_eq!(SamplerMode::Lock.default_interval(), 0.01);
    }

    #[test]
    fn allocation_and_lock_are_unsupported() {
        assert!(matches!(
            SamplerSettings::for_mode(SamplerMode::Allocation),
            Err(Error::Unsupported("allocation profiling"))
        ));
        assert!(matches!(
            SamplerSettings::for_mode(SamplerMode::Lock),
            Err(Error::Unsupported("lock profiling"))
        ));
    }

    #[test]
    fn validate_rejects_bad_interval() {
        for interval in [0.0, -1.0, f64::NAN, f64::INFINITY] {
            let settings = SamplerSettings {
                interval_ms: interval,
                ..SamplerSettings::default()
            };
            assert!(settings.validate().is_err(), "{interval}");
        }
        assert!(SamplerSettings::default().validate().is_ok());
    }

    #[test]
    fn builder_settings_apply() {
        let settings = SamplerSettings::default()
            .with_selector(ThreadSelector::Specific(vec!["main".to_owned()]))
            .with_grouper(ThreadGrouper::AsOne)
            .with_interval_ms(10.0)
            .with_timeout_ms(20_000)
            .with_background(true)
            .with_ignore_sleeping(true)
            .with_ticks_over_ms(75.0)
            .with_comment("test");

        assert_eq!(
            settings.selector,
            ThreadSelector::Specific(vec!["main".to_owned()])
        );
        assert_eq!(settings.grouper, ThreadGrouper::AsOne);
        assert_eq!(settings.interval_ms, 10.0);
        assert_eq!(settings.auto_end_ms, Some(20_000));
        assert!(settings.background);
        assert!(settings.ignore_sleeping);
        assert!(settings.needs_tick_duration());
        assert_eq!(settings.comment.as_deref(), Some("test"));
        assert!(settings.validate().is_ok());
    }

    #[test]
    fn timeout_and_ticks_over_keep_values() {
        let settings = SamplerSettings::default()
            .with_timeout_ms(MIN_TIMEOUT_MS)
            .with_ticks_over_ms(RECOMMENDED_TIMEOUT_MS as f64);
        assert_eq!(settings.auto_end_ms, Some(MIN_TIMEOUT_MS));
        assert_eq!(settings.ticks_over_ms, Some(RECOMMENDED_TIMEOUT_MS as f64));
    }

    #[test]
    fn validate_rejects_zero_timeout_and_threshold() {
        let zero_timeout = SamplerSettings::default().with_timeout_ms(0);
        assert!(zero_timeout.validate().is_err());

        for threshold in [0.0, -1.0, f64::NAN] {
            let settings = SamplerSettings::default().with_ticks_over_ms(threshold);
            assert!(settings.validate().is_err(), "{threshold}");
        }
    }
}
