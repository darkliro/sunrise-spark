//! Sampler lifecycle: single active run, cancellation, auto-end and the
//! background history ring.
//!
//! Mirrors spark's `SamplerContainer`/`AbstractSampler`/`BackgroundSamplerManager`
//! without owning an OS thread: the host calls [`SamplerRunner::poll`] on its
//! sampling schedule and the runner pulls one stack from the configured
//! [`StackSource`]. That keeps aggregation single-writer and makes every
//! lifecycle edge testable with a replay source.

use std::collections::VecDeque;
use std::fmt;

use crate::sampler::settings::SamplerSettings;
use crate::sampler::source::{StackSource, ThreadSample};
use crate::sampler::threads::ThreadFilter;
use crate::sampler::trie::{self, SampleTree};
use crate::sampler::windows::{WindowSample, WindowStatistics, WindowStatisticsCollector};
use crate::{Error, Result};

/// Completed background runs retained for "what happened before you asked".
pub const HISTORY_LIMIT: usize = trie::HISTORY_SIZE as usize;

/// Live view of the active run.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ProfilerInfo {
    pub started_ms: f64,
    pub elapsed_ms: f64,
    pub background: bool,
    pub auto_end_at_ms: Option<f64>,
    pub window: u32,
    pub samples: u64,
    pub thread_groups: usize,
    pub windows_recorded: usize,
}

/// The output of a stopped (not cancelled) run.
#[derive(Debug, Clone)]
pub struct ProfileResult {
    pub tree: SampleTree,
    pub windows: std::collections::BTreeMap<u32, WindowStatistics>,
    pub start_ms: f64,
    pub end_ms: f64,
    pub samples: u64,
    pub background: bool,
}

impl ProfileResult {
    pub fn duration_ms(&self) -> f64 {
        (self.end_ms - self.start_ms).max(0.0)
    }
}

struct Running {
    settings: SamplerSettings,
    filter: ThreadFilter,
    source: Box<dyn StackSource>,
    tree: SampleTree,
    windows: WindowStatisticsCollector,
    start_ms: f64,
    last_window: u32,
    samples: u64,
}

impl Running {
    fn window_at(&self, now_ms: f64) -> u32 {
        trie::monotonic_time_to_window(now_ms as i64)
    }

    fn rotate_if_needed(&mut self, window: u32, now_ms: f64) {
        if window == self.last_window {
            return;
        }
        self.windows.record_start_time(window, now_ms);
        self.windows
            .measure_now(self.last_window, now_ms, WindowSample::default());
        self.tree.prune_history(window);
        let oldest = window.saturating_sub(trie::HISTORY_SIZE);
        self.windows.prune(|recorded| recorded >= oldest);
        self.last_window = window;
    }

    fn insert(&mut self, sample: ThreadSample, window: u32, tick_duration: Option<f64>) {
        if sample.stack.is_empty() || !self.filter.includes(&sample.thread) {
            return;
        }
        if let Some(threshold) = self.settings.ticks_over_ms {
            match tick_duration {
                Some(duration) if duration >= threshold => {}
                _ => return,
            }
        }
        self.tree
            .insert_thread(&sample.thread, &sample.stack, window, 1.0);
        self.samples = self.samples.saturating_add(1);
    }
}

/// Owns at most one active sampler plus an installed source for the next run.
#[derive(Default)]
pub struct SamplerRunner {
    active: Option<Running>,
    idle_source: Option<Box<dyn StackSource>>,
    history: VecDeque<ProfileResult>,
}

impl fmt::Debug for SamplerRunner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SamplerRunner")
            .field("active", &self.active.is_some())
            .field("idle_source", &self.idle_source.as_ref().map(|s| s.name()))
            .field("history", &self.history.len())
            .finish()
    }
}

impl SamplerRunner {
    pub fn new() -> Self {
        Self::default()
    }

    /// Installs the source used by the next [`Self::start`], replacing any idle one.
    pub fn install_source(&mut self, source: Box<dyn StackSource>) {
        self.idle_source = Some(source);
    }

    /// Whether a source is ready for the next start.
    pub fn has_source(&self) -> bool {
        self.idle_source.is_some()
    }

    pub fn is_active(&self) -> bool {
        self.active.is_some()
    }

    pub fn active_settings(&self) -> Option<&SamplerSettings> {
        self.active.as_ref().map(|active| &active.settings)
    }

    /// Live information, or `None` when idle.
    pub fn info(&self, now_ms: f64) -> Option<ProfilerInfo> {
        let active = self.active.as_ref()?;
        Some(ProfilerInfo {
            started_ms: active.start_ms,
            elapsed_ms: (now_ms - active.start_ms).max(0.0),
            background: active.settings.background,
            auto_end_at_ms: active
                .settings
                .auto_end_ms
                .map(|timeout| active.start_ms + timeout as f64),
            window: active.last_window,
            samples: active.samples,
            thread_groups: active.tree.len(),
            windows_recorded: active.windows.len(),
        })
    }

    /// Starts a run, replacing a background one and refusing to replace a
    /// user-started one.
    pub fn start(&mut self, settings: SamplerSettings, now_ms: f64) -> Result<()> {
        settings.validate()?;
        let filter = ThreadFilter::new(settings.selector.clone())?;

        if let Some(active) = self.active.take() {
            if !active.settings.background {
                self.active = Some(active);
                return Err(Error::SamplerBusy);
            }
            self.idle_source = Some(active.source);
        }

        let source = self
            .idle_source
            .take()
            .ok_or(Error::Unsupported("stack sampling source"))?;
        let window = trie::monotonic_time_to_window(now_ms as i64);
        let mut windows = WindowStatisticsCollector::new();
        windows.record_start_time(window, now_ms);

        self.active = Some(Running {
            tree: SampleTree::with_grouper(settings.grouper),
            settings,
            filter,
            source,
            windows,
            start_ms: now_ms,
            last_window: window,
            samples: 0,
        });
        Ok(())
    }

    /// Pulls one sample from the active source and inserts it.
    ///
    /// Returns `Some` when an auto-end deadline fired during this poll.
    pub fn poll(
        &mut self,
        now_ms: f64,
        tick_duration: Option<f64>,
    ) -> Result<Option<ProfileResult>> {
        let Some(active) = self.active.as_ref() else {
            return Ok(None);
        };
        let auto_end = active
            .settings
            .auto_end_ms
            .map(|timeout| now_ms >= active.start_ms + timeout as f64)
            .unwrap_or(false);
        if auto_end {
            return self.stop(now_ms, WindowSample::default()).map(Some);
        }

        let Some(active) = self.active.as_mut() else {
            return Ok(None);
        };
        if tick_duration.is_some() {
            active.windows.count_tick();
        }
        let window = active.window_at(now_ms);
        active.rotate_if_needed(window, now_ms);
        let Some(sample) = active.source.sample()? else {
            return Ok(None);
        };
        active.insert(sample, window, tick_duration);
        Ok(None)
    }

    /// Records a host-supplied stack into the active run.
    pub fn record(
        &mut self,
        sample: ThreadSample,
        now_ms: f64,
        tick_duration: Option<f64>,
    ) -> Result<()> {
        let Some(active) = self.active.as_mut() else {
            return Err(Error::NoSampler);
        };
        if tick_duration.is_some() {
            active.windows.count_tick();
        }
        let window = active.window_at(now_ms);
        active.rotate_if_needed(window, now_ms);
        active.insert(sample, window, tick_duration);
        Ok(())
    }

    /// Records into an explicit window (deterministic hosts and tests).
    pub fn record_in_window(
        &mut self,
        sample: ThreadSample,
        window: u32,
        tick_duration: Option<f64>,
    ) -> Result<()> {
        let Some(active) = self.active.as_mut() else {
            return Err(Error::NoSampler);
        };
        if tick_duration.is_some() {
            active.windows.count_tick();
        }
        active.insert(sample, window, tick_duration);
        Ok(())
    }

    /// Stops the run and returns its snapshot. Background runs also land in
    /// the bounded history ring.
    pub fn stop(&mut self, now_ms: f64, sample: WindowSample) -> Result<ProfileResult> {
        let Some(mut active) = self.active.take() else {
            return Err(Error::NoSampler);
        };

        active
            .windows
            .measure_now(active.last_window, now_ms, sample);
        let result = ProfileResult {
            tree: active.tree,
            windows: active.windows.export().clone(),
            start_ms: active.start_ms,
            end_ms: now_ms,
            samples: active.samples,
            background: active.settings.background,
        };
        self.idle_source = Some(active.source);

        if result.background {
            self.history.push_back(result.clone());
            if self.history.len() > HISTORY_LIMIT {
                self.history.pop_front();
            }
        }
        Ok(result)
    }

    /// Stops without producing a profile.
    pub fn cancel(&mut self) -> Result<()> {
        let Some(active) = self.active.take() else {
            return Err(Error::NoSampler);
        };
        self.idle_source = Some(active.source);
        Ok(())
    }

    /// Completed background runs, oldest first.
    pub fn history(&self) -> &VecDeque<ProfileResult> {
        &self.history
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ThreadSelector;
    use crate::sampler::source::ReplaySource;
    use crate::sampler::trie::Frame;

    fn stack(symbol: &str) -> Vec<Frame> {
        vec![Frame::new("app", symbol)]
    }

    fn replay(source: &mut SamplerRunner, stacks: Vec<Vec<Frame>>) {
        source.install_source(Box::new(ReplaySource::from_stacks(stacks)));
    }

    fn sample(thread: &str, symbol: &str) -> ThreadSample {
        ThreadSample::new(1, thread, stack(symbol))
    }

    #[test]
    fn start_requires_source() {
        let mut runner = SamplerRunner::new();
        let error = runner.start(SamplerSettings::default(), 0.0).unwrap_err();
        assert!(matches!(error, Error::Unsupported("stack sampling source")));
    }

    #[test]
    fn start_and_stop_returns_tree() {
        let mut runner = SamplerRunner::new();
        replay(&mut runner, vec![stack("run")]);
        runner.start(SamplerSettings::default(), 0.0).unwrap();
        assert!(runner.is_active());
        runner.poll(0.0, Some(50.0)).unwrap();
        let result = runner.stop(1_000.0, WindowSample::default()).unwrap();
        assert_eq!(result.samples, 1);
        assert_eq!(result.tree.len(), 1);
        assert_eq!(result.tree.total_time(), 1.0);
        assert_eq!(result.duration_ms(), 1_000.0);
        assert!(!result.background);
        assert!(!runner.is_active());
        assert!(runner.has_source());
    }

    #[test]
    fn second_start_is_busy() {
        let mut runner = SamplerRunner::new();
        replay(&mut runner, vec![]);
        runner.start(SamplerSettings::default(), 0.0).unwrap();
        let error = runner.start(SamplerSettings::default(), 1.0).unwrap_err();
        assert!(matches!(error, Error::SamplerBusy));
        assert!(runner.is_active());
    }

    #[test]
    fn background_start_replaces_background() {
        let mut runner = SamplerRunner::new();
        replay(&mut runner, vec![]);
        let settings = SamplerSettings::default().with_background(true);
        runner.start(settings.clone(), 0.0).unwrap();
        runner.start(settings, 1.0).unwrap();
        assert!(runner.is_active());
        assert_eq!(runner.info(2.0).unwrap().started_ms, 1.0);
    }

    #[test]
    fn cancel_discards_tree() {
        let mut runner = SamplerRunner::new();
        replay(&mut runner, vec![stack("run")]);
        runner.start(SamplerSettings::default(), 0.0).unwrap();
        runner.poll(0.0, Some(50.0)).unwrap();
        runner.cancel().unwrap();
        assert!(!runner.is_active());
        assert!(runner.has_source());
        assert!(matches!(runner.cancel().unwrap_err(), Error::NoSampler));
    }

    #[test]
    fn only_ticks_over_drops_short_ticks() {
        let mut runner = SamplerRunner::new();
        replay(&mut runner, vec![stack("a"), stack("b")]);
        runner
            .start(SamplerSettings::default().with_ticks_over_ms(60.0), 0.0)
            .unwrap();
        runner.poll(0.0, Some(50.0)).unwrap();
        runner.poll(0.0, Some(80.0)).unwrap();
        let result = runner.stop(1_000.0, WindowSample::default()).unwrap();
        assert_eq!(result.samples, 1);
    }

    #[test]
    fn only_ticks_over_requires_duration() {
        let mut runner = SamplerRunner::new();
        replay(&mut runner, vec![stack("a")]);
        runner
            .start(SamplerSettings::default().with_ticks_over_ms(60.0), 0.0)
            .unwrap();
        runner.poll(0.0, None).unwrap();
        let result = runner.stop(1_000.0, WindowSample::default()).unwrap();
        assert_eq!(result.samples, 0);
        assert!(result.tree.is_empty());
    }

    #[test]
    fn auto_end_stops_on_poll() {
        let mut runner = SamplerRunner::new();
        replay(&mut runner, vec![stack("a")]);
        runner
            .start(SamplerSettings::default().with_timeout_ms(100), 0.0)
            .unwrap();
        assert!(runner.poll(99.0, None).unwrap().is_none());
        let result = runner.poll(150.0, None).unwrap().unwrap();
        assert!(!runner.is_active());
        assert_eq!(result.end_ms, 150.0);
        assert!(runner.poll(200.0, None).unwrap().is_none());
    }

    #[test]
    fn window_rotation_measures_previous() {
        let mut runner = SamplerRunner::new();
        replay(&mut runner, vec![]);
        runner
            .start(SamplerSettings::default(), 1_000_000.0)
            .unwrap();
        let first = runner.info(1_000_000.0).unwrap().window;
        runner.poll(1_061_000.0, None).unwrap();
        let second = runner.info(1_061_000.0).unwrap().window;
        assert_ne!(first, second);
        let result = runner.stop(1_061_500.0, WindowSample::default()).unwrap();
        assert!(!result.windows.is_empty());
    }

    #[test]
    fn thread_selector_filters_samples() {
        let mut runner = SamplerRunner::new();
        runner.install_source(Box::new(ReplaySource::new(vec![
            sample("main", "run"),
            sample("worker", "work"),
        ])));
        runner
            .start(
                SamplerSettings::default()
                    .with_selector(ThreadSelector::Specific(vec!["MAIN".to_owned()])),
                0.0,
            )
            .unwrap();
        runner.poll(0.0, Some(50.0)).unwrap();
        runner.poll(0.0, Some(50.0)).unwrap();
        let result = runner.stop(1_000.0, WindowSample::default()).unwrap();
        assert_eq!(result.samples, 1);
    }

    #[test]
    fn background_history_is_bounded() {
        let mut runner = SamplerRunner::new();
        replay(&mut runner, vec![]);
        for index in 0..HISTORY_LIMIT + 5 {
            runner
                .start(
                    SamplerSettings::default().with_background(true),
                    index as f64,
                )
                .unwrap();
            runner
                .stop(index as f64 + 1.0, WindowSample::default())
                .unwrap();
        }
        assert_eq!(runner.history().len(), HISTORY_LIMIT);
    }

    #[test]
    fn info_reports_elapsed_and_samples() {
        let mut runner = SamplerRunner::new();
        replay(&mut runner, vec![stack("a")]);
        runner.start(SamplerSettings::default(), 10.0).unwrap();
        runner.poll(10.0, Some(50.0)).unwrap();
        let info = runner.info(1_010.0).unwrap();
        assert_eq!(info.elapsed_ms, 1_000.0);
        assert_eq!(info.samples, 1);
        assert_eq!(info.thread_groups, 1);
        assert!(info.auto_end_at_ms.is_none());
    }

    #[test]
    fn record_requires_active_run() {
        let mut runner = SamplerRunner::new();
        assert!(matches!(
            runner
                .record_in_window(sample("main", "run"), 0, None)
                .unwrap_err(),
            Error::NoSampler
        ));
    }
}
