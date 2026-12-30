//! Engine: owns every subsystem and routes `/spark` commands to them.
//!
//! Ports the orchestration half of spark's `SparkPlatform`
//! (`common/SparkPlatform.java:70-208`). The host server pushes ticks, pauses,
//! samples and command lines in; the engine holds the statistics, the tick
//! monitor, the sample tree and the system monitors, and never owns a socket
//! or a world. Sampling and polling threads belong to the host, which calls
//! [`SparkEngine::record_sample`] and [`SparkEngine::poll_monitors`].

use std::time::Instant;

use sunrise_plugin_sdk::server_metrics::{
    MemoryStats, ServerMetricsHost, ServerTickSample, TickStats, WorldCensus,
};

use crate::command::misc;
use crate::monitor::cpu::CpuMonitor;
use crate::monitor::disk::DiskMonitor;
use crate::monitor::memory::MemoryMonitor;
use crate::monitor::net::NetworkMonitor;
use crate::monitor::ping::PingMonitor;
use crate::monitor::tick::{Report, ReportPredicate, TickMonitor};
use crate::sampler::runner::{ProfileResult, ProfilerInfo, SamplerRunner};
use crate::sampler::settings::SamplerSettings;
use crate::sampler::source::StackSource;
use crate::sampler::trie::{Frame, SampleTree};
use crate::sampler::windows::WindowSample;
use crate::tick::TickStatistics;
use crate::{CommandReply, CommandRequest, Millis, Nanos, StatWindow, TARGET_TPS, TickEvent};

/// Baseline length spark uses before a tick monitor starts reporting.
pub const DEFAULT_TICK_MONITOR_BASELINE_TICKS: u32 = 120;

/// Minimum time between slow-tick alerts so sustained lag cannot flood chat.
pub const TICK_ALERT_COOLDOWN_NANOS: Nanos = 1_000_000_000;

/// Maximum recent tick samples mirrored from the host for commands and panels.
pub const RECENT_TICK_LIMIT: usize = 120;

/// Latest telemetry pulled from the host's `ServerMetricsHost` seam.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct HostTelemetry {
    pub tick_stats: Option<TickStats>,
    pub recent_ticks: Vec<ServerTickSample>,
    pub memory: Option<MemoryStats>,
    pub census: WorldCensus,
}

impl HostTelemetry {
    /// Snapshots every read-only telemetry method of a host.
    pub fn from_host(host: &mut dyn ServerMetricsHost) -> Self {
        let tick_stats = host.tick_stats();
        let tick_stats = (tick_stats.sample_count > 0).then_some(tick_stats);
        Self {
            tick_stats,
            recent_ticks: host.tick_times_nanos(RECENT_TICK_LIMIT),
            memory: host.memory_stats(),
            census: host.world_census(),
        }
    }
}

/// Runtime configuration the host may override before enabling the engine.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct EngineConfig {
    pub target_tps: u32,
    pub tick_monitor_baseline_ticks: u32,
    pub tick_monitor_predicate: ReportPredicate,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            target_tps: TARGET_TPS,
            tick_monitor_baseline_ticks: DEFAULT_TICK_MONITOR_BASELINE_TICKS,
            tick_monitor_predicate: ReportPredicate::default(),
        }
    }
}

/// The crate's top-level handle: every subsystem, no transport.
#[derive(Debug)]
pub struct SparkEngine {
    config: EngineConfig,
    stats: TickStatistics,
    tick_monitor: Option<TickMonitor>,
    tick_monitor_predicate: Option<ReportPredicate>,
    tick_monitor_started_announced: bool,
    last_alert_at: Option<Nanos>,
    last_tick_started: Nanos,
    sample_tree: SampleTree,
    cpu: CpuMonitor,
    memory: MemoryMonitor,
    disk: DiskMonitor,
    net: NetworkMonitor,
    ping: PingMonitor,
    host: HostTelemetry,
    profiler: SamplerRunner,
    epoch: Instant,
}

impl Default for SparkEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkEngine {
    /// Creates an engine targeting 20 TPS with empty subsystems.
    pub fn new() -> Self {
        Self::with_config(EngineConfig::default())
    }

    /// Creates an engine with a host-supplied configuration.
    pub fn with_config(config: EngineConfig) -> Self {
        Self {
            stats: TickStatistics::new(config.target_tps),
            tick_monitor: None,
            tick_monitor_predicate: None,
            tick_monitor_started_announced: false,
            last_alert_at: None,
            last_tick_started: 0,
            sample_tree: SampleTree::new(),
            cpu: CpuMonitor::new(),
            memory: MemoryMonitor::new(),
            disk: DiskMonitor::new(),
            net: NetworkMonitor::new(),
            ping: PingMonitor::new(),
            host: HostTelemetry::default(),
            profiler: SamplerRunner::new(),
            epoch: Instant::now(),
            config,
        }
    }

    /// The configuration the engine was built with.
    pub fn config(&self) -> &EngineConfig {
        &self.config
    }

    /// Applies a new configuration, resetting tick statistics when the target rate changes.
    pub fn reconfigure(&mut self, config: EngineConfig) {
        if config.target_tps != self.config.target_tps {
            self.stats = TickStatistics::new(config.target_tps);
        }
        self.config = config;
    }

    /// Records a completed tick and returns any reports it triggered.
    pub fn on_tick(&mut self, event: TickEvent) -> Vec<Report> {
        self.stats.on_tick(event);
        self.last_tick_started = event.started;
        let reports: Vec<Report> = match &mut self.tick_monitor {
            Some(monitor) => monitor.on_tick(event.started).into_iter().collect(),
            None => Vec::new(),
        };
        let mut accepted = Vec::with_capacity(reports.len());
        for report in reports {
            match report {
                Report::Started { .. } => {
                    if !self.tick_monitor_started_announced {
                        self.tick_monitor_started_announced = true;
                        accepted.push(report);
                    }
                }
                Report::Tick { .. } | Report::Pause { .. } => {
                    if self.allow_alert(event.started) {
                        accepted.push(report);
                    }
                }
                Report::Baseline { .. } => accepted.push(report),
            }
        }
        accepted
    }

    /// Records a named pause (spark's GC substitute) during the current tick.
    pub fn on_pause(&mut self, cause: &str, duration_ms: f64) -> Option<Report> {
        let report = self
            .tick_monitor
            .as_mut()
            .and_then(|monitor| monitor.on_pause(cause, duration_ms))?;
        self.allow_alert(self.last_tick_started).then_some(report)
    }

    fn allow_alert(&mut self, at: Nanos) -> bool {
        if let Some(last) = self.last_alert_at
            && at.saturating_sub(last) < TICK_ALERT_COOLDOWN_NANOS
        {
            return false;
        }
        self.last_alert_at = Some(at);
        true
    }

    /// Arms the tick monitor; reports flow from subsequent [`Self::on_tick`].
    pub fn enable_tick_monitor(&mut self, predicate: ReportPredicate) {
        self.tick_monitor = Some(TickMonitor::new(
            predicate,
            self.config.tick_monitor_baseline_ticks,
        ));
        self.tick_monitor_predicate = Some(predicate);
        self.tick_monitor_started_announced = false;
        self.last_alert_at = None;
        self.last_tick_started = 0;
    }

    /// Marks the enable reply as the start announcement so the first tick does not repeat it.
    pub fn suppress_tick_monitor_started_report(&mut self) {
        self.tick_monitor_started_announced = true;
    }

    /// Disarms the tick monitor, returning whether one was active.
    pub fn disable_tick_monitor(&mut self) -> bool {
        self.tick_monitor_predicate = None;
        self.tick_monitor_started_announced = false;
        self.last_alert_at = None;
        self.tick_monitor.take().is_some()
    }

    /// Whether a tick monitor is armed.
    pub fn tick_monitor_active(&self) -> bool {
        self.tick_monitor.is_some()
    }

    /// The predicate of the armed monitor, if any.
    pub fn tick_monitor_predicate(&self) -> Option<ReportPredicate> {
        self.tick_monitor_predicate
    }

    /// Inserts one sampled stack into the aggregation tree.
    pub fn record_sample(&mut self, thread: &str, stack: &[Frame], window: u32, weight: f64) {
        self.sample_tree
            .insert_thread(thread, stack, window, weight);
    }

    /// Installs the stack source the next `/spark profiler start` uses.
    pub fn install_stack_source(&mut self, source: Box<dyn StackSource>) {
        self.profiler.install_source(source);
    }

    /// Starts the profiler with the installed source.
    pub fn start_profiler(&mut self, settings: SamplerSettings) -> crate::Result<()> {
        self.profiler.start(settings, self.now_ms())
    }

    /// Pulls one sample through the active profiler.
    ///
    /// An auto-ended run returns its snapshot and replaces the engine tree.
    pub fn poll_profiler(
        &mut self,
        at: Nanos,
        tick_duration: Option<Millis>,
    ) -> crate::Result<Option<ProfileResult>> {
        let result = self.profiler.poll(at as f64 / 1_000_000.0, tick_duration)?;
        if let Some(profile) = &result {
            self.sample_tree = profile.tree.clone();
        }
        Ok(result)
    }

    /// Stops the profiler, records the closing window and returns the snapshot.
    pub fn stop_profiler(&mut self) -> crate::Result<ProfileResult> {
        let mspt = self.stats.duration(StatWindow::Min1);
        let sample = WindowSample {
            tps: self.stats.tps(StatWindow::Min1),
            mspt_median: mspt.map(|summary| summary.median).unwrap_or(0.0),
            mspt_max: mspt.map(|summary| summary.max).unwrap_or(0.0),
            cpu_process: self.cpu.process_average(StatWindow::Min1),
            cpu_system: self.cpu.system_average(StatWindow::Min1),
            ..WindowSample::default()
        };
        let result = self.profiler.stop(self.now_ms(), sample)?;
        self.sample_tree = result.tree.clone();
        Ok(result)
    }

    /// Cancels the profiler without producing a snapshot.
    pub fn cancel_profiler(&mut self) -> crate::Result<()> {
        self.profiler.cancel()
    }

    /// Live profiler state, or `None` when idle.
    pub fn profiler_info(&self) -> Option<ProfilerInfo> {
        self.profiler.info(self.now_ms())
    }

    /// Records a host-supplied stack into the active profiler.
    pub fn record_profiler_sample(
        &mut self,
        thread: &str,
        stack: &[Frame],
        window: u32,
        tick_duration: Option<Millis>,
    ) -> crate::Result<()> {
        let sample = crate::sampler::source::ThreadSample::new(0, thread, stack.to_vec());
        self.profiler
            .record_in_window(sample, window, tick_duration)
    }

    fn now_ms(&self) -> f64 {
        self.epoch.elapsed().as_secs_f64() * 1000.0
    }

    /// Applies a host telemetry snapshot and updates the derived monitors.
    pub fn apply_host_telemetry(&mut self, telemetry: HostTelemetry) {
        if let Some(memory) = &telemetry.memory {
            let at = self.epoch.elapsed().as_nanos() as u64;
            self.memory.observe_host(at, memory.clone());
        }
        self.host = telemetry;
    }

    /// The latest telemetry mirrored from `ServerMetricsHost`.
    pub fn host_telemetry(&self) -> &HostTelemetry {
        &self.host
    }

    /// Records one player ping sample in milliseconds.
    pub fn record_ping(&mut self, player: impl Into<String>, ping_ms: f64) {
        let player = player.into();
        self.ping.observe(&player, ping_ms);
    }

    /// The rolling 15-minute ping monitor.
    pub fn ping(&self) -> &PingMonitor {
        &self.ping
    }

    pub fn ping_mut(&mut self) -> &mut PingMonitor {
        &mut self.ping
    }

    /// Runs the scheduled monitor poll; host telemetry arrives via
    /// [`Self::apply_host_telemetry`] and disk usage via `statvfs`.
    pub fn poll_monitors(&mut self, _at: Nanos) {
        let _ = self.disk.poll();
    }

    /// Routes one parsed command through `command::misc::dispatch`.
    pub fn dispatch(&mut self, request: &CommandRequest) -> CommandReply {
        misc::dispatch(self, request)
    }

    pub fn stats(&self) -> &TickStatistics {
        &self.stats
    }

    pub fn sample_tree(&self) -> &SampleTree {
        &self.sample_tree
    }

    pub fn sample_tree_mut(&mut self) -> &mut SampleTree {
        &mut self.sample_tree
    }

    pub fn cpu(&self) -> &CpuMonitor {
        &self.cpu
    }

    pub fn cpu_mut(&mut self) -> &mut CpuMonitor {
        &mut self.cpu
    }

    pub fn memory(&self) -> &MemoryMonitor {
        &self.memory
    }

    pub fn memory_mut(&mut self) -> &mut MemoryMonitor {
        &mut self.memory
    }

    pub fn disk(&self) -> &DiskMonitor {
        &self.disk
    }

    pub fn disk_mut(&mut self) -> &mut DiskMonitor {
        &mut self.disk
    }

    pub fn net(&self) -> &NetworkMonitor {
        &self.net
    }

    pub fn net_mut(&mut self) -> &mut NetworkMonitor {
        &mut self.net
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::parse;
    use crate::sampler::trie::Frame;

    fn tick(index: u64, started: Nanos, duration: Option<f64>) -> TickEvent {
        TickEvent {
            index,
            started,
            duration,
        }
    }

    #[test]
    fn enable_wires_every_subsystem() {
        let mut engine = SparkEngine::new();
        assert_eq!(engine.stats().target_tps(), TARGET_TPS);
        assert!(engine.sample_tree().is_empty());
        assert!(!engine.tick_monitor_active());

        engine.record_sample("main", &[Frame::new("app", "run")], 0, 1.0);
        assert_eq!(engine.sample_tree().len(), 1);

        engine.enable_tick_monitor(ReportPredicate::duration(60.0));
        assert!(engine.tick_monitor_active());

        let request = parse::parse(&["spark".to_owned(), "tps".to_owned()]).unwrap();
        let reply = engine.dispatch(&request);
        assert!(reply.into_lines()[0].starts_with("TPS from last"));
    }

    #[test]
    fn suppressed_start_is_not_repeated_on_first_tick() {
        let mut engine = SparkEngine::new();
        engine.enable_tick_monitor(ReportPredicate::duration(10.0));
        engine.suppress_tick_monitor_started_report();
        assert!(engine.on_tick(tick(0, 0, Some(50.0))).is_empty());
        assert!(engine.on_tick(tick(1, 50_000_000, Some(50.0))).is_empty());
    }

    #[test]
    fn disable_stops_reports() {
        let mut engine = SparkEngine::new();
        engine.enable_tick_monitor(ReportPredicate::duration(10.0));
        assert!(!engine.on_tick(tick(0, 0, Some(50.0))).is_empty());
        assert!(engine.disable_tick_monitor());
        assert!(engine.on_tick(tick(1, 50_000_000, Some(50.0))).is_empty());
        assert!(!engine.tick_monitor_active());
    }

    #[test]
    fn pause_is_reported_only_while_armed() {
        let mut engine = SparkEngine::with_config(EngineConfig {
            tick_monitor_baseline_ticks: 2,
            ..EngineConfig::default()
        });
        assert!(engine.on_pause("GC", 10.0).is_none());

        engine.enable_tick_monitor(ReportPredicate::duration(60.0));
        let mut started = 1_000_000_000;
        for index in 0..4 {
            engine.on_tick(tick(index, started, Some(50.0)));
            started += 50_000_000;
        }
        let report = engine.on_pause("GC", 42.0).expect("pause report");
        assert_eq!(
            report.lines()[0].plain(),
            "Tick #3 included GC lasting 42 ms."
        );
    }

    #[test]
    fn end_to_end_slow_tick_alert() {
        let mut engine = SparkEngine::with_config(EngineConfig {
            tick_monitor_baseline_ticks: 2,
            ..EngineConfig::default()
        });
        engine.enable_tick_monitor(ReportPredicate::percentage(100.0));
        let mut started = 0;
        let mut saw_started = false;
        for index in 0..40 {
            for report in engine.on_tick(tick(index, started, Some(50.0))) {
                if matches!(report, Report::Started { .. }) {
                    saw_started = true;
                }
            }
            started += 50_000_000;
        }
        assert!(saw_started);

        let mut reported = false;
        for index in 40..60 {
            started += 200_000_000;
            if engine
                .on_tick(tick(index, started, Some(200.0)))
                .iter()
                .any(|report| matches!(report, Report::Tick { .. }))
            {
                reported = true;
            }
        }
        assert!(reported);
    }

    #[test]
    fn slow_tick_alerts_are_cooldown_throttled() {
        let mut engine = SparkEngine::with_config(EngineConfig {
            tick_monitor_baseline_ticks: 2,
            ..EngineConfig::default()
        });
        engine.enable_tick_monitor(ReportPredicate::duration(100.0));
        let mut started = 0;
        for index in 0..3 {
            engine.on_tick(tick(index, started, Some(50.0)));
            started += 50_000_000;
        }

        let mut alert_times = Vec::new();
        for index in 3..43 {
            started += 150_000_000;
            if engine
                .on_tick(tick(index, started, Some(150.0)))
                .iter()
                .any(|report| matches!(report, Report::Tick { .. }))
            {
                alert_times.push(started);
            }
        }
        assert!(!alert_times.is_empty());
        assert!(alert_times.len() <= 7, "{alert_times:?}");
        for pair in alert_times.windows(2) {
            assert!(pair[1] - pair[0] >= TICK_ALERT_COOLDOWN_NANOS);
        }
    }

    #[test]
    fn profiler_requires_a_source() {
        let mut engine = SparkEngine::new();
        let error = engine
            .start_profiler(SamplerSettings::default())
            .unwrap_err();
        assert!(matches!(
            error,
            crate::Error::Unsupported("stack sampling source")
        ));
        assert!(engine.profiler_info().is_none());
    }

    #[test]
    fn profiler_lifecycle_with_replay_source() {
        use crate::sampler::source::ReplaySource;

        let mut engine = SparkEngine::new();
        engine.install_stack_source(Box::new(ReplaySource::from_stacks(vec![vec![Frame::new(
            "app", "run",
        )]])));
        engine.start_profiler(SamplerSettings::default()).unwrap();
        assert!(engine.profiler_info().is_some());

        engine.poll_profiler(0, Some(50.0)).unwrap();
        let result = engine.stop_profiler().unwrap();
        assert_eq!(result.samples, 1);
        assert_eq!(engine.sample_tree().len(), 1);
        assert!(engine.profiler_info().is_none());
    }

    #[test]
    fn profiler_auto_end_replaces_tree() {
        use crate::sampler::source::ReplaySource;

        let mut engine = SparkEngine::new();
        engine.install_stack_source(Box::new(ReplaySource::from_stacks(vec![vec![Frame::new(
            "app", "run",
        )]])));
        engine
            .start_profiler(SamplerSettings::default().with_timeout_ms(1))
            .unwrap();
        engine.poll_profiler(0, Some(50.0)).unwrap();
        let finished = engine
            .poll_profiler(1_000_000_000, Some(50.0))
            .unwrap()
            .expect("auto-ended profile");
        assert!(!finished.background);
        assert_eq!(finished.samples, 1);
        assert_eq!(engine.sample_tree().len(), 1);
    }

    #[test]
    fn profiler_cancel_keeps_engine_tree_empty() {
        use crate::sampler::source::ReplaySource;

        let mut engine = SparkEngine::new();
        engine.install_stack_source(Box::new(ReplaySource::from_stacks(vec![vec![Frame::new(
            "app", "run",
        )]])));
        engine.start_profiler(SamplerSettings::default()).unwrap();
        engine.poll_profiler(0, Some(50.0)).unwrap();
        engine.cancel_profiler().unwrap();
        assert!(engine.sample_tree().is_empty());
        assert!(engine.profiler_info().is_none());
    }
}
