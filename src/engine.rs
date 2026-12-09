//! Engine: owns every subsystem and routes `/spark` commands to them.
//!
//! Ports the orchestration half of spark's `SparkPlatform`
//! (`common/SparkPlatform.java:70-208`). The host server pushes ticks, pauses,
//! samples and command lines in; the engine holds the statistics, the tick
//! monitor, the sample tree and the system monitors, and never owns a socket
//! or a world. Sampling and polling threads belong to the host, which calls
//! [`SparkEngine::record_sample`] and [`SparkEngine::poll_monitors`].

use crate::command::misc;
use crate::monitor::cpu::CpuMonitor;
use crate::monitor::disk::DiskMonitor;
use crate::monitor::memory::MemoryMonitor;
use crate::monitor::net::NetworkMonitor;
use crate::monitor::tick::{Report, ReportPredicate, TickMonitor};
use crate::sampler::trie::{Frame, SampleTree};
use crate::tick::TickStatistics;
use crate::{CommandReply, CommandRequest, Nanos, TARGET_TPS, TickEvent};

/// Baseline length spark uses before a tick monitor starts reporting.
pub const DEFAULT_TICK_MONITOR_BASELINE_TICKS: u32 = 120;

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
#[derive(Debug, Clone)]
pub struct SparkEngine {
    config: EngineConfig,
    stats: TickStatistics,
    tick_monitor: Option<TickMonitor>,
    tick_monitor_predicate: Option<ReportPredicate>,
    sample_tree: SampleTree,
    cpu: CpuMonitor,
    memory: MemoryMonitor,
    disk: DiskMonitor,
    net: NetworkMonitor,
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
            sample_tree: SampleTree::new(),
            cpu: CpuMonitor::new(),
            memory: MemoryMonitor::new(),
            disk: DiskMonitor::new(),
            net: NetworkMonitor::new(),
            config,
        }
    }

    /// The configuration the engine was built with.
    pub fn config(&self) -> &EngineConfig {
        &self.config
    }

    /// Records a completed tick and returns any reports it triggered.
    pub fn on_tick(&mut self, event: TickEvent) -> Vec<Report> {
        self.stats.on_tick(event);
        match &mut self.tick_monitor {
            Some(monitor) => monitor.on_tick(event.started).into_iter().collect(),
            None => Vec::new(),
        }
    }

    /// Records a named pause (spark's GC substitute) during the current tick.
    pub fn on_pause(&mut self, cause: &str, duration_ms: f64) -> Option<Report> {
        self.tick_monitor
            .as_mut()
            .and_then(|monitor| monitor.on_pause(cause, duration_ms))
    }

    /// Arms the tick monitor; reports flow from subsequent [`Self::on_tick`].
    pub fn enable_tick_monitor(&mut self, predicate: ReportPredicate) {
        self.tick_monitor = Some(TickMonitor::new(
            predicate,
            self.config.tick_monitor_baseline_ticks,
        ));
        self.tick_monitor_predicate = Some(predicate);
    }

    /// Disarms the tick monitor, returning whether one was active.
    pub fn disable_tick_monitor(&mut self) -> bool {
        self.tick_monitor_predicate = None;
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

    /// Runs the 1 Hz monitor poll the host schedules.
    pub fn poll_monitors(&mut self, at: Nanos) {
        self.cpu.poll(at);
        let _ = self.memory.poll(at);
        let _ = self.disk.poll();
        let _ = self.net.poll(at);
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
}
