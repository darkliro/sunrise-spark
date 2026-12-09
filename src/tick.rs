//! Tick statistics: TPS and tick-duration windows fed by host tick events.
//!
//! Ports spark's `SparkTickStatistics` (`SparkTickStatistics.java:49-222`).
//! TPS is sampled once per second (every `target_tps` ticks) and time-weighted
//! across the 5s/10s/1m/5m/15m windows; durations feed 10s/1m/5m rolling
//! windows of 200/1200/6000 samples at 20 TPS.

use std::collections::BTreeMap;

use crate::stats::{RollingWindow, TpsWindow};
use crate::{Millis, Nanos, StatWindow, Summary, TickEvent};

/// Seconds in one second, as nanoseconds, as `f64`.
const NANOS_PER_SEC: f64 = 1_000_000_000.0;

/// Receives every tick the host pushes.
///
/// spark models this as `TickHook.Callback` plus `TickReporter.Callback`; here
/// one event carries both the counter and the optional duration, and the bus
/// fans it out to every subscriber.
pub trait TickSubscriber {
    fn on_tick(&mut self, event: TickEvent);
}

/// Handle returned by [`TickBus::subscribe`], passable to [`TickBus::unsubscribe`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SubscriptionId(u64);

/// Fan-out for [`TickEvent`]s.
///
/// The host owns one bus and dispatches every completed tick; statistics and
/// monitors subscribe instead of being polled. Delivery order is subscription
/// order.
#[derive(Default)]
pub struct TickBus {
    next: u64,
    subscribers: BTreeMap<u64, Box<dyn TickSubscriber>>,
}

impl TickBus {
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a subscriber and returns its handle.
    pub fn subscribe(&mut self, subscriber: impl TickSubscriber + 'static) -> SubscriptionId {
        self.next += 1;
        self.subscribers.insert(self.next, Box::new(subscriber));
        SubscriptionId(self.next)
    }

    /// Removes a subscriber; returns whether it was registered.
    pub fn unsubscribe(&mut self, id: SubscriptionId) -> bool {
        self.subscribers.remove(&id.0).is_some()
    }

    /// Delivers one tick to every live subscriber.
    pub fn dispatch(&mut self, event: TickEvent) {
        for subscriber in self.subscribers.values_mut() {
            subscriber.on_tick(event);
        }
    }

    /// Number of live subscribers.
    pub fn len(&self) -> usize {
        self.subscribers.len()
    }

    /// Whether no subscriber is registered.
    pub fn is_empty(&self) -> bool {
        self.subscribers.is_empty()
    }
}

/// TPS and tick-duration statistics for one server process.
#[derive(Debug, Clone)]
pub struct TickStatistics {
    target_tps: u32,
    sample_interval: u64,
    last_sample: Option<Nanos>,
    tps: BTreeMap<StatWindow, TpsWindow>,
    durations: BTreeMap<StatWindow, RollingWindow>,
    duration_supported: bool,
    ticks_seen: u64,
}

impl TickStatistics {
    /// Creates statistics for a server targeting `target_tps`.
    pub fn new(target_tps: u32) -> Self {
        let target = target_tps.max(1);
        let tps = StatWindow::TPS
            .into_iter()
            .map(|window| (window, TpsWindow::new(window.secs() as usize, target)))
            .collect();
        let durations = StatWindow::DURATION
            .into_iter()
            .map(|window| (window, RollingWindow::new(window.samples_at(target))))
            .collect();
        Self {
            target_tps: target,
            sample_interval: target as u64,
            last_sample: None,
            tps,
            durations,
            duration_supported: false,
            ticks_seen: 0,
        }
    }

    /// Records one completed tick.
    ///
    /// Durations are recorded on every tick that carries one; TPS is sampled
    /// once per `target_tps` ticks and ignores non-monotonic clocks instead of
    /// dividing by zero, exactly as spark does.
    pub fn on_tick(&mut self, event: TickEvent) {
        self.ticks_seen += 1;

        if let Some(duration) = event.duration {
            self.duration_supported = true;
            for window in self.durations.values_mut() {
                window.push(duration);
            }
        }

        if !event.index.is_multiple_of(self.sample_interval) {
            return;
        }

        let Some(last) = self.last_sample else {
            self.last_sample = Some(event.started);
            return;
        };
        if event.started <= last {
            return;
        }

        let elapsed = event.started - last;
        let current_tps = (self.sample_interval as f64 * NANOS_PER_SEC) / elapsed as f64;
        for window in self.tps.values_mut() {
            window.add(current_tps, elapsed);
        }
        self.last_sample = Some(event.started);
    }

    /// Time-weighted TPS for one window (0 before the first sample).
    pub fn tps(&self, window: StatWindow) -> f64 {
        self.tps.get(&window).map(TpsWindow::average).unwrap_or(0.0)
    }

    /// Duration summary for one window, or `None` when the host never
    /// reported a duration (spark's `isDurationSupported`).
    pub fn duration(&self, window: StatWindow) -> Option<Summary> {
        if !self.duration_supported {
            return None;
        }
        self.durations.get(&window).map(RollingWindow::summary)
    }

    /// Whether the host supplies tick durations.
    pub fn duration_supported(&self) -> bool {
        self.duration_supported
    }

    /// The configured target tick rate.
    pub fn target_tps(&self) -> u32 {
        self.target_tps
    }

    /// The ideal tick budget in milliseconds (`1000 / target_tps`).
    pub fn ideal_tick_ms(&self) -> Millis {
        1000.0 / self.target_tps as f64
    }

    /// Maximum samples retained by a duration window (200/1200/6000 at 20 TPS).
    pub fn duration_capacity(&self, window: StatWindow) -> Option<usize> {
        self.durations.get(&window).map(RollingWindow::capacity)
    }

    /// Ticks observed since construction.
    pub fn ticks_seen(&self) -> u64 {
        self.ticks_seen
    }
}

impl TickSubscriber for TickStatistics {
    fn on_tick(&mut self, event: TickEvent) {
        TickStatistics::on_tick(self, event);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(index: u64, started: Nanos, duration: Option<Millis>) -> TickEvent {
        TickEvent {
            index,
            started,
            duration,
        }
    }

    #[derive(Clone, Default)]
    struct Recorder(std::sync::Arc<std::sync::Mutex<Vec<u64>>>);

    impl Recorder {
        fn seen(&self) -> Vec<u64> {
            self.0.lock().unwrap().clone()
        }
    }

    impl TickSubscriber for Recorder {
        fn on_tick(&mut self, event: TickEvent) {
            self.0.lock().unwrap().push(event.index);
        }
    }

    #[test]
    fn samples_only_on_interval() {
        let mut stats = TickStatistics::new(20);
        // 100 ms ticks: the tick-20 sample reads 10 TPS.
        for index in 0..=20 {
            stats.on_tick(event(index, index * 100_000_000, None));
        }
        let after_sample = stats.tps(StatWindow::Sec5);
        assert!(after_sample < 20.0);
        // No sample between tick 21 and 39, so the window is unchanged.
        for index in 21..=39 {
            stats.on_tick(event(index, index * 100_000_000, None));
        }
        assert!((after_sample - stats.tps(StatWindow::Sec5)).abs() < f64::EPSILON);
    }

    #[test]
    fn steady_20_tps() {
        let mut stats = TickStatistics::new(20);
        for index in 0..=200 {
            stats.on_tick(event(index, index * 50_000_000, None));
        }
        for window in StatWindow::TPS {
            assert!((stats.tps(window) - 20.0).abs() < 1e-9, "{window:?}");
        }
    }

    #[test]
    fn slow_tick_lowers_all_windows() {
        let mut stats = TickStatistics::new(20);
        stats.on_tick(event(0, 0, None));
        // A 2 s gap between sample ticks yields 10 TPS.
        stats.on_tick(event(20, 2_000_000_000, None));
        for window in StatWindow::TPS {
            assert!(stats.tps(window) < 20.0, "{window:?} should drop below 20");
        }
    }

    #[test]
    fn non_monotonic_clock_is_ignored() {
        let mut stats = TickStatistics::new(20);
        stats.on_tick(event(0, 1_000_000_000, None));
        stats.on_tick(event(20, 500_000_000, None));
        // No sample recorded, so the windows keep their seeded value.
        assert!((stats.tps(StatWindow::Sec5) - 20.0).abs() < 1e-9);
    }

    #[test]
    fn no_durations_without_reporter() {
        let mut stats = TickStatistics::new(20);
        for index in 0..=40 {
            stats.on_tick(event(index, index * 50_000_000, None));
        }
        assert!(!stats.duration_supported());
        for window in StatWindow::DURATION {
            assert!(stats.duration(window).is_none());
        }
    }

    #[test]
    fn durations_after_ticks() {
        let mut stats = TickStatistics::new(20);
        for index in 0..=40 {
            stats.on_tick(event(index, index * 50_000_000, Some(50.0)));
        }
        assert!(stats.duration_supported());
        let summary = stats.duration(StatWindow::Sec10).unwrap();
        assert!((summary.mean - 50.0).abs() < 1e-9);
        assert!((summary.max - 50.0).abs() < 1e-9);
    }

    #[test]
    fn window_sizes_200_1200_6000() {
        let stats = TickStatistics::new(20);
        assert_eq!(stats.duration_capacity(StatWindow::Sec10), Some(200));
        assert_eq!(stats.duration_capacity(StatWindow::Min1), Some(1200));
        assert_eq!(stats.duration_capacity(StatWindow::Min5), Some(6000));
    }

    #[test]
    fn target_budget() {
        let stats = TickStatistics::new(20);
        assert_eq!(stats.target_tps(), 20);
        assert!((stats.ideal_tick_ms() - 50.0).abs() < 1e-9);
    }

    #[test]
    fn subscribers_receive_every_tick() {
        let mut bus = TickBus::new();
        let first = Recorder::default();
        let second = Recorder::default();
        bus.subscribe(first.clone());
        bus.subscribe(second.clone());
        for index in 0..3 {
            bus.dispatch(event(index, index * 50_000_000, None));
        }
        assert_eq!(first.seen(), vec![0, 1, 2]);
        assert_eq!(second.seen(), vec![0, 1, 2]);
        assert_eq!(bus.len(), 2);
    }

    #[test]
    fn unsubscribe_stops_delivery() {
        let mut bus = TickBus::new();
        let first = Recorder::default();
        let second = Recorder::default();
        let first_id = bus.subscribe(first.clone());
        bus.subscribe(second.clone());
        bus.dispatch(event(0, 0, None));
        assert!(bus.unsubscribe(first_id));
        assert!(!bus.unsubscribe(first_id));
        bus.dispatch(event(1, 50_000_000, None));
        assert_eq!(first.seen(), vec![0]);
        assert_eq!(second.seen(), vec![0, 1]);
        assert_eq!(bus.len(), 1);
    }

    /// Walks the pieces the engine will wire together: a bus feeding statistics
    /// and a tick monitor while a `/spark` command line is parsed and formatted.
    #[test]
    fn stats_monitor_and_command_round_trip() {
        use crate::TARGET_TPS;
        use crate::command::parse;
        use crate::format;
        use crate::monitor::tick::{ReportPredicate, TickMonitor};

        let mut stats = TickStatistics::new(TARGET_TPS);
        let mut monitor = TickMonitor::new(ReportPredicate::percentage(100.0), 2);
        let request = parse::parse(&[
            "spark".into(),
            "tps".into(),
            "--thread".into(),
            "main".into(),
        ])
        .expect("command parses");
        assert_eq!(request.sub.as_deref(), Some("tps"));
        assert_eq!(request.flag("thread"), Some("main"));

        // Slow the server down after the baseline is established.
        let mut now: Nanos = 0;
        let mut reports = Vec::new();
        for index in 0..40u64 {
            now += if index > 5 { 200_000_000 } else { 50_000_000 };
            let tick = event(index, now, Some(if index > 5 { 200.0 } else { 50.0 }));
            stats.on_tick(tick);
            if let Some(report) = monitor.on_tick(now) {
                reports.push(report);
            }
        }

        assert!(
            reports
                .iter()
                .any(|report| matches!(report, crate::monitor::tick::Report::Tick { .. }))
        );
        assert!(stats.tps(StatWindow::Min15) < TARGET_TPS as f64);
        let line = format::tps(stats.tps(StatWindow::Sec5), TARGET_TPS);
        assert!(!line.plain().is_empty());
    }
}
