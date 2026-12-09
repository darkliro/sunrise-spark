//! Tick monitor: setup baseline, report predicates, threshold alerts.
//!
//! Ports spark's `TickMonitor` and `ReportPredicate`
//! (`monitor/tick/TickMonitor.java`, `ReportPredicate.java`). The JVM derives
//! pauses from GC notifications; here the host publishes a named pause event
//! instead, and the monitor treats it the same way during setup and reporting.

use crate::{Nanos, ReplyLine, Tone};

/// Threshold deciding which slow ticks are reported.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ReportPredicate {
    /// Report ticks whose duration exceeds the baseline by more than `%`.
    PercentageChangeGt(f64),
    /// Report ticks longer than the given duration in milliseconds.
    DurationGt(f64),
}

impl ReportPredicate {
    /// spark's default: more than a 100% increase over the baseline.
    pub fn percentage(threshold: f64) -> Self {
        Self::PercentageChangeGt(threshold)
    }

    /// Report any tick longer than `threshold` milliseconds.
    pub fn duration(threshold: f64) -> Self {
        Self::DurationGt(threshold)
    }

    /// Both predicates short-circuit when the tick is not slower than average.
    pub fn should_report(
        &self,
        duration: f64,
        increase_from_avg: f64,
        percentage_change: f64,
    ) -> bool {
        if increase_from_avg <= 0.0 {
            return false;
        }
        match *self {
            Self::PercentageChangeGt(threshold) => percentage_change > threshold,
            Self::DurationGt(threshold) => duration > threshold,
        }
    }

    /// The line spark prints once the baseline is established.
    pub fn monitoring_start_message(&self) -> String {
        match *self {
            Self::PercentageChangeGt(threshold) => format!(
                "Starting now, any ticks with >{threshold}% increase in duration compared to the average will be reported."
            ),
            Self::DurationGt(threshold) => {
                format!("Starting now, any ticks with duration >{threshold} will be reported.")
            }
        }
    }
}

impl Default for ReportPredicate {
    fn default() -> Self {
        Self::PercentageChangeGt(100.0)
    }
}

/// The phase a [`TickMonitor`] is in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// Waiting for the first tick.
    Uninitialised,
    /// Measuring the baseline tick duration.
    Setup,
    /// Reporting ticks that exceed the threshold.
    Monitoring,
}

/// One thing the monitor wants the host to say.
#[derive(Debug, Clone, PartialEq)]
pub enum Report {
    /// The monitor was armed; the baseline is being measured.
    Started { baseline_ticks: u32 },
    /// The baseline is complete; switch to reporting.
    Baseline {
        max: f64,
        min: f64,
        average: f64,
        predicate: ReportPredicate,
    },
    /// A tick exceeded the predicate.
    Tick {
        tick: u64,
        duration: f64,
        percentage_change: f64,
    },
    /// The host reported a named pause (the GC substitute) during a tick.
    Pause {
        tick: u64,
        cause: String,
        duration_ms: f64,
    },
}

impl Report {
    /// Renders the report as spark-shaped reply lines.
    pub fn lines(&self) -> Vec<ReplyLine> {
        match self {
            Self::Started { baseline_ticks } => vec![ReplyLine::text(format!(
                "Tick monitor started. Before the monitor becomes fully active, the server's \
                 average tick rate will be calculated over a period of {baseline_ticks} ticks \
                 (approx {} seconds).",
                (*baseline_ticks as f64 / 20.0).round()
            ))],
            Self::Baseline {
                max,
                min,
                average,
                predicate,
            } => vec![
                ReplyLine::toned("Analysis is now complete.", Tone::Gold),
                ReplyLine::toned(format!("> Max: {}ms", decimal(*max)), Tone::Gray),
                ReplyLine::toned(format!("> Min: {}ms", decimal(*min)), Tone::Gray),
                ReplyLine::toned(format!("> Average: {}ms", decimal(*average)), Tone::Gray),
                ReplyLine::text(predicate.monitoring_start_message()),
            ],
            Self::Tick {
                tick,
                duration,
                percentage_change,
            } => {
                vec![ReplyLine::segments(vec![
                    ("Tick ".to_owned(), Tone::Gray),
                    (format!("#{tick}"), Tone::Gray),
                    (" lasted ".to_owned(), Tone::Gray),
                    (format!("{} ms. ", decimal(*duration)), Tone::Gold),
                    ("(".to_owned(), Tone::Gray),
                    (format!("{}%", decimal(*percentage_change)), Tone::Gold),
                    (" increase from avg)".to_owned(), Tone::Gray),
                ])]
            }
            Self::Pause {
                tick,
                cause,
                duration_ms,
            } => vec![ReplyLine::segments(vec![
                ("Tick ".to_owned(), Tone::Gray),
                (format!("#{tick}"), Tone::Gray),
                (" included ".to_owned(), Tone::Gray),
                (cause.clone(), Tone::Bad),
                (
                    format!(" lasting {} ms.", decimal(*duration_ms)),
                    Tone::Gray,
                ),
            ])],
        }
    }
}

/// Two-phase tick monitor: baseline in SETUP, alerts in MONITORING.
#[derive(Debug, Clone)]
pub struct TickMonitor {
    predicate: ReportPredicate,
    baseline_ticks: u32,
    phase: Phase,
    /// 0 means "no previous tick"; spark uses the same sentinel.
    last_tick_time: Nanos,
    count: u64,
    sum: f64,
    max: f64,
    min: f64,
    average: f64,
    ticks: u64,
}

impl TickMonitor {
    /// Creates a monitor that measures `baseline_ticks` ticks before reporting.
    pub fn new(predicate: ReportPredicate, baseline_ticks: u32) -> Self {
        Self {
            predicate,
            baseline_ticks,
            phase: Phase::Uninitialised,
            last_tick_time: 0,
            count: 0,
            sum: 0.0,
            max: 0.0,
            min: 0.0,
            average: 0.0,
            ticks: 0,
        }
    }

    /// Feeds one tick's start instant. Returns a report when one is due.
    pub fn on_tick(&mut self, now: Nanos) -> Option<Report> {
        if self.phase == Phase::Uninitialised {
            self.phase = Phase::Setup;
            self.last_tick_time = now;
            return Some(Report::Started {
                baseline_ticks: self.baseline_ticks,
            });
        }

        let last = self.last_tick_time;
        self.last_tick_time = now;
        // The tick spanning a pause is never counted in the baseline.
        if last == 0 || now <= last {
            return None;
        }

        let duration = (now - last) as f64 / 1_000_000.0;
        self.ticks += 1;

        if self.phase == Phase::Setup {
            self.count += 1;
            self.sum += duration;
            if self.count == 1 {
                self.max = duration;
                self.min = duration;
            } else {
                self.max = self.max.max(duration);
                self.min = self.min.min(duration);
            }

            if self.count >= self.baseline_ticks as u64 {
                self.average = self.sum / self.count as f64;
                self.phase = Phase::Monitoring;
                return Some(Report::Baseline {
                    max: self.max,
                    min: self.min,
                    average: self.average,
                    predicate: self.predicate,
                });
            }
            return None;
        }

        let increase = duration - self.average;
        let percentage_change = if self.average > 0.0 {
            (increase * 100.0) / self.average
        } else {
            0.0
        };
        if self
            .predicate
            .should_report(duration, increase, percentage_change)
        {
            return Some(Report::Tick {
                tick: self.ticks,
                duration,
                percentage_change,
            });
        }
        None
    }

    /// Reports a named pause (spark's GC substitute).
    ///
    /// During setup the pause zeroes the last tick time so the affected tick is
    /// not counted in the baseline; during monitoring it is reported against
    /// the current tick.
    pub fn on_pause(&mut self, cause: &str, duration_ms: f64) -> Option<Report> {
        if self.phase == Phase::Setup {
            self.last_tick_time = 0;
            return None;
        }
        if self.phase != Phase::Monitoring {
            return None;
        }
        Some(Report::Pause {
            tick: self.ticks,
            cause: cause.to_owned(),
            duration_ms,
        })
    }

    /// Current phase.
    pub fn phase(&self) -> Phase {
        self.phase
    }

    /// Ticks observed, relative to monitor start (spark's `getCurrentTick`).
    pub fn ticks(&self) -> u64 {
        self.ticks
    }

    /// Baseline average established at the end of setup.
    pub fn average_tick_ms(&self) -> f64 {
        self.average
    }

    /// Ticks counted towards the baseline.
    pub fn baseline_samples(&self) -> u64 {
        self.count
    }
}

/// spark's `DecimalFormat("#.##")`: at most two decimals, no trailing zeros.
fn decimal(value: f64) -> String {
    let rounded = (value * 100.0).round() / 100.0;
    let mut text = format!("{rounded:.2}");
    while text.ends_with('0') {
        text.pop();
    }
    if text.ends_with('.') {
        text.pop();
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: Nanos = 1_000_000;

    #[test]
    fn no_reports_during_setup() {
        let mut monitor = TickMonitor::new(ReportPredicate::default(), 120);
        assert_eq!(
            monitor.on_tick(1_000 * MS),
            Some(Report::Started {
                baseline_ticks: 120
            })
        );
        for tick in 1..120 {
            assert_eq!(monitor.on_tick((1_000 + tick * 50) * MS), None);
        }
        assert_eq!(monitor.phase(), Phase::Setup);
        let report = monitor.on_tick((1_000 + 120 * 50) * MS);
        assert!(matches!(report, Some(Report::Baseline { .. })));
        assert_eq!(monitor.phase(), Phase::Monitoring);
    }

    #[test]
    fn baseline_after_120_ticks() {
        let mut monitor = TickMonitor::new(ReportPredicate::default(), 120);
        monitor.on_tick(1_000 * MS);
        let mut report = None;
        for tick in 1..=120 {
            report = monitor.on_tick((1_000 + tick * 50) * MS);
        }
        let Some(Report::Baseline {
            max, min, average, ..
        }) = report
        else {
            panic!("expected baseline report, got {report:?}");
        };
        assert!((max - 50.0).abs() < 1e-9);
        assert!((min - 50.0).abs() < 1e-9);
        assert!((average - 50.0).abs() < 1e-9);
        assert_eq!(monitor.baseline_samples(), 120);
    }

    #[test]
    fn reset_on_pause_event() {
        let mut monitor = TickMonitor::new(ReportPredicate::default(), 3);
        monitor.on_tick(1_000 * MS);
        assert_eq!(monitor.on_tick(1_050 * MS), None);
        assert_eq!(monitor.on_pause("GC", 250.0), None);
        // The tick spanning the pause is skipped.
        assert_eq!(monitor.on_tick(1_300 * MS), None);
        assert_eq!(monitor.baseline_samples(), 1);
        assert_eq!(monitor.on_tick(1_350 * MS), None);
        let report = monitor.on_tick(1_400 * MS);
        let Some(Report::Baseline { average, .. }) = report else {
            panic!("expected baseline");
        };
        // Only the two 50 ms ticks after the pause count.
        assert!((average - 50.0).abs() < 1e-9);
    }

    #[test]
    fn fast_tick_never_reported() {
        assert!(!ReportPredicate::percentage(100.0).should_report(40.0, -10.0, -20.0));
        assert!(!ReportPredicate::duration(10.0).should_report(40.0, -10.0, -20.0));
    }

    #[test]
    fn percentage_predicate_boundary() {
        let predicate = ReportPredicate::percentage(100.0);
        // Exactly 100% is not "greater than" 100%.
        assert!(!predicate.should_report(100.0, 50.0, 100.0));
        assert!(predicate.should_report(100.01, 50.01, 100.02));
    }

    #[test]
    fn duration_predicate_boundary() {
        let predicate = ReportPredicate::duration(100.0);
        assert!(!predicate.should_report(100.0, 50.0, 100.0));
        assert!(predicate.should_report(100.01, 50.01, 100.0));
    }

    #[test]
    fn report_line_matches_spark_shape() {
        let report = Report::Tick {
            tick: 5,
            duration: 100.5,
            percentage_change: 120.0,
        };
        assert_eq!(
            report.lines()[0].plain(),
            "Tick #5 lasted 100.5 ms. (120% increase from avg)"
        );
    }

    #[test]
    fn tick_number_is_relative_to_monitor_start() {
        let mut monitor = TickMonitor::new(ReportPredicate::duration(60.0), 2);
        monitor.on_tick(5_000 * MS);
        monitor.on_tick(5_050 * MS);
        monitor.on_tick(5_100 * MS); // baseline completes at tick #2
        let report = monitor.on_tick(5_250 * MS);
        let Some(Report::Tick { tick, duration, .. }) = report else {
            panic!("expected tick report");
        };
        assert_eq!(tick, 3);
        assert!((duration - 150.0).abs() < 1e-9);
    }

    #[test]
    fn pause_event_annotates_tick() {
        let mut monitor = TickMonitor::new(ReportPredicate::default(), 1);
        monitor.on_tick(1_000 * MS);
        monitor.on_tick(1_050 * MS); // baseline done
        let report = monitor.on_pause("GC", 42.0).unwrap();
        assert_eq!(
            report.lines()[0].plain(),
            "Tick #1 included GC lasting 42 ms."
        );
    }

    #[test]
    fn decimal_matches_java_shape() {
        assert_eq!(decimal(100.0), "100");
        assert_eq!(decimal(100.5), "100.5");
        assert_eq!(decimal(104.666), "104.67");
    }
}
