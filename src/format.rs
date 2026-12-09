//! spark-shaped statistic formatting: TPS, durations, CPU, ping, units.
//!
//! Ports `StatisticFormatter` and `FormatUtil` in `spark-common/util`. Replies
//! keep colour as [`Tone`] segments so the host decides how to render them;
//! numbers use spark's ASCII formatting, not the host locale.

use crate::{ReplyLine, Summary, Tone};

/// Formats a TPS reading the way `/spark tps` does.
///
/// Above-target readings get a `*` prefix and are capped at the target so the
/// display never exceeds a healthy rate. Two decimals, rounded half away from
/// zero like Java's `Math.round`.
pub fn tps(tps: f64, target_tps: u32) -> ReplyLine {
    let tone = if tps > target_tps as f64 * 0.9 {
        Tone::Good
    } else if tps > target_tps as f64 * 0.8 {
        Tone::Warn
    } else {
        Tone::Bad
    };
    let rounded = round_to(tps, 2);
    let capped = rounded.min(target_tps as f64);
    let prefix = if tps > target_tps as f64 { "*" } else { "" };
    ReplyLine::toned(format!("{prefix}{}", decimal(capped)), tone)
}

/// Formats a duration summary as spark's `min/median/p95/max` coloured line.
pub fn durations(summary: &Summary, ideal_ms: f64) -> ReplyLine {
    let parts = vec![
        (
            one_decimal(summary.min),
            duration_tone(summary.min, ideal_ms),
        ),
        ("/".to_owned(), Tone::Gray),
        (
            one_decimal(summary.median),
            duration_tone(summary.median, ideal_ms),
        ),
        ("/".to_owned(), Tone::Gray),
        (
            one_decimal(summary.p95),
            duration_tone(summary.p95, ideal_ms),
        ),
        ("/".to_owned(), Tone::Gray),
        (
            one_decimal(summary.max),
            duration_tone(summary.max, ideal_ms),
        ),
    ];
    ReplyLine::Segments(parts)
}

/// Formats CPU load (a 0..=1 fraction) as a percentage with spark's bands.
pub fn cpu(load: f64) -> ReplyLine {
    let tone = if load > 0.9 {
        Tone::Bad
    } else if load > 0.65 {
        Tone::Warn
    } else {
        Tone::Good
    };
    ReplyLine::toned(units::percent(load, 1.0), tone)
}

/// Formats a ping RTT in milliseconds, rounded up to a whole millisecond.
pub fn ping(ms: f64) -> ReplyLine {
    let tone = if ms >= 200.0 {
        Tone::Bad
    } else if ms >= 100.0 {
        Tone::Warn
    } else {
        Tone::Good
    };
    ReplyLine::toned(format!("{}", ms.ceil() as i64), tone)
}

fn duration_tone(duration: f64, ideal_ms: f64) -> Tone {
    if duration >= ideal_ms {
        Tone::Bad
    } else if duration >= ideal_ms * 0.8 {
        Tone::Warn
    } else {
        Tone::Good
    }
}

fn round_to(value: f64, places: i32) -> f64 {
    let factor = 10f64.powi(places);
    (value * factor).round() / factor
}

/// Renders a double like Java's `Double.toString` does for the values spark
/// shows: always at least one decimal, trailing zeros trimmed beyond that.
fn decimal(value: f64) -> String {
    let rounded = round_to(value, 2);
    let mut text = format!("{rounded:.2}");
    while text.ends_with('0') && !text.ends_with(".0") {
        text.pop();
    }
    text
}

fn one_decimal(value: f64) -> String {
    format!("{value:.1}")
}

/// Shared unit helpers used by health, heap and command output.
pub mod units {
    /// Binary size units, largest last.
    pub const SIZE_UNITS: [&str; 9] = ["bytes", "KB", "MB", "GB", "TB", "PB", "EB", "ZB", "YB"];

    /// Integer percentage of `value` out of `max` (`FormatUtil.percent`).
    pub fn percent(value: f64, max: f64) -> String {
        let percent = (value * 100.0) / max;
        format!("{}%", percent as i64)
    }

    /// Human-readable binary size (`FormatUtil.formatBytes`).
    pub fn bytes(bytes: i64) -> String {
        if bytes <= 0 {
            return "0 bytes".to_owned();
        }
        let index = ((bytes as f64).ln() / 1024f64.ln()) as usize;
        let index = index.min(SIZE_UNITS.len() - 1);
        format!(
            "{:.1} {}",
            bytes as f64 / 1024f64.powi(index as i32),
            SIZE_UNITS[index]
        )
    }

    /// Human-readable duration in seconds (`FormatUtil.formatSeconds`).
    pub fn seconds(seconds: i64) -> String {
        if seconds <= 0 {
            return "0s".to_owned();
        }
        let minutes = seconds / 60;
        let seconds = seconds % 60;
        let mut out = String::new();
        if minutes != 0 {
            out.push_str(&format!("{minutes}m "));
        }
        if seconds != 0 {
            out.push_str(&format!("{seconds}s "));
        }
        out.trim().to_owned()
    }

    /// Human-readable duration in milliseconds, one decimal.
    pub fn millis(ms: f64) -> String {
        format!("{ms:.1}ms")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn summary(min: f64, median: f64, p95: f64, max: f64) -> Summary {
        Summary {
            min,
            median,
            p95,
            max,
            mean: (min + max) / 2.0,
        }
    }

    #[test]
    fn above_target_prefixed_and_capped() {
        let line = tps(20.5, 20);
        assert_eq!(line.plain(), "*20.0");
        assert_eq!(line, ReplyLine::toned("*20.0", Tone::Good));
    }

    #[test]
    fn tps_two_decimals() {
        assert_eq!(tps(19.987, 20).plain(), "19.99");
        assert_eq!(tps(14.5, 20).plain(), "14.5");
        assert_eq!(tps(20.0, 20).plain(), "20.0");
    }

    #[test]
    fn colour_bands_at_90_and_80_percent() {
        assert_eq!(tps(18.01, 20), ReplyLine::toned("18.01", Tone::Good));
        assert_eq!(tps(18.0, 20), ReplyLine::toned("18.0", Tone::Warn));
        assert_eq!(tps(16.01, 20), ReplyLine::toned("16.01", Tone::Warn));
        assert_eq!(tps(16.0, 20), ReplyLine::toned("16.0", Tone::Bad));
    }

    #[test]
    fn duration_line_shape() {
        let line = durations(&summary(1.0, 2.5, 3.0, 4.0), 50.0);
        assert_eq!(line.plain(), "1.0/2.5/3.0/4.0");
        let ReplyLine::Segments(parts) = line else {
            panic!("expected segments")
        };
        assert_eq!(parts.len(), 7);
        assert_eq!(parts[1], ("/".to_owned(), Tone::Gray));
    }

    #[test]
    fn red_at_budget() {
        let line = durations(&summary(50.0, 50.0, 50.0, 50.0), 50.0);
        let ReplyLine::Segments(parts) = line else {
            panic!("expected segments")
        };
        assert!(
            parts
                .iter()
                .all(|(text, tone)| text == "/" || *tone == Tone::Bad)
        );
    }

    #[test]
    fn yellow_at_80_percent_budget() {
        let line = durations(&summary(40.0, 40.0, 40.0, 40.0), 50.0);
        let ReplyLine::Segments(parts) = line else {
            panic!("expected segments")
        };
        assert!(
            parts
                .iter()
                .all(|(text, tone)| text == "/" || *tone == Tone::Warn)
        );
    }

    #[test]
    fn cpu_bands() {
        assert_eq!(cpu(0.5), ReplyLine::toned("50%", Tone::Good));
        assert_eq!(cpu(0.66), ReplyLine::toned("66%", Tone::Warn));
        assert_eq!(cpu(0.9), ReplyLine::toned("90%", Tone::Warn));
        assert_eq!(cpu(0.95), ReplyLine::toned("95%", Tone::Bad));
    }

    #[test]
    fn ping_rounds_up() {
        assert_eq!(ping(42.1).plain(), "43");
        assert_eq!(ping(42.0).plain(), "42");
    }

    #[test]
    fn ping_bands() {
        // Colour uses the raw RTT; the text is rounded up afterwards.
        assert_eq!(ping(99.9), ReplyLine::toned("100", Tone::Good));
        assert_eq!(ping(100.0), ReplyLine::toned("100", Tone::Warn));
        assert_eq!(ping(199.0), ReplyLine::toned("199", Tone::Warn));
        assert_eq!(ping(200.0), ReplyLine::toned("200", Tone::Bad));
        assert_eq!(ping(10.0), ReplyLine::toned("10", Tone::Good));
    }

    #[test]
    fn bytes_boundaries() {
        assert_eq!(units::bytes(0), "0 bytes");
        assert_eq!(units::bytes(-5), "0 bytes");
        assert_eq!(units::bytes(1023), "1023.0 bytes");
        assert_eq!(units::bytes(1024), "1.0 KB");
        assert_eq!(units::bytes(1536), "1.5 KB");
        assert_eq!(units::bytes(1024 * 1024), "1.0 MB");
        assert_eq!(units::bytes(1024 * 1024 * 3 / 2), "1.5 MB");
    }

    #[test]
    fn seconds_plural() {
        assert_eq!(units::seconds(0), "0s");
        assert_eq!(units::seconds(30), "30s");
        assert_eq!(units::seconds(60), "1m");
        assert_eq!(units::seconds(90), "1m 30s");
        assert_eq!(units::seconds(3600), "60m");
    }

    #[test]
    fn percent_precision() {
        assert_eq!(units::percent(1.0, 2.0), "50%");
        assert_eq!(units::percent(123.0, 1000.0), "12%");
        assert_eq!(units::percent(0.1234, 1.0), "12%");
        assert_eq!(units::millis(12.34), "12.3ms");
    }
}
