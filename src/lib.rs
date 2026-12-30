#![forbid(unsafe_code)]

//! `sunrise-spark`: spark-parity performance diagnostics for Rust Minecraft servers.
//!
//! Ported in spirit from [lucko/spark](https://github.com/lucko/spark) (GPLv3).
//! The JVM platform adapters, JFR/async-profiler engines and HPROF heap dump
//! have no Rust equivalent; each one is substituted deliberately or returns an
//! explicit "not supported" error. See `PARITY_AUDIT.md`, `PARITY_LEDGER.toml`
//! and `MASTERPLAN.md` beside this crate.
//!
//! The crate is transport-agnostic: the host server pushes [`TickEvent`]s,
//! pause events, ping samples, census snapshots and command lines in, and
//! renders [`CommandReply`]s out. It never owns a socket, a world or a thread;
//! the host drives sampling and the 1 Hz monitor poll through [`engine`].

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sunrise_plugin_sdk::folia::FoliaTaskId;
use sunrise_plugin_sdk::plugin::{ApiVersion, PluginMeta};

pub mod command;
pub mod config;
pub mod engine;
pub mod error;
pub mod format;
pub mod monitor;
pub mod sampler;
pub mod sdk_plugin;
pub mod stats;
pub mod storage;
pub mod tick;
pub mod world;

pub use error::{Error, Result};

/// First-party Spark descriptor; owns the engine and its periodic tick sampler.
pub struct SparkPlugin {
    meta: PluginMeta,
    service: Arc<sdk_plugin::SparkService>,
    sampler_task: Option<FoliaTaskId>,
    monitor_task: Option<FoliaTaskId>,
}

impl Default for SparkPlugin {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkPlugin {
    pub fn new() -> Self {
        Self {
            meta: PluginMeta::new(sdk_plugin::PLUGIN_NAME, env!("CARGO_PKG_VERSION"))
                .with_api_version(ApiVersion::new(8, 0)),
            service: Arc::new(sdk_plugin::SparkService::new()),
            sampler_task: None,
            monitor_task: None,
        }
    }

    /// Shared engine facade; also reachable through the service registry once enabled.
    pub fn service(&self) -> Arc<sdk_plugin::SparkService> {
        Arc::clone(&self.service)
    }
}

/// Ticks per second a healthy server runs at (spark's `TPS` constant).
pub const TARGET_TPS: u32 = 20;

/// Wall-clock budget of one tick in milliseconds (`1000 / TARGET_TPS`).
pub const TICK_BUDGET_MS: f64 = 1000.0 / TARGET_TPS as f64;

/// Monotonic time in nanoseconds since an arbitrary process-local epoch.
pub type Nanos = u64;

/// A duration or statistic in milliseconds.
pub type Millis = f64;

/// One completed tick, as observed by the host server.
///
/// spark splits this into `TickHook` (the counter) and `TickReporter` (the
/// duration); a server that cannot measure per-tick duration leaves
/// [`TickEvent::duration`] as `None` and duration statistics stay unsupported.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TickEvent {
    /// Monotonic tick counter, starting at 0 when the host process starts.
    pub index: u64,
    /// Monotonic start instant of the tick.
    pub started: Nanos,
    /// Tick duration when the host measures it.
    pub duration: Option<Millis>,
}

/// A named rolling window.
///
/// TPS windows are 5 s / 10 s / 1 min / 5 min / 15 min; duration windows are
/// 10 s / 1 min / 5 min. The enum is shared so commands, health reports and
/// exports agree on labels.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StatWindow {
    Sec5,
    Sec10,
    Min1,
    Min5,
    Min15,
}

impl StatWindow {
    /// The TPS windows, in display order.
    pub const TPS: [Self; 5] = [Self::Sec5, Self::Sec10, Self::Min1, Self::Min5, Self::Min15];

    /// The tick-duration windows, in display order.
    pub const DURATION: [Self; 3] = [Self::Sec10, Self::Min1, Self::Min5];

    /// Window length in seconds.
    pub fn secs(self) -> u64 {
        match self {
            Self::Sec5 => 5,
            Self::Sec10 => 10,
            Self::Min1 => 60,
            Self::Min5 => 300,
            Self::Min15 => 900,
        }
    }

    /// Window length in samples at the target tick rate.
    pub fn samples_at(self, target_tps: u32) -> usize {
        self.secs() as usize * target_tps as usize
    }

    /// Short human label used by `/spark tps` (`5s`, `10s`, `1m`, `5m`, `15m`).
    pub fn label(self) -> &'static str {
        match self {
            Self::Sec5 => "5s",
            Self::Sec10 => "10s",
            Self::Min1 => "1m",
            Self::Min5 => "5m",
            Self::Min15 => "15m",
        }
    }
}

/// min / med / p95 / max / mean snapshot of one window.
///
/// spark's `DoubleAverageInfo`. Percentiles are nearest-rank
/// (`ceil(p * (n - 1))` over the sorted window), never interpolated.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Summary {
    pub mean: f64,
    pub min: f64,
    pub max: f64,
    pub median: f64,
    pub p95: f64,
}

impl Summary {
    /// The value of an empty window: spark returns 0 for every accessor.
    pub const ZERO: Self = Self {
        mean: 0.0,
        min: 0.0,
        max: 0.0,
        median: 0.0,
        p95: 0.0,
    };
}

impl Default for Summary {
    fn default() -> Self {
        Self::ZERO
    }
}

/// What the sampler measures.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SamplerMode {
    /// CPU/wall-time stack sampling.
    Execution,
    /// Allocation sampling. JVM-only upstream; unsupported here.
    Allocation,
    /// Lock-contention sampling. JVM-only upstream; unsupported here.
    Lock,
}

impl SamplerMode {
    /// spark's default interval for the mode: microseconds for execution and
    /// lock, bytes for allocation.
    pub fn default_interval(self) -> f64 {
        match self {
            Self::Execution => 4.0,
            Self::Allocation => 524_287.0,
            Self::Lock => 0.01,
        }
    }

    /// Human name used in command replies (`Profiler`, `Allocation Profiler`, ...).
    pub fn label(self) -> &'static str {
        match self {
            Self::Execution => "Profiler",
            Self::Allocation => "Allocation Profiler",
            Self::Lock => "Lock Profiler",
        }
    }
}

/// Where samples come from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SamplerEngine {
    /// Stacks captured inside the process (SIGPROF + unwind tables).
    InProcess,
    /// Stacks ingested from an external `perf` run.
    External,
}

/// How sampled threads are grouped in the output tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThreadGrouper {
    /// One group per thread name.
    ByName,
    /// One group per pool: a numeric `-N` / `#N` / ` (N)` suffix is stripped.
    ByPool,
    /// Every thread in one group.
    AsOne,
}

/// Which threads are sampled (`spark`'s `ThreadDumper`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ThreadSelector {
    All,
    /// Exact thread names.
    Specific(Vec<String>),
    /// Case-insensitive regular expressions over thread names.
    Regex(Vec<String>),
}

/// Who issued a command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandSender {
    /// Display name (player name or console name).
    pub name: String,
    /// Whether the sender may start/stop a profiler and upload artifacts.
    pub trusted: bool,
}

/// One parsed `/spark` invocation.
///
/// Produced by [`command::parse`]; flags keep their values so modules apply
/// their own defaults (spark's typed getters return `-1` / empty when absent).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandRequest {
    /// Root command name as typed (`spark`).
    pub command: String,
    /// Subcommand, if one was given (`profiler`, `tps`, ...).
    pub sub: Option<String>,
    /// Positional arguments after the subcommand.
    pub positionals: Vec<String>,
    /// Long flags without the leading `--`; repeatable flags keep every value.
    pub flags: BTreeMap<String, Vec<String>>,
    pub sender: CommandSender,
}

impl CommandRequest {
    /// Whether a boolean flag is present (`--lock`).
    pub fn has_flag(&self, name: &str) -> bool {
        self.flags.contains_key(name)
    }

    /// The last value of a value flag, if present.
    pub fn flag(&self, name: &str) -> Option<&str> {
        self.flags
            .get(name)
            .and_then(|v| v.last())
            .map(String::as_str)
    }

    /// A flag that may be repeated (`--thread`).
    pub fn flag_all(&self, name: &str) -> &[String] {
        self.flags.get(name).map(Vec::as_slice).unwrap_or_default()
    }
}

/// Visual tone of a reply line; the host maps it to colours.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Tone {
    Default,
    Good,
    Warn,
    Bad,
    Gold,
    Gray,
}

/// One rendered reply line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplyLine {
    /// Plain text in the default tone.
    Text(String),
    /// Text plus tone.
    Toned(String, Tone),
    /// A sequence of toned segments on one line.
    Segments(Vec<(String, Tone)>),
    /// A blank line.
    Empty,
}

impl ReplyLine {
    pub fn text(s: impl Into<String>) -> Self {
        Self::Text(s.into())
    }

    pub fn toned(s: impl Into<String>, tone: Tone) -> Self {
        Self::Toned(s.into(), tone)
    }

    pub fn segments(segments: Vec<(String, Tone)>) -> Self {
        Self::Segments(segments)
    }

    /// Flatten to plain text (tests, logs, non-colour transports).
    pub fn plain(&self) -> String {
        match self {
            Self::Text(s) | Self::Toned(s, _) => s.clone(),
            Self::Segments(parts) => parts.iter().map(|(s, _)| s.as_str()).collect(),
            Self::Empty => String::new(),
        }
    }
}

impl fmt::Display for ReplyLine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.plain())
    }
}

/// The result of one command.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CommandReply {
    pub lines: Vec<ReplyLine>,
    /// When true the host sends the lines to every permitted player
    /// (spark's `broadcastPrefixed`).
    pub broadcast: bool,
}

impl CommandReply {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(&mut self, line: impl Into<ReplyLine>) -> &mut Self {
        self.lines.push(line.into());
        self
    }

    pub fn line(&mut self, text: impl Into<String>) -> &mut Self {
        self.lines.push(ReplyLine::Text(text.into()));
        self
    }

    pub fn broadcast(mut self) -> Self {
        self.broadcast = true;
        self
    }

    pub fn into_lines(self) -> Vec<String> {
        self.lines.iter().map(ReplyLine::plain).collect()
    }
}

impl From<String> for ReplyLine {
    fn from(value: String) -> Self {
        Self::Text(value)
    }
}

impl From<&str> for ReplyLine {
    fn from(value: &str) -> Self {
        Self::Text(value.to_owned())
    }
}
