//! `/spark` command surface: grammar, replies and one module per command family.
//!
//! This file is lead-owned and holds the alias table only. Routing lives in
//! [`misc::dispatch`] (owned by W4-B) and is called by the engine, which owns
//! the subsystem handles. Command modules only turn a [`CommandRequest`] into a
//! [`CommandReply`].

pub mod misc;
pub mod parse;

/// Resolve the root name or an alias to the canonical subcommand.
///
/// Aliases mirror spark: `profiler`/`sampler`, `tps`/`cpu`,
/// `health`/`healthreport`, `tickmonitor`/`tickmonitoring`,
/// `activity`/`activitylog`/`log`.
pub fn canonical_subcommand(name: &str) -> Option<&'static str> {
    Some(match name {
        "profiler" | "sampler" => "profiler",
        "tps" | "cpu" => "tps",
        "mspt" | "tickduration" | "tickdurations" => "mspt",
        "health" | "healthreport" => "health",
        "census" | "worldcensus" | "world" => "census",
        "tickmonitor" | "tickmonitoring" => "tickmonitor",
        "activity" | "activitylog" | "log" => "activity",
        "gc" | "gcmonitor" | "gcmonitoring" => "gc",
        "heapsummary" => "heapsummary",
        "heapdump" => "heapdump",
        "ping" => "ping",
        _ => return None,
    })
}

/// The subcommand names listed by `/spark` with no arguments, in spark's order.
pub const USAGE: &str = "Usage: /spark <profiler|tps|mspt|health|census|tickmonitor|ping|gc|heapsummary|heapdump|activity>";
