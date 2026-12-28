//! `/spark` dispatch: TPS, tick monitor, health and the degrade paths.
//!
//! Ports the routing in spark's `CommandManager` plus the read-only command
//! modules. JVM-only families (`gcmonitor`, `heapsummary`, `heapdump`) answer
//! with an explicit [`crate::Error::Unsupported`] instead of pretending to
//! measure something.

use crate::command::{USAGE, canonical_subcommand};
use crate::engine::SparkEngine;
use crate::monitor::cpu::CPU_WINDOWS;
use crate::monitor::tick::{Report, ReportPredicate};
use crate::sampler::settings::{MIN_TIMEOUT_MS, RECOMMENDED_TIMEOUT_MS, SamplerSettings};
use crate::sdk_plugin::TRUSTED_PERMISSION;
use crate::world::census;
use crate::{
    CommandReply, CommandRequest, Error, ReplyLine, SamplerMode, StatWindow, ThreadGrouper,
    ThreadSelector, Tone, format, format::units,
};

/// Routes one parsed `/spark` request against the engine's subsystems.
pub fn dispatch(engine: &mut SparkEngine, request: &CommandRequest) -> CommandReply {
    let mut reply = CommandReply::new();
    let Some(sub) = request.sub.as_deref() else {
        push_help(&mut reply);
        return reply;
    };
    if sub == "help" {
        push_help(&mut reply);
        return reply;
    }

    match canonical_subcommand(sub) {
        Some("tps") => push_tps(engine, &mut reply),
        Some("mspt") => push_mspt(engine, &mut reply),
        Some("tickmonitor") => push_tickmonitor(engine, request, &mut reply),
        Some("health") => push_health(engine, request, &mut reply),
        Some("census") => push_census(engine, &mut reply),
        Some("gc") => {
            if sub.starts_with("gcmonitor") {
                push_error(&mut reply, Error::Unsupported("GC monitoring"));
            } else {
                reply.push(ReplyLine::toned(
                    "GC monitoring is not applicable on this platform.",
                    Tone::Bad,
                ));
            }
        }
        Some("heapsummary") => push_error(&mut reply, Error::Unsupported("heap summary")),
        Some("heapdump") => push_error(&mut reply, Error::Unsupported("heap dump")),
        Some("ping") => push_ping(engine, request, &mut reply),
        Some("activity") => {
            reply.push(ReplyLine::text("Activity log is empty."));
        }
        Some("profiler") => push_profiler(engine, request, &mut reply),
        Some(_) | None => {
            reply.push(ReplyLine::toned(
                format!("Unknown subcommand '{sub}'."),
                Tone::Bad,
            ));
            push_help(&mut reply);
        }
    }
    reply
}

fn push_tps(engine: &SparkEngine, reply: &mut CommandReply) {
    let stats = engine.stats();
    let target = stats.target_tps();

    reply.push(ReplyLine::text("TPS from last 5s, 10s, 1m, 5m, 15m:"));
    let mut segments = vec![(" ".to_owned(), Tone::Default)];
    for (index, window) in StatWindow::TPS.into_iter().enumerate() {
        if index > 0 {
            segments.push((", ".to_owned(), Tone::Gray));
        }
        append_line(&mut segments, format::tps(stats.tps(window), target));
    }
    reply.push(ReplyLine::Segments(segments));
    reply.push(ReplyLine::Empty);

    if stats.duration_supported() {
        reply.push(ReplyLine::text(
            "Tick durations (min/med/95%ile/max ms) from last 10s, 1m:",
        ));
        let mut segments = vec![(" ".to_owned(), Tone::Default)];
        if let Some(summary) = stats.duration(StatWindow::Sec10) {
            append_line(
                &mut segments,
                format::durations(&summary, stats.ideal_tick_ms()),
            );
        }
        segments.push((";  ".to_owned(), Tone::Gray));
        if let Some(summary) = stats.duration(StatWindow::Min1) {
            append_line(
                &mut segments,
                format::durations(&summary, stats.ideal_tick_ms()),
            );
        }
        reply.push(ReplyLine::Segments(segments));
        reply.push(ReplyLine::Empty);
    }

    if let Some(host) = engine.host_telemetry().tick_stats.as_ref() {
        push_host_tick_line(reply, host, stats.target_tps());
    }

    reply.push(ReplyLine::text("CPU usage from last 10s, 1m, 15m:"));
    push_cpu_line(reply, "system", |window| {
        engine.cpu().system_average(window)
    });
    push_cpu_line(reply, "process", |window| {
        engine.cpu().process_average(window)
    });
}

fn host_tps(stats: &sunrise_plugin_sdk::server_metrics::TickStats) -> f64 {
    if stats.average_nanos == 0 {
        0.0
    } else {
        1_000_000_000.0 / stats.average_nanos as f64
    }
}

fn millis_from_nanos(nanos: u64) -> f64 {
    nanos as f64 / 1_000_000.0
}

fn push_host_tick_line(
    reply: &mut CommandReply,
    stats: &sunrise_plugin_sdk::server_metrics::TickStats,
    target_tps: u32,
) {
    let tps = format::tps(host_tps(stats), target_tps).plain();
    reply.push(ReplyLine::text(format!(
        "Host tick stats ({} samples): {} TPS avg, {:.1} mspt avg (min {:.1}, p50 {:.1}, p95 {:.1}, p99 {:.1}, max {:.1} ms)",
        stats.sample_count,
        tps,
        millis_from_nanos(stats.average_nanos),
        millis_from_nanos(stats.min_nanos),
        millis_from_nanos(stats.p50_nanos),
        millis_from_nanos(stats.p95_nanos),
        millis_from_nanos(stats.p99_nanos),
        millis_from_nanos(stats.max_nanos),
    )));
}

fn push_mspt(engine: &SparkEngine, reply: &mut CommandReply) {
    if let Some(host) = engine.host_telemetry().tick_stats.as_ref() {
        reply.push(ReplyLine::text(format!(
            "MSPT from host tick stats ({} samples):",
            host.sample_count
        )));
        reply.push(ReplyLine::text(format!(
            "  avg {:.1} ms | min {:.1} ms | p50 {:.1} ms | p95 {:.1} ms | p99 {:.1} ms | max {:.1} ms",
            millis_from_nanos(host.average_nanos),
            millis_from_nanos(host.min_nanos),
            millis_from_nanos(host.p50_nanos),
            millis_from_nanos(host.p95_nanos),
            millis_from_nanos(host.p99_nanos),
            millis_from_nanos(host.max_nanos),
        )));
    } else {
        let stats = engine.stats();
        if stats.duration_supported() {
            reply.push(ReplyLine::text(
                "Tick durations (min/med/95%ile/max ms) from last 10s, 1m, 5m:",
            ));
            for window in StatWindow::DURATION {
                if let Some(summary) = stats.duration(window) {
                    let mut segments = vec![(format!(" {}: ", window.label()), Tone::Gray)];
                    append_line(
                        &mut segments,
                        format::durations(&summary, stats.ideal_tick_ms()),
                    );
                    reply.push(ReplyLine::Segments(segments));
                }
            }
        } else {
            reply.push(ReplyLine::text(
                "Tick duration data is not available on this platform.",
            ));
        }
    }

    let recent = &engine.host_telemetry().recent_ticks;
    if !recent.is_empty() {
        let samples: Vec<String> = recent
            .iter()
            .take(5)
            .map(|sample| {
                format!(
                    "#{} {:.1}ms",
                    sample.tick,
                    millis_from_nanos(sample.duration_nanos)
                )
            })
            .collect();
        reply.push(ReplyLine::text(format!(
            "Recent tick samples (newest first): {}",
            samples.join(", ")
        )));
    }
}

fn push_census(engine: &SparkEngine, reply: &mut CommandReply) {
    let host = engine.host_telemetry();
    let totals = census::totals(&host.census);
    if totals.worlds == 0 && host.memory.is_none() {
        reply.push(ReplyLine::text(
            "Census data is not available on this platform.",
        ));
        return;
    }

    if totals.worlds > 0 {
        reply.push(ReplyLine::text(format!(
            "World Census ({} world(s)):",
            totals.worlds
        )));
        for hotspot in census::rank_hotspots(&host.census, usize::MAX) {
            reply.push(ReplyLine::text(format!(
                "  {}: {} chunks ({} ticket), {} entities, {} block entities ({:.2} entities/chunk)",
                hotspot.world.as_str(),
                hotspot.census.loaded_chunks,
                hotspot.census.ticket_chunks,
                hotspot.census.entity_count,
                hotspot.census.block_entity_count,
                hotspot.entities_per_chunk,
            )));
        }
        reply.push(ReplyLine::text(format!(
            "Total: {} chunks, {} entities, {} block entities ({:.2} entities/chunk)",
            totals.loaded_chunks,
            totals.entities,
            totals.block_entities,
            totals.entities_per_chunk(),
        )));
        let hotspots: Vec<String> = census::rank_hotspots(&host.census, 3)
            .into_iter()
            .map(|hotspot| {
                format!(
                    "{} ({} entities, {:.2}/chunk)",
                    hotspot.world.as_str(),
                    hotspot.census.entity_count,
                    hotspot.entities_per_chunk
                )
            })
            .collect();
        if !hotspots.is_empty() {
            reply.push(ReplyLine::text(format!(
                "Hotspots: {}",
                hotspots.join("; ")
            )));
        }
    }

    if let Some(memory) = host.memory.as_ref() {
        reply.push(ReplyLine::text(format!(
            "Memory: {} used, {} committed, {} max (GC {} / {} ms)",
            units::bytes(memory.heap_used_bytes as i64),
            units::bytes(memory.heap_committed_bytes as i64),
            units::bytes(memory.heap_max_bytes as i64),
            memory.gc_count,
            memory.gc_time_millis,
        )));
    }
}

fn push_cpu_line(reply: &mut CommandReply, label: &str, average: impl Fn(StatWindow) -> f64) {
    let mut segments = vec![(" ".to_owned(), Tone::Default)];
    for (index, window) in CPU_WINDOWS.into_iter().enumerate() {
        if index > 0 {
            segments.push((", ".to_owned(), Tone::Gray));
        }
        append_line(&mut segments, format::cpu(average(window)));
    }
    segments.push((format!("  ({label})"), Tone::Gray));
    reply.push(ReplyLine::Segments(segments));
}

fn push_tickmonitor(engine: &mut SparkEngine, request: &CommandRequest, reply: &mut CommandReply) {
    if !request.sender.trusted {
        push_error(
            reply,
            Error::Message(format!(
                "You do not have permission to use the tick monitor (requires {TRUSTED_PERMISSION})."
            )),
        );
        return;
    }
    if engine.tick_monitor_active() {
        engine.disable_tick_monitor();
        reply.broadcast = true;
        reply.push(ReplyLine::toned("Tick monitor disabled.", Tone::Gold));
        return;
    }

    let predicate = if let Some(raw) = request.flag("threshold") {
        match raw.parse::<f64>() {
            Ok(threshold) => ReportPredicate::percentage(threshold),
            Err(_) => {
                push_error(
                    reply,
                    Error::InvalidArgument(format!("invalid threshold '{raw}'")),
                );
                return;
            }
        }
    } else if let Some(raw) = request.flag("threshold-tick") {
        match raw.parse::<f64>() {
            Ok(threshold) => ReportPredicate::duration(threshold),
            Err(_) => {
                push_error(
                    reply,
                    Error::InvalidArgument(format!("invalid threshold-tick '{raw}'")),
                );
                return;
            }
        }
    } else {
        ReportPredicate::default()
    };

    engine.enable_tick_monitor(predicate);
    engine.suppress_tick_monitor_started_report();
    let started = Report::Started {
        baseline_ticks: engine.config().tick_monitor_baseline_ticks,
    };
    for line in started.lines() {
        reply.push(line);
    }
}

fn push_profiler(engine: &mut SparkEngine, request: &CommandRequest, reply: &mut CommandReply) {
    let argument = request.positionals.first().map(String::as_str);
    let action = if request.has_flag("info") {
        Some("info")
    } else if request.has_flag("cancel") {
        Some("cancel")
    } else if request.has_flag("stop") || request.has_flag("upload") {
        Some("stop")
    } else if request.has_flag("start") {
        Some("start")
    } else {
        argument
    };

    let mutates_profiler = matches!(action, Some("start" | "stop" | "upload" | "cancel"))
        || (action.is_none() && !request.flags.is_empty());
    if mutates_profiler && !request.sender.trusted {
        push_error(
            reply,
            Error::Message(format!(
                "You do not have permission to use the profiler (requires {TRUSTED_PERMISSION})."
            )),
        );
        return;
    }

    match action {
        Some("info") => push_profiler_info(engine, reply),
        Some("start") => push_profiler_start(engine, request, reply),
        Some("stop") | Some("upload") => push_profiler_stop(engine, reply),
        Some("cancel") => push_profiler_cancel(engine, reply),
        Some("open") => push_error(reply, Error::Unsupported("live profiler viewer")),
        Some("trust-viewer") => push_error(reply, Error::Unsupported("viewer trust")),
        None if request.flags.is_empty() => push_profiler_info(engine, reply),
        None => push_profiler_start(engine, request, reply),
        Some(other) => push_error(
            reply,
            Error::InvalidArgument(format!("unknown profiler subcommand '{other}'")),
        ),
    }
}

fn push_profiler_start(
    engine: &mut SparkEngine,
    request: &CommandRequest,
    reply: &mut CommandReply,
) {
    if let Some(info) = engine.profiler_info()
        && !info.background
    {
        push_profiler_info(engine, reply);
        return;
    }

    let allocation = request.has_flag("alloc");
    let lock = request.has_flag("lock");
    if allocation && lock {
        reply.push(ReplyLine::toned(
            "The --alloc and --lock flags cannot be used together. Please choose one profiling mode.",
            Tone::Bad,
        ));
        return;
    }
    let mode = if allocation {
        SamplerMode::Allocation
    } else if lock {
        SamplerMode::Lock
    } else {
        SamplerMode::Execution
    };

    let mut settings = match SamplerSettings::for_mode(mode) {
        Ok(settings) => settings,
        Err(error) => {
            push_error(reply, error);
            return;
        }
    };

    match crate::command::parse::double_flag(request, "timeout") {
        Ok(Some(seconds)) if seconds <= MIN_TIMEOUT_MS as f64 / 1000.0 => {
            reply.push(ReplyLine::toned(
                "The specified timeout is not long enough for accurate results to be formed. Please choose a value greater than 10.",
                Tone::Bad,
            ));
            return;
        }
        Ok(Some(seconds)) => {
            if seconds < RECOMMENDED_TIMEOUT_MS as f64 / 1000.0 {
                reply.push(ReplyLine::toned(
                    "The accuracy of the output will significantly improve when the profiler is able to run for longer periods. Consider setting a timeout value over 30 seconds.",
                    Tone::Default,
                ));
            }
            settings.auto_end_ms = Some((seconds * 1000.0).round() as u64);
        }
        Ok(None) => {}
        Err(error) => {
            push_error(reply, error);
            return;
        }
    }

    match crate::command::parse::double_flag(request, "interval") {
        Ok(Some(interval)) if interval > 0.0 => settings.interval_ms = interval,
        Ok(Some(_)) | Ok(None) => {}
        Err(error) => {
            push_error(reply, error);
            return;
        }
    }

    if request.has_flag("only-ticks-over") {
        match crate::command::parse::double_flag(request, "only-ticks-over") {
            Ok(Some(threshold)) if threshold > 0.0 => {
                settings.ticks_over_ms = Some(threshold);
            }
            Ok(_) => {
                push_error(
                    reply,
                    Error::InvalidArgument("only-ticks-over must be greater than zero".to_owned()),
                );
                return;
            }
            Err(error) => {
                push_error(reply, error);
                return;
            }
        }
    }

    let threads = request.flag_all("thread");
    if !threads.is_empty() {
        settings.selector = if threads.iter().any(|thread| thread == "*") {
            ThreadSelector::All
        } else if request.has_flag("regex") {
            ThreadSelector::Regex(threads.to_vec())
        } else {
            ThreadSelector::Specific(threads.to_vec())
        };
    }
    settings.grouper = if request.has_flag("combine-all") {
        ThreadGrouper::AsOne
    } else if request.has_flag("not-combined") {
        ThreadGrouper::ByName
    } else {
        ThreadGrouper::ByPool
    };
    settings.ignore_sleeping = request.has_flag("ignore-sleeping");
    settings.comment = request.flag("comment").map(str::to_owned);

    if let Err(error) = settings.validate() {
        push_error(reply, error);
        return;
    }

    match engine.start_profiler(settings) {
        Ok(()) => {}
        Err(Error::SamplerBusy) => {
            push_profiler_info(engine, reply);
            return;
        }
        Err(error) => {
            push_error(reply, error);
            return;
        }
    }

    reply.broadcast = true;
    reply.push(ReplyLine::text("Starting a new profiler, please wait..."));
    reply.push(ReplyLine::toned(
        "Profiler is now running! (in-process)",
        Tone::Gold,
    ));
    match engine.profiler_info().and_then(|info| info.auto_end_at_ms) {
        Some(_) => {
            reply.push(ReplyLine::text(
                "The profiler will stop automatically and keep its results for export.",
            ));
        }
        None => {
            reply.push(ReplyLine::text(
                "It will run in the background until it is stopped by an admin.",
            ));
            reply.push(ReplyLine::text(
                "To stop the profiler and export the results, run: /spark profiler stop",
            ));
        }
    }
}

fn push_profiler_stop(engine: &mut SparkEngine, reply: &mut CommandReply) {
    match engine.stop_profiler() {
        Ok(result) => {
            reply.broadcast = true;
            reply.push(ReplyLine::toned("Profiler stopped.", Tone::Gold));
            reply.push(ReplyLine::text(format!(
                "Profiled {} samples across {} window(s).",
                result.samples,
                result.windows.len()
            )));
            reply.push(ReplyLine::text(
                "Results are available for export as folded stacks or flame-graph JSON.",
            ));
        }
        Err(Error::NoSampler) => {
            reply.push(ReplyLine::text("There isn't an active profiler running."));
        }
        Err(error) => push_error(reply, error),
    }
}

fn push_profiler_cancel(engine: &mut SparkEngine, reply: &mut CommandReply) {
    match engine.cancel_profiler() {
        Ok(()) => {
            reply.broadcast = true;
            reply.push(ReplyLine::toned("Profiler has been cancelled.", Tone::Gold));
        }
        Err(Error::NoSampler) => {
            reply.push(ReplyLine::text("There isn't an active profiler running."));
        }
        Err(error) => push_error(reply, error),
    }
}

fn push_profiler_info(engine: &SparkEngine, reply: &mut CommandReply) {
    let Some(info) = engine.profiler_info() else {
        reply.push(ReplyLine::text("The profiler isn't running!"));
        reply.push(ReplyLine::text("To start a new one, run:"));
        reply.push(ReplyLine::text("/spark profiler start"));
        return;
    };

    reply.push(ReplyLine::toned("Profiler is already running!", Tone::Gold));
    let elapsed = seconds(info.elapsed_ms);
    if info.background {
        reply.push(ReplyLine::text(format!(
            "It was started automatically and has been running in the background for {elapsed} seconds."
        )));
    } else {
        reply.push(ReplyLine::text(format!(
            "So far, it has profiled for {elapsed} seconds."
        )));
    }
    reply.push(ReplyLine::text(format!(
        "Collected {} samples across {} thread group(s).",
        info.samples, info.thread_groups
    )));

    match info.auto_end_at_ms {
        Some(end) => {
            let remaining = seconds((end - info.started_ms - info.elapsed_ms).max(0.0));
            reply.push(ReplyLine::text(format!(
                "It is due to complete automatically in {remaining} seconds."
            )));
        }
        None => {
            reply.push(ReplyLine::text(
                "To stop the profiler and export the results, run: /spark profiler stop",
            ));
        }
    }
    reply.push(ReplyLine::text(
        "To cancel the profiler without exporting the results, run: /spark profiler cancel",
    ));
}

fn seconds(millis: f64) -> u64 {
    (millis / 1000.0).max(0.0) as u64
}

fn push_ping(engine: &SparkEngine, request: &CommandRequest, reply: &mut CommandReply) {
    let monitor = engine.ping();
    let players = request.flag_all("player");
    if players.is_empty() {
        match monitor.average() {
            Some(average) => {
                reply.push(ReplyLine::text(format!(
                    "Average ping (15m): {} ms",
                    format::ping(average).plain()
                )));
                for (name, average) in monitor.averages() {
                    reply.push(ReplyLine::text(format!(
                        "  {name}: {} ms",
                        format::ping(average).plain()
                    )));
                }
            }
            None => {
                reply.push(ReplyLine::text(
                    "Ping data is not available on this platform.",
                ));
            }
        }
        return;
    }
    for player in players {
        match monitor.player_average(player) {
            Some(average) => {
                let name = monitor.player_name(player).unwrap_or(player);
                reply.push(ReplyLine::text(format!(
                    "Ping for {name}: {} ms",
                    format::ping(average).plain()
                )));
            }
            None => {
                reply.push(ReplyLine::text(format!(
                    "Ping data is not available for '{player}'."
                )));
            }
        }
    }
}

fn push_health(engine: &SparkEngine, request: &CommandRequest, reply: &mut CommandReply) {
    // Bare `health` renders the report locally; this crate owns no upload transport.
    match request.positionals.first().map(String::as_str) {
        None | Some("show") => push_health_report(engine, request, reply),
        Some("upload") => push_error(reply, Error::Unsupported("health upload")),
        Some("dashboard") => push_error(reply, Error::Unsupported("health live dashboard")),
        Some(other) => push_error(
            reply,
            Error::InvalidArgument(format!("unknown health subcommand '{other}'")),
        ),
    }
}

fn push_health_report(engine: &SparkEngine, request: &CommandRequest, reply: &mut CommandReply) {
    let stats = engine.stats();
    reply.push(ReplyLine::toned("Server Health Report", Tone::Gold));
    reply.push(ReplyLine::text(format!(
        "TPS (5s): {}",
        format::tps(stats.tps(StatWindow::Sec5), stats.target_tps()).plain()
    )));
    let host = engine.host_telemetry();
    if let Some(host_stats) = &host.tick_stats {
        push_host_tick_line(reply, host_stats, stats.target_tps());
    }

    match engine.memory().latest() {
        Some(memory) => {
            reply.push(ReplyLine::text(format!(
                "Memory: {} used of {} (RSS {})",
                units::bytes(memory.used_physical as i64),
                units::bytes(memory.total_physical as i64),
                units::bytes(memory.rss as i64)
            )));
            if request.has_flag("memory") {
                reply.push(ReplyLine::text(format!(
                    "Swap: {} used of {}",
                    units::bytes(memory.used_swap as i64),
                    units::bytes(memory.total_swap as i64)
                )));
                reply.push(ReplyLine::text(format!(
                    "Virtual: {}",
                    units::bytes(memory.virtual_size as i64)
                )));
            }
        }
        None => {
            reply.push(ReplyLine::text("Memory: unavailable"));
        }
    }

    if !host.census.worlds.is_empty() {
        let totals = census::totals(&host.census);
        reply.push(ReplyLine::text(format!(
            "Census: {} chunks, {} entities across {} world(s)",
            totals.loaded_chunks, totals.entities, totals.worlds
        )));
    }

    if request.has_flag("network") {
        let network = engine.net().averages();
        if network.is_empty() {
            reply.push(ReplyLine::text("Network: unavailable"));
        } else {
            for (name, rates) in network {
                reply.push(ReplyLine::text(format!(
                    "Network {name}: {}/s in, {}/s out",
                    units::bytes(rates.rx_bytes_per_sec as i64),
                    units::bytes(rates.tx_bytes_per_sec as i64)
                )));
            }
        }
    }

    match engine.disk().latest() {
        Some(disk) => {
            reply.push(ReplyLine::text(format!(
                "Disk: {} used of {}",
                units::bytes(disk.used as i64),
                units::bytes(disk.total as i64)
            )));
        }
        None => {
            reply.push(ReplyLine::text("Disk: unavailable"));
        }
    }
}

fn push_help(reply: &mut CommandReply) {
    reply.push(ReplyLine::text(USAGE));
    reply.push(ReplyLine::text(
        "  profiler       Start, stop, inspect or cancel stack sampling",
    ));
    reply.push(ReplyLine::text(
        "  tps            View TPS, tick durations and CPU usage",
    ));
    reply.push(ReplyLine::text(
        "  mspt           View tick duration percentiles from host metrics",
    ));
    reply.push(ReplyLine::text(
        "  census         View world chunks, entities and hotspots",
    ));
    reply.push(ReplyLine::text(
        "  tickmonitor    Toggle slow-tick reporting",
    ));
    reply.push(ReplyLine::text(
        "  health         Show the server health report (show|upload)",
    ));
    reply.push(ReplyLine::text("  ping           Player ping statistics"));
    reply.push(ReplyLine::text("  activity       Show the activity log"));
    reply.push(ReplyLine::text("  help           Show this help"));
}

fn push_error(reply: &mut CommandReply, error: Error) {
    reply.push(ReplyLine::toned(error.to_string(), Tone::Bad));
}

fn append_line(segments: &mut Vec<(String, Tone)>, line: ReplyLine) {
    match line {
        ReplyLine::Text(text) => segments.push((text, Tone::Default)),
        ReplyLine::Toned(text, tone) => segments.push((text, tone)),
        ReplyLine::Segments(parts) => segments.extend(parts),
        ReplyLine::Empty => {}
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::command::parse;
    use crate::monitor::memory::{MemoryInfo, ProcessMemory};
    use crate::monitor::net::NetworkCounters;
    use crate::sampler::source::ReplaySource;
    use crate::sampler::trie::Frame;
    use crate::{CommandRequest, CommandSender, TickEvent};

    fn build(args: &[&str], trusted: bool) -> CommandRequest {
        let mut input = vec!["spark".to_owned()];
        input.extend(args.iter().map(|arg| (*arg).to_owned()));
        parse::parse_with_sender(
            &input,
            CommandSender {
                name: "console".to_owned(),
                trusted,
            },
        )
        .unwrap()
    }

    fn request(args: &[&str]) -> CommandRequest {
        build(args, true)
    }

    fn untrusted_request(args: &[&str]) -> CommandRequest {
        build(args, false)
    }

    fn engine() -> SparkEngine {
        let mut engine = SparkEngine::new();
        for index in 0..=200 {
            engine.on_tick(TickEvent {
                index,
                started: index * 50_000_000,
                duration: Some(50.0),
            });
        }
        engine
    }

    fn engine_with_source() -> SparkEngine {
        let mut engine = engine();
        engine.install_stack_source(Box::new(ReplaySource::from_stacks(vec![vec![Frame::new(
            "app", "run",
        )]])));
        engine
    }

    fn polled_engine() -> SparkEngine {
        let mut engine = engine();
        let info = MemoryInfo {
            total_physical: 16_324_548 * 1024,
            available_physical: 8_000_000 * 1024,
            total_swap: 2_000_000 * 1024,
            free_swap: 1_500_000 * 1024,
        };
        let process = ProcessMemory {
            rss: 512_000 * 1024,
            virtual_size: 2_048_000 * 1024,
        };
        engine.memory_mut().observe(0, info, process);

        let counters = |rx: u64| {
            BTreeMap::from([(
                "eth0".to_owned(),
                NetworkCounters {
                    rx_bytes: rx,
                    tx_bytes: rx,
                    ..NetworkCounters::default()
                },
            )])
        };
        engine.net_mut().observe(0, counters(1_000));
        engine.net_mut().observe(1_000_000_000, counters(2_000));
        engine.disk_mut().poll().unwrap();
        engine
    }

    fn text(reply: CommandReply) -> String {
        reply.into_lines().join("\n")
    }

    #[test]
    fn output_has_five_tps_values() {
        let mut engine = engine();
        let reply = engine.dispatch(&request(&["tps"]));
        let lines = reply.into_lines();
        assert_eq!(lines[0], "TPS from last 5s, 10s, 1m, 5m, 15m:");
        assert_eq!(lines[1].matches("20.0").count(), 5, "{}", lines[1]);
    }

    #[test]
    fn cpu_section_present() {
        let mut engine = engine();
        let output = text(engine.dispatch(&request(&["cpu"])));
        assert!(output.contains("CPU usage from last 10s, 1m, 15m:"));
        assert!(output.contains("(system)"));
        assert!(output.contains("(process)"));
    }

    #[test]
    fn second_invocation_disables() {
        let mut engine = engine();
        engine.dispatch(&request(&["tickmonitor"]));
        assert!(engine.tick_monitor_active());
        let reply = engine.dispatch(&request(&["tickmonitor"]));
        assert!(!engine.tick_monitor_active());
        assert!(reply.broadcast);
        assert_eq!(reply.into_lines()[0], "Tick monitor disabled.");
    }

    #[test]
    fn enabling_replies_immediately_and_does_not_repeat_on_tick() {
        let mut engine = engine();
        let reply = engine.dispatch(&request(&["tickmonitor", "--threshold-tick", "80"]));
        let output = reply.into_lines().join("\n");
        assert!(output.contains("Tick monitor started."), "{output}");
        let reports = engine.on_tick(TickEvent {
            index: 201,
            started: 201 * 50_000_000,
            duration: Some(50.0),
        });
        assert!(reports.is_empty(), "{reports:?}");
    }

    #[test]
    fn untrusted_sender_cannot_control_tickmonitor_or_profiler() {
        let mut engine = engine_with_source();
        engine.dispatch(&request(&["tickmonitor"]));
        assert!(engine.tick_monitor_active());

        for args in [
            &["tickmonitor"][..],
            &["profiler", "start"][..],
            &["profiler", "stop"][..],
            &["profiler", "cancel"][..],
        ] {
            let output = text(engine.dispatch(&untrusted_request(args)));
            assert!(
                output.contains("do not have permission"),
                "{args:?}: {output}"
            );
            assert!(output.contains(TRUSTED_PERMISSION), "{args:?}: {output}");
        }
        assert!(engine.tick_monitor_active());
        assert!(engine.profiler_info().is_none());

        let info = text(engine.dispatch(&untrusted_request(&["profiler"])));
        assert!(info.contains("The profiler isn't running!"), "{info}");
    }

    #[test]
    fn threshold_flag_selects_predicate() {
        let mut engine = engine();
        engine.dispatch(&request(&["tickmonitor", "--threshold-tick", "80"]));
        assert_eq!(
            engine.tick_monitor_predicate(),
            Some(ReportPredicate::duration(80.0))
        );
        engine.disable_tick_monitor();

        engine.dispatch(&request(&["tickmonitor", "--threshold", "50"]));
        assert_eq!(
            engine.tick_monitor_predicate(),
            Some(ReportPredicate::percentage(50.0))
        );
    }

    #[test]
    fn invalid_thresholds_error() {
        let mut engine = engine();
        let output = text(engine.dispatch(&request(&["tickmonitor", "--threshold", "abc"])));
        assert!(output.contains("invalid threshold 'abc'"));
        assert!(!engine.tick_monitor_active());

        let output = text(engine.dispatch(&request(&["tickmonitor", "--threshold-tick", "nope"])));
        assert!(output.contains("invalid threshold-tick 'nope'"));
        assert!(!engine.tick_monitor_active());
    }

    #[test]
    fn gc_prints_not_applicable() {
        let mut engine = engine();
        let output = text(engine.dispatch(&request(&["gc"])));
        assert!(output.contains("not applicable"));
    }

    #[test]
    fn gcmonitor_errors() {
        let mut engine = engine();
        let output = text(engine.dispatch(&request(&["gcmonitor"])));
        assert!(output.contains("not supported on this platform: GC monitoring"));
    }

    #[test]
    fn heapdump_errors() {
        let mut engine = engine();
        let output = text(engine.dispatch(&request(&["heapdump"])));
        assert!(output.contains("not supported on this platform"));
        assert!(output.contains("heap dump"));
    }

    #[test]
    fn heapsummary_errors() {
        let mut engine = engine();
        let output = text(engine.dispatch(&request(&["heapsummary"])));
        assert!(output.contains("not supported on this platform: heap summary"));
    }

    #[test]
    fn profiler_start_requires_source() {
        let mut engine = engine();
        let output = text(engine.dispatch(&request(&["profiler", "start"])));
        assert!(
            output.contains("not supported on this platform: stack sampling source"),
            "{output}"
        );
    }

    #[test]
    fn profiler_info_when_idle() {
        let mut engine = engine();
        let output = text(engine.dispatch(&request(&["profiler"])));
        assert!(output.contains("The profiler isn't running!"));
        assert!(output.contains("/spark profiler start"));
    }

    #[test]
    fn profiler_start_stop_cycle() {
        let mut engine = engine_with_source();
        let output = text(engine.dispatch(&request(&["profiler", "start"])));
        assert!(output.contains("Profiler is now running!"), "{output}");
        assert!(engine.profiler_info().is_some());

        let output = text(engine.dispatch(&request(&["profiler", "info"])));
        assert!(output.contains("Profiler is already running!"), "{output}");

        engine.poll_profiler(0, Some(50.0)).unwrap();
        let output = text(engine.dispatch(&request(&["profiler", "stop"])));
        assert!(output.contains("Profiler stopped."), "{output}");
        assert!(output.contains("Profiled 1 samples"), "{output}");
        assert_eq!(engine.sample_tree().len(), 1);
        assert!(engine.profiler_info().is_none());
    }

    #[test]
    fn profiler_busy_shows_info() {
        let mut engine = engine_with_source();
        engine.dispatch(&request(&["profiler", "start"]));
        let output = text(engine.dispatch(&request(&["profiler", "start"])));
        assert!(output.contains("Profiler is already running!"), "{output}");
    }

    #[test]
    fn profiler_cancel_stops_without_export() {
        let mut engine = engine_with_source();
        engine.dispatch(&request(&["profiler", "start"]));
        engine.poll_profiler(0, Some(50.0)).unwrap();
        let output = text(engine.dispatch(&request(&["profiler", "cancel"])));
        assert!(output.contains("Profiler has been cancelled."), "{output}");
        assert!(engine.profiler_info().is_none());
        assert!(engine.sample_tree().is_empty());

        let output = text(engine.dispatch(&request(&["profiler", "cancel"])));
        assert!(output.contains("There isn't an active profiler running."));
    }

    #[test]
    fn profiler_jvm_modes_are_unsupported() {
        let mut engine = engine_with_source();
        let output = text(engine.dispatch(&request(&["profiler", "start", "--alloc"])));
        assert!(
            output.contains("not supported on this platform: allocation profiling"),
            "{output}"
        );
        let output = text(engine.dispatch(&request(&["profiler", "start", "--lock"])));
        assert!(
            output.contains("not supported on this platform: lock profiling"),
            "{output}"
        );
        let output = text(engine.dispatch(&request(&["profiler", "start", "--alloc", "--lock"])));
        assert!(output.contains("cannot be used together"), "{output}");
        assert!(engine.profiler_info().is_none());
    }

    #[test]
    fn profiler_timeout_must_be_long_enough() {
        let mut engine = engine_with_source();
        let output = text(engine.dispatch(&request(&["profiler", "start", "--timeout", "5"])));
        assert!(output.contains("not long enough"), "{output}");
        assert!(engine.profiler_info().is_none());
    }

    #[test]
    fn profiler_rejects_invalid_interval() {
        let mut engine = engine_with_source();
        let output = text(engine.dispatch(&request(&["profiler", "start", "--interval", "abc"])));
        assert!(
            output.contains("invalid number for '--interval'"),
            "{output}"
        );
        assert!(engine.profiler_info().is_none());
    }

    #[test]
    fn profiler_unknown_action_errors() {
        let mut engine = engine_with_source();
        let output = text(engine.dispatch(&request(&["profiler", "bogus"])));
        assert!(output.contains("unknown profiler subcommand 'bogus'"));
    }

    #[test]
    fn profiler_open_is_unsupported() {
        let mut engine = engine_with_source();
        let output = text(engine.dispatch(&request(&["profiler", "open"])));
        assert!(output.contains("live profiler viewer"), "{output}");
    }

    #[test]
    fn health_report_lists_subsystems() {
        let mut engine = polled_engine();
        let output = text(engine.dispatch(&request(&["health"])));
        assert!(output.contains("Server Health Report"));
        assert!(output.contains("TPS (5s):"));
        assert!(output.contains("Memory:"));
        assert!(output.contains("RSS"));
        assert!(output.contains("Disk:"));
        assert!(!output.contains("Network"), "network needs the flag");
        assert!(!output.contains("Swap:"), "swap needs the memory flag");
    }

    #[test]
    fn show_flags_select_sections() {
        let mut engine = polled_engine();
        let bare = text(engine.dispatch(&request(&["health", "show"])));
        assert!(!bare.contains("Swap:"));
        assert!(!bare.contains("Network"));

        let detailed =
            text(engine.dispatch(&request(&["health", "show", "--memory", "--network"])));
        assert!(detailed.contains("Swap:"), "{detailed}");
        assert!(detailed.contains("Virtual:"));
        assert!(detailed.contains("Network eth0:"), "{detailed}");
    }

    #[test]
    fn dashboard_without_transport_errors() {
        let mut engine = engine();
        for subcommand in ["upload", "dashboard"] {
            let output = text(engine.dispatch(&request(&["health", subcommand])));
            assert!(
                output.contains("not supported on this platform: health"),
                "{subcommand}: {output}"
            );
        }
    }

    #[test]
    fn unknown_health_subcommand_errors() {
        let mut engine = engine();
        let output = text(engine.dispatch(&request(&["health", "bogus"])));
        assert!(output.contains("unknown health subcommand 'bogus'"));
    }

    #[test]
    fn ping_unknown_player() {
        let mut engine = engine();
        let output = text(engine.dispatch(&request(&["ping", "--player", "Notch"])));
        assert_eq!(output, "Ping data is not available for 'Notch'.");

        let output = text(engine.dispatch(&request(&["ping"])));
        assert_eq!(output, "Ping data is not available on this platform.");
    }

    #[test]
    fn activity_empty_log() {
        let mut engine = engine();
        let output = text(engine.dispatch(&request(&["activity"])));
        assert_eq!(output, "Activity log is empty.");
    }

    #[test]
    fn aliases_resolve() {
        let mut engine = engine();
        let cpu = text(engine.dispatch(&request(&["cpu"])));
        assert!(cpu.contains("TPS from last"));
        let health = text(engine.dispatch(&request(&["healthreport"])));
        assert!(health.contains("Server Health Report"));
    }

    #[test]
    fn unknown_subcommand_lists_help() {
        let mut engine = engine();
        let output = text(engine.dispatch(&request(&["bogus"])));
        assert!(output.contains("Unknown subcommand 'bogus'."));
        assert!(output.contains(USAGE));
    }

    #[test]
    fn bare_command_lists_help() {
        let mut engine = engine();
        let output = text(engine.dispatch(&request(&[])));
        assert!(output.contains(USAGE));
    }
}
