//! v0.2.0 host integration: `ServerMetricsHost` telemetry and the live
//! `sunrise-spark` observability panel exposed to `AdminConsoleHost`.

use std::sync::Arc;

use sunrise_plugin_sdk::admin_panel::{
    AdminConsoleHost, EvidenceRef, PanelAction, PanelDescriptor, PanelWidget,
};
use sunrise_plugin_sdk::error::SdkResult;
use sunrise_plugin_sdk::identity::WorldId;
use sunrise_plugin_sdk::server_metrics::{
    ChunkCensus, MemoryStats, ServerMetricsHost, ServerTickSample, TickPhaseKind, TickPhaseSample,
    TickStats, WorldCensus, WorldCensusEntry,
};
use sunrise_spark::command::parse;
use sunrise_spark::engine::{HostTelemetry, SparkEngine};
use sunrise_spark::sdk_plugin::SparkService;
use sunrise_spark::{CommandReply, CommandRequest, CommandSender, TickEvent};

struct FakeMetricsHost {
    ticks: TickStats,
    recent: Vec<ServerTickSample>,
    memory: Option<MemoryStats>,
    census: WorldCensus,
}

impl ServerMetricsHost for FakeMetricsHost {
    fn tick_stats(&self) -> TickStats {
        self.ticks.clone()
    }

    fn tick_times_nanos(&self, limit: usize) -> Vec<ServerTickSample> {
        self.recent.iter().take(limit).cloned().collect()
    }

    fn latest_tick(&self) -> Option<ServerTickSample> {
        self.recent.first().cloned()
    }

    fn memory_stats(&self) -> Option<MemoryStats> {
        self.memory.clone()
    }

    fn world_census(&self) -> WorldCensus {
        self.census.clone()
    }
}

fn host() -> FakeMetricsHost {
    let phase = TickPhaseSample::new(TickPhaseKind::Tick, 40_000_000);
    FakeMetricsHost {
        ticks: TickStats::new(
            20, 50_000_000, 40_000_000, 90_000_000, 48_000_000, 75_000_000, 80_000_000,
        ),
        recent: vec![
            ServerTickSample::new(200, 60_000_000, vec![phase.clone()]),
            ServerTickSample::new(199, 50_000_000, vec![phase]),
        ],
        memory: Some(MemoryStats::new(
            512 * 1024 * 1024,
            768 * 1024 * 1024,
            2 * 1024 * 1024 * 1024,
            256 * 1024 * 1024,
            3,
            12,
        )),
        census: WorldCensus::new(vec![
            WorldCensusEntry::new(
                WorldId::new("overworld").unwrap(),
                ChunkCensus::new(25, 4, 50, 9),
            ),
            WorldCensusEntry::new(
                WorldId::new("nether").unwrap(),
                ChunkCensus::new(10, 2, 90, 3),
            ),
        ]),
    }
}

fn request(args: &[&str]) -> CommandRequest {
    let mut input = vec!["spark".to_owned()];
    input.extend(args.iter().map(|arg| (*arg).to_owned()));
    parse::parse_with_sender(
        &input,
        CommandSender {
            name: "console".to_owned(),
            trusted: true,
        },
    )
    .expect("command parses")
}

fn lines(reply: CommandReply) -> Vec<String> {
    reply.into_lines()
}

#[test]
fn host_telemetry_snapshots_every_server_metrics_accessor() {
    let mut host = host();
    let snapshot = HostTelemetry::from_host(&mut host);
    let ticks = snapshot.tick_stats.expect("ticks");
    assert_eq!(ticks.sample_count, 20);
    assert_eq!(ticks.average_nanos, 50_000_000);
    assert_eq!(snapshot.recent_ticks.len(), 2);
    assert_eq!(snapshot.recent_ticks[0].tick, 200);
    assert_eq!(
        snapshot.memory.expect("memory").heap_used_bytes,
        512 * 1024 * 1024
    );
    assert_eq!(snapshot.census.worlds.len(), 2);
    assert_eq!(snapshot.census.total_loaded_chunks(), 35);
    assert_eq!(snapshot.census.total_entities(), 140);
}

#[test]
fn tps_and_mspt_answer_from_host_tick_stats() {
    let mut host = host();
    let mut engine = SparkEngine::new();
    engine.apply_host_telemetry(HostTelemetry::from_host(&mut host));

    let tps = lines(engine.dispatch(&request(&["tps"]))).join("\n");
    assert!(
        tps.contains("Host tick stats (20 samples): 20.0 TPS avg"),
        "{tps}"
    );
    assert!(tps.contains("50.0 mspt avg"), "{tps}");
    assert!(tps.contains("p95 75.0"), "{tps}");

    let mspt = lines(engine.dispatch(&request(&["mspt"]))).join("\n");
    assert!(
        mspt.contains("MSPT from host tick stats (20 samples):"),
        "{mspt}"
    );
    assert!(mspt.contains("avg 50.0 ms"), "{mspt}");
    assert!(mspt.contains("min 40.0 ms"), "{mspt}");
    assert!(mspt.contains("p50 48.0 ms"), "{mspt}");
    assert!(mspt.contains("p95 75.0 ms"), "{mspt}");
    assert!(mspt.contains("p99 80.0 ms"), "{mspt}");
    assert!(mspt.contains("max 90.0 ms"), "{mspt}");
    assert!(
        mspt.contains("Recent tick samples (newest first): #200 60.0ms, #199 50.0ms"),
        "{mspt}"
    );
}

#[test]
fn census_and_health_report_host_census_memory_and_hotspots() {
    let mut host = host();
    let mut engine = SparkEngine::new();
    for index in 0..=200 {
        engine.on_tick(TickEvent {
            index,
            started: index * 50_000_000,
            duration: Some(50.0),
        });
    }
    engine.apply_host_telemetry(HostTelemetry::from_host(&mut host));

    let census = lines(engine.dispatch(&request(&["census"]))).join("\n");
    assert!(census.contains("World Census (2 world(s)):"), "{census}");
    assert!(
        census.contains(
            "nether: 10 chunks (2 ticket), 90 entities, 3 block entities (9.00 entities/chunk)"
        ),
        "{census}"
    );
    assert!(
        census.contains(
            "overworld: 25 chunks (4 ticket), 50 entities, 9 block entities (2.00 entities/chunk)"
        ),
        "{census}"
    );
    assert!(
        census.contains("Total: 35 chunks, 140 entities, 12 block entities (4.00 entities/chunk)"),
        "{census}"
    );
    assert!(
        census.contains(
            "Hotspots: nether (90 entities, 9.00/chunk); overworld (50 entities, 2.00/chunk)"
        ),
        "{census}"
    );
    assert!(
        census.contains("Memory: 512.0 MB used, 768.0 MB committed, 2.0 GB max (GC 3 / 12 ms)"),
        "{census}"
    );

    let health = lines(engine.dispatch(&request(&["health", "show"]))).join("\n");
    assert!(
        health.contains("Host tick stats (20 samples): 20.0 TPS avg"),
        "{health}"
    );
    assert!(
        health.contains("Census: 35 chunks, 140 entities across 2 world(s)"),
        "{health}"
    );
    assert!(health.contains("Memory: 512.0 MB"), "{health}");
}

#[test]
fn missing_host_metrics_fall_back_explicitly() {
    let mut engine = SparkEngine::new();
    let census = lines(engine.dispatch(&request(&["census"]))).join("\n");
    assert_eq!(census, "Census data is not available on this platform.");

    for index in 0..=40 {
        engine.on_tick(TickEvent {
            index,
            started: index * 50_000_000,
            duration: Some(50.0),
        });
    }
    let mspt = lines(engine.dispatch(&request(&["mspt"]))).join("\n");
    assert!(mspt.contains("50.0/50.0/50.0/50.0"), "{mspt}");
}

#[test]
fn ping_monitor_answers_global_and_player_queries() {
    let mut engine = SparkEngine::new();
    let missing = lines(engine.dispatch(&request(&["ping"]))).join("\n");
    assert_eq!(missing, "Ping data is not available on this platform.");

    engine.record_ping("Steve", 42.0);
    engine.record_ping("Alex", 100.0);

    let all = lines(engine.dispatch(&request(&["ping"]))).join("\n");
    assert!(all.contains("Average ping (15m): 71 ms"), "{all}");
    assert!(all.contains("Steve: 42 ms"), "{all}");
    assert!(all.contains("Alex: 100 ms"), "{all}");

    let steve = lines(engine.dispatch(&request(&["ping", "--player", "steve"]))).join("\n");
    assert_eq!(steve, "Ping for Steve: 42 ms");
    let unknown = lines(engine.dispatch(&request(&["ping", "--player", "Notch"]))).join("\n");
    assert_eq!(unknown, "Ping data is not available for 'Notch'.");
}

struct RecordingAdminConsole {
    panels: Vec<PanelDescriptor>,
}

impl AdminConsoleHost for RecordingAdminConsole {
    fn panels(&self) -> Vec<PanelDescriptor> {
        self.panels.clone()
    }

    fn submit_panel_action(&mut self, _action: PanelAction) -> SdkResult<()> {
        Ok(())
    }

    fn evidence(&self, _reference: &EvidenceRef) -> Option<Vec<u8>> {
        None
    }
}

#[test]
fn spark_service_exposes_live_observability_panel_to_admin_console() {
    let mut host = host();
    let service = Arc::new(SparkService::new());
    for index in 0..=200 {
        service.record_tick(TickEvent {
            index,
            started: index * 50_000_000,
            duration: Some(50.0),
        });
    }
    service.apply_host_telemetry(HostTelemetry::from_host(&mut host));

    let panel = service.observability_panel();
    let console = RecordingAdminConsole {
        panels: vec![panel.clone()],
    };
    let listed = console
        .panel("sunrise-spark")
        .expect("panel is discoverable by id");
    assert_eq!(listed.title.to_plain_text(), "Sunrise Spark");
    assert_eq!(listed.revision, 201);

    let metric = |label: &str| {
        listed.widgets.iter().find_map(|widget| match widget {
            PanelWidget::Metric {
                label: name, value, ..
            } if name == label => Some(*value),
            _ => None,
        })
    };
    assert_eq!(metric("tps"), Some(20.0));
    assert_eq!(metric("mspt"), Some(50.0));
    assert_eq!(metric("loaded_chunks"), Some(35.0));
    assert_eq!(metric("entities"), Some(140.0));

    assert!(listed.widgets.iter().any(|widget| matches!(
        widget,
        PanelWidget::Text { text } if text.to_plain_text().contains("Health: healthy")
    )));
    assert!(listed.widgets.iter().any(|widget| matches!(
        widget,
        PanelWidget::TimeSeries { points } if points.len() == 2 && points[1].0 == 200
    )));
    assert!(listed.widgets.iter().any(|widget| matches!(
        widget,
        PanelWidget::Log { lines } if lines.first().is_some_and(|line| line.starts_with("nether:"))
    )));
}

#[test]
fn panel_summary_marks_lagging_server_as_degraded() {
    let mut host = host();
    host.ticks = TickStats::new(
        20, 80_000_000, 60_000_000, 90_000_000, 78_000_000, 85_000_000, 88_000_000,
    );
    let service = SparkService::new();
    service.apply_host_telemetry(HostTelemetry::from_host(&mut host));
    let panel = service.observability_panel();
    assert!(panel.widgets.iter().any(|widget| matches!(
        widget,
        PanelWidget::Text { text } if text.to_plain_text().contains("Health: critical")
    )));
}
