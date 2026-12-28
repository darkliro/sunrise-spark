//! End-to-end engine tests: enable, feed ticks, alert, answer commands.
//!
//! Everything goes through the public surface: the host pushes [`TickEvent`]s
//! and command lines in, and renders the reports that come back out.

use sunrise_spark::command::parse;
use sunrise_spark::engine::{EngineConfig, SparkEngine};
use sunrise_spark::monitor::tick::Report;
use sunrise_spark::{CommandRequest, CommandSender, TickEvent};

const MS: u64 = 1_000_000;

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

fn render(reports: &[Report]) -> Vec<String> {
    reports
        .iter()
        .flat_map(|report| report.lines())
        .map(|line| line.plain())
        .collect()
}

#[test]
fn slow_tick_is_detected_and_reported() {
    let mut engine = SparkEngine::with_config(EngineConfig {
        tick_monitor_baseline_ticks: 4,
        ..EngineConfig::default()
    });

    let reply = engine.dispatch(&request(&["tickmonitor", "--threshold-tick", "100"]));
    assert!(engine.tick_monitor_active());
    assert!(
        reply
            .into_lines()
            .iter()
            .any(|line| line.contains("Tick monitor started."))
    );

    let mut started = 0;
    let mut output = Vec::new();
    for index in 0..40 {
        let duration = if index < 10 { 50.0 } else { 150.0 };
        let event = TickEvent {
            index,
            started,
            duration: Some(duration),
        };
        output.extend(render(&engine.on_tick(event)));
        started += (duration as u64) * MS;
    }

    let text = output.join("\n");
    assert!(text.contains("Analysis is now complete."), "{text}");
    assert!(text.contains("> Average: 50ms"), "{text}");
    assert!(text.contains("Tick #"), "{text}");
    assert!(text.contains("increase from avg"), "{text}");

    let reply = engine.dispatch(&request(&["tickmonitor"]));
    assert!(reply.broadcast);
    assert_eq!(
        reply.into_lines(),
        vec!["Tick monitor disabled.".to_owned()]
    );
    assert!(!engine.tick_monitor_active());
}

#[test]
fn tps_and_health_commands_answer_from_fed_ticks() {
    let mut engine = SparkEngine::new();
    for index in 0..400 {
        engine.on_tick(TickEvent {
            index,
            started: index * 50 * MS,
            duration: Some(50.0),
        });
    }

    let tps = engine.dispatch(&request(&["tps"])).into_lines();
    assert_eq!(tps[0], "TPS from last 5s, 10s, 1m, 5m, 15m:");
    assert_eq!(tps[1].matches("20.0").count(), 5, "{}", tps[1]);

    let health = engine.dispatch(&request(&["health", "show"])).into_lines();
    assert!(health[0].contains("Server Health Report"), "{health:?}");
    assert!(
        health.iter().any(|line| line.starts_with("TPS (5s): 20.0")),
        "{health:?}"
    );
    assert!(
        health
            .iter()
            .any(|line| line.starts_with("Memory: unavailable")),
        "{health:?}"
    );
}

#[test]
fn host_memory_metrics_populate_health_report() {
    use sunrise_plugin_sdk::server_metrics::MemoryStats;

    let mut engine = SparkEngine::new();
    engine.apply_host_telemetry(sunrise_spark::engine::HostTelemetry {
        memory: Some(MemoryStats::new(
            512 * 1024 * 1024,
            768 * 1024 * 1024,
            1024 * 1024 * 1024,
            256 * 1024 * 1024,
            2,
            8,
        )),
        ..Default::default()
    });
    engine.poll_monitors(1_000_000_000);
    let health = engine.dispatch(&request(&["health", "show"])).into_lines();
    assert!(
        health
            .iter()
            .any(|line| line.starts_with("Memory: ") && !line.contains("unavailable")),
        "{health:?}"
    );
    assert!(
        health
            .iter()
            .any(|line| line.starts_with("Disk: ") && !line.contains("unavailable")),
        "{health:?}"
    );
}

#[test]
fn untrusted_player_cannot_toggle_tickmonitor() {
    let input = vec!["spark".to_owned(), "tickmonitor".to_owned()];
    let request = parse::parse_with_sender(
        &input,
        CommandSender {
            name: "guest".to_owned(),
            trusted: false,
        },
    )
    .expect("command parses");
    let mut engine = SparkEngine::new();
    let output = engine.dispatch(&request).into_lines().join("\n");
    assert!(output.contains("do not have permission"), "{output}");
    assert!(!engine.tick_monitor_active());
}
