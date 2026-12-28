//! `sunrise-plugin-sdk` v8.2.0 plugin surface for the Spark engine.

use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use sunrise_plugin_sdk::actor::{CommandActor, MessageSink};
use sunrise_plugin_sdk::admin_panel::{PanelDescriptor, PanelWidget};
use sunrise_plugin_sdk::brigadier::ArgumentType;
use sunrise_plugin_sdk::command::{ArgSpec, CommandContext, CommandSpec};
use sunrise_plugin_sdk::component::Component;
use sunrise_plugin_sdk::error::SdkResult;
use sunrise_plugin_sdk::manager::{Plugin, PluginContext};
use sunrise_plugin_sdk::plugin::{CommandResult, PluginMeta};
use sunrise_plugin_sdk::server::ServerContext;

pub use crate::SparkPlugin;
use crate::command::parse;
use crate::engine::{HostTelemetry, SparkEngine};
use crate::monitor::tick::Report;
use crate::world::census;
use crate::{CommandReply, CommandRequest, CommandSender, Nanos, StatWindow, TickEvent};

pub const PLUGIN_NAME: &str = "sunrise-spark";
pub const ROOT_COMMAND: &str = "spark";
pub const TPS_ALIAS: &str = "tps";
pub const COMMAND_PERMISSION: &str = "spark";
pub const TRUSTED_PERMISSION: &str = "spark.profiler";

const SAMPLER_PERIOD_TICKS: u64 = 1;
const MONITOR_PERIOD_TICKS: u64 = 200;

/// Thread-safe facade over [`SparkEngine`] shared through the service registry.
pub struct SparkService {
    engine: Mutex<SparkEngine>,
}

impl Default for SparkService {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkService {
    pub fn new() -> Self {
        Self {
            engine: Mutex::new(SparkEngine::new()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, SparkEngine> {
        match self.engine.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    /// Routes one parsed `/spark` request through the engine.
    pub fn dispatch(&self, request: &CommandRequest) -> CommandReply {
        self.lock().dispatch(request)
    }

    /// Records a completed tick, returning any tick-monitor reports it triggered.
    pub fn record_tick(&self, event: TickEvent) -> Vec<Report> {
        self.lock().on_tick(event)
    }

    /// Polls the system monitors (CPU, memory, disk, network) at `at`.
    pub fn poll_monitors(&self, at: Nanos) {
        self.lock().poll_monitors(at);
    }

    /// Ticks observed by the engine since it was created.
    pub fn ticks_seen(&self) -> u64 {
        self.lock().stats().ticks_seen()
    }

    /// Applies a snapshot pulled from the host's `ServerMetricsHost`.
    pub fn apply_host_telemetry(&self, telemetry: HostTelemetry) {
        self.lock().apply_host_telemetry(telemetry);
    }

    /// Records one player ping sample in milliseconds.
    pub fn record_ping(&self, player: impl Into<String>, ping_ms: f64) {
        self.lock().record_ping(player, ping_ms);
    }

    /// Builds the live observability panel for the admin console: host metrics
    /// summary, health status, recent tick series and world census hotspots.
    pub fn observability_panel(&self) -> PanelDescriptor {
        let engine = self.lock();
        let host = engine.host_telemetry();
        let target_tps = engine.stats().target_tps();
        let tps = host
            .tick_stats
            .as_ref()
            .map(|stats| {
                if stats.average_nanos == 0 {
                    0.0
                } else {
                    1_000_000_000.0 / stats.average_nanos as f64
                }
            })
            .unwrap_or_else(|| engine.stats().tps(StatWindow::Sec5));
        let mspt = host
            .tick_stats
            .as_ref()
            .map(|stats| stats.average_nanos as f64 / 1_000_000.0)
            .unwrap_or_else(|| {
                engine
                    .stats()
                    .duration(StatWindow::Sec10)
                    .map(|summary| summary.mean)
                    .unwrap_or(0.0)
            });

        let mut widgets = vec![
            PanelWidget::metric("tps", tps),
            PanelWidget::metric("mspt", mspt),
        ];
        if let Some(memory) = &host.memory {
            widgets.push(PanelWidget::metric(
                "memory_used_bytes",
                memory.heap_used_bytes as f64,
            ));
            widgets.push(PanelWidget::metric(
                "memory_max_bytes",
                memory.heap_max_bytes as f64,
            ));
        }
        let totals = census::totals(&host.census);
        widgets.push(PanelWidget::metric(
            "loaded_chunks",
            totals.loaded_chunks as f64,
        ));
        widgets.push(PanelWidget::metric("entities", totals.entities as f64));

        let health = if tps >= target_tps as f64 * 0.9 {
            "healthy"
        } else if tps >= target_tps as f64 * 0.75 {
            "degraded"
        } else {
            "critical"
        };
        widgets.push(PanelWidget::new(Component::text(format!(
            "Health: {health} (target {target_tps} TPS)"
        ))));

        if !host.recent_ticks.is_empty() {
            let points: Vec<(u64, f64)> = host
                .recent_ticks
                .iter()
                .rev()
                .map(|sample| (sample.tick, sample.duration_nanos as f64 / 1_000_000.0))
                .collect();
            widgets.push(PanelWidget::time_series(points));
        }

        if !host.census.worlds.is_empty() {
            let lines: Vec<String> = census::rank_hotspots(&host.census, 8)
                .into_iter()
                .map(|hotspot| {
                    format!(
                        "{}: {} chunks, {} entities ({:.2}/chunk)",
                        hotspot.world.as_str(),
                        hotspot.census.loaded_chunks,
                        hotspot.census.entity_count,
                        hotspot.entities_per_chunk
                    )
                })
                .collect();
            widgets.push(PanelWidget::log(lines));
        }

        PanelDescriptor::new(PLUGIN_NAME, Component::text("Sunrise Spark"))
            .with_revision(engine.stats().ticks_seen())
            .with_widgets(widgets)
    }
}

impl Plugin for SparkPlugin {
    fn meta(&self) -> &PluginMeta {
        &self.meta
    }

    fn on_enable(&mut self, ctx: &mut PluginContext<'_>) -> SdkResult<()> {
        ctx.register_service(Arc::clone(&self.service))?;
        register_commands(ctx)?;
        let mut sampler = TickSampler::new(Arc::clone(&self.service));
        let mut poller = MonitorPoller::new(Arc::clone(&self.service));
        let owner = ctx.folia_owner();
        let sampler_id = ctx.server().global_scheduler_mut().run_at_fixed_rate(
            &owner,
            SAMPLER_PERIOD_TICKS,
            SAMPLER_PERIOD_TICKS,
            Box::new(move |server, _handle| sampler.sample(server)),
        )?;
        let poll_id = match ctx.server().global_scheduler_mut().run_at_fixed_rate(
            &owner,
            1,
            MONITOR_PERIOD_TICKS,
            Box::new(move |server, _handle| poller.poll(server)),
        ) {
            Ok(id) => id,
            Err(error) => {
                let _ = ctx
                    .server()
                    .global_scheduler_mut()
                    .cancel(&owner, sampler_id);
                return Err(error);
            }
        };
        self.sampler_task = Some(sampler_id);
        self.monitor_task = Some(poll_id);
        Ok(())
    }

    fn on_disable(&mut self, ctx: &mut PluginContext<'_>) -> SdkResult<()> {
        let owner = ctx.folia_owner();
        if let Some(id) = self.monitor_task.take() {
            ctx.server().global_scheduler_mut().cancel(&owner, id)?;
        }
        if let Some(id) = self.sampler_task.take() {
            ctx.server().global_scheduler_mut().cancel(&owner, id)?;
        }
        Ok(())
    }
}

fn register_commands(ctx: &mut PluginContext<'_>) -> SdkResult<()> {
    ctx.register_command(
        CommandSpec::new(ROOT_COMMAND)
            .alias(TPS_ALIAS)
            .permission(COMMAND_PERMISSION)
            .description("Profile and diagnose server performance")
            .usage("/spark [arguments:string]")
            .arg(ArgSpec::optional("arguments").with_type(ArgumentType::GreedyString)),
        Box::new(handle_spark),
    )
}

fn handle_spark(
    ctx: &CommandContext<'_>,
    server: &mut dyn ServerContext,
    sink: &mut dyn MessageSink,
) -> CommandResult {
    let service = match server.services().require::<SparkService>() {
        Ok(service) => service,
        Err(error) => return CommandResult::Error(error.to_string()),
    };
    sync_from_server(&service, server);
    let request = match build_request(ctx, server) {
        Ok(request) => request,
        Err(error) => return CommandResult::Usage(error.to_string()),
    };
    let reply = service.dispatch(&request);
    for line in &reply.lines {
        sink.send_message(&line.plain());
    }
    let joined = reply.into_lines().join("\n");
    if joined.is_empty() {
        CommandResult::Ok(None)
    } else {
        CommandResult::Ok(Some(joined))
    }
}

fn build_request(
    ctx: &CommandContext<'_>,
    server: &dyn ServerContext,
) -> crate::Result<CommandRequest> {
    let mut input = vec![ROOT_COMMAND.to_owned()];
    if !ctx.label.eq_ignore_ascii_case(ROOT_COMMAND) {
        input.push(ctx.label.to_owned());
    }
    input.extend(ctx.args.iter().cloned());
    parse::parse_with_sender(&input, sender(server, ctx.actor))
}

fn sender(server: &dyn ServerContext, actor: &CommandActor) -> CommandSender {
    let name = match actor.player_ref() {
        Some(player) => player.name.clone(),
        None => "console".to_owned(),
    };
    let trusted = match actor.player_id() {
        Some(id) => server.permissions().has_permission(id, TRUSTED_PERMISSION),
        None => true,
    };
    CommandSender { name, trusted }
}

/// Samples one tick per server tick and feeds the engine from the Folia clock.
struct TickSampler {
    service: Arc<SparkService>,
    epoch: Instant,
    last: Instant,
    index: u64,
}

impl TickSampler {
    fn new(service: Arc<SparkService>) -> Self {
        let now = Instant::now();
        Self {
            service,
            epoch: now,
            last: now,
            index: 0,
        }
    }

    fn sample(&mut self, server: &mut dyn ServerContext) {
        let now = Instant::now();
        let duration = now.duration_since(self.last).as_secs_f64() * 1000.0;
        let started = now.duration_since(self.epoch).as_nanos() as u64;
        self.last = now;
        let event = TickEvent {
            index: self.index,
            started,
            duration: Some(duration),
        };
        self.index = self.index.saturating_add(1);
        for report in self.service.record_tick(event) {
            for line in report.lines() {
                send_to_permitted(server, &line.plain());
            }
        }
    }
}

/// Polls the system monitors on a throttled fixed-rate task.
struct MonitorPoller {
    service: Arc<SparkService>,
    epoch: Instant,
}

impl MonitorPoller {
    fn new(service: Arc<SparkService>) -> Self {
        Self {
            service,
            epoch: Instant::now(),
        }
    }

    fn poll(&mut self, server: &mut dyn ServerContext) {
        sync_from_server(&self.service, server);
        let at = self.epoch.elapsed().as_nanos() as Nanos;
        self.service.poll_monitors(at);
    }
}

/// Pulls host tick/memory/census telemetry and online player pings into the engine.
fn sync_from_server(service: &SparkService, server: &mut dyn ServerContext) {
    if let Some(host) = server.server_metrics_host() {
        service.apply_host_telemetry(HostTelemetry::from_host(host));
    }
    let online = server.online_players();
    let mut pings = Vec::new();
    for player in online {
        let mut ping = None;
        if server.with_player(player.id, &mut |view| ping = Some(view.ping_ms()))
            && let Some(ms) = ping
        {
            pings.push((player.name, ms as f64));
        }
    }
    if !pings.is_empty() {
        let mut engine = service.lock();
        for (name, ms) in pings {
            engine.record_ping(name, ms);
        }
    }
}

fn send_to_permitted(server: &mut dyn ServerContext, text: &str) {
    let online = server.online_players();
    let recipients: Vec<_> = online
        .into_iter()
        .filter(|player| {
            server
                .permissions()
                .has_permission(player.id, COMMAND_PERMISSION)
        })
        .map(|player| player.id)
        .collect();
    let component = Component::text(text);
    for id in recipients {
        server.with_player(id, &mut |player| {
            player.send_component(&component);
        });
    }
    server.logger().info(PLUGIN_NAME, text);
}

#[cfg(test)]
mod tests {
    use sunrise_plugin_sdk::identity::{PlayerId, WorldId};
    use sunrise_plugin_sdk::live_host::LiveServerHost;
    use sunrise_plugin_sdk::permission::{MapPermissionProvider, Tristate};
    use sunrise_plugin_sdk::player::MockPlayer;
    use sunrise_plugin_sdk::spatial::Location;

    use super::*;

    #[test]
    fn tick_report_delivery_is_filtered_by_spark_permission() {
        let allowed = PlayerId::new(1);
        let denied = PlayerId::new(2);
        let world = WorldId::new("overworld").unwrap();
        let mut host = LiveServerHost::new();
        host.server_mut().add_player(MockPlayer::new(
            allowed,
            "Allowed",
            Location::at(world.clone(), 0.0, 64.0, 0.0),
        ));
        host.server_mut().add_player(MockPlayer::new(
            denied,
            "Denied",
            Location::at(world, 0.0, 64.0, 0.0),
        ));
        let mut permissions = MapPermissionProvider::new();
        permissions.set(allowed, COMMAND_PERMISSION, Tristate::True);
        host.server_mut()
            .set_permission_provider(Box::new(permissions));

        send_to_permitted(&mut host, "Tick #1 lasted 150 ms.");

        assert!(host.server().broadcasts().is_empty());
        let allowed_player = host.server().mock_player(allowed).unwrap();
        assert_eq!(allowed_player.sent_components().len(), 1);
        assert_eq!(
            allowed_player.sent_components()[0].to_plain_text(),
            "Tick #1 lasted 150 ms."
        );
        assert!(
            host.server()
                .mock_player(denied)
                .unwrap()
                .sent_components()
                .is_empty()
        );
    }
}
