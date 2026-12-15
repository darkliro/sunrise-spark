//! `sunrise-plugin-sdk` v7.0.0 plugin surface for the Spark engine.

use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use sunrise_plugin_sdk::actor::{CommandActor, MessageSink};
use sunrise_plugin_sdk::brigadier::ArgumentType;
use sunrise_plugin_sdk::command::{ArgSpec, CommandContext, CommandSpec};
use sunrise_plugin_sdk::component::Component;
use sunrise_plugin_sdk::error::SdkResult;
use sunrise_plugin_sdk::folia::FoliaTaskId;
use sunrise_plugin_sdk::manager::{Plugin, PluginContext};
use sunrise_plugin_sdk::plugin::{ApiVersion, CommandResult, PluginMeta};
use sunrise_plugin_sdk::server::ServerContext;

use crate::command::parse;
use crate::engine::SparkEngine;
use crate::monitor::tick::Report;
use crate::{CommandReply, CommandRequest, CommandSender, TickEvent};

pub const PLUGIN_NAME: &str = "sunrise-spark";
pub const ROOT_COMMAND: &str = "spark";
pub const TPS_ALIAS: &str = "tps";
pub const COMMAND_PERMISSION: &str = "spark";
pub const TRUSTED_PERMISSION: &str = "spark.profiler";

const SAMPLER_PERIOD_TICKS: u64 = 1;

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

    /// Ticks observed by the engine since it was created.
    pub fn ticks_seen(&self) -> u64 {
        self.lock().stats().ticks_seen()
    }
}

/// First-party Spark descriptor; owns the engine and its periodic tick sampler.
pub struct SparkPlugin {
    meta: PluginMeta,
    service: Arc<SparkService>,
    sampler_task: Option<FoliaTaskId>,
}

impl Default for SparkPlugin {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkPlugin {
    pub fn new() -> Self {
        Self {
            meta: PluginMeta::new(PLUGIN_NAME, env!("CARGO_PKG_VERSION"))
                .with_api_version(ApiVersion::new(8, 0)),
            service: Arc::new(SparkService::new()),
            sampler_task: None,
        }
    }

    /// Shared engine facade; also reachable through the service registry once enabled.
    pub fn service(&self) -> Arc<SparkService> {
        Arc::clone(&self.service)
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
        let owner = ctx.folia_owner();
        let id = ctx.server().global_scheduler_mut().run_at_fixed_rate(
            &owner,
            SAMPLER_PERIOD_TICKS,
            SAMPLER_PERIOD_TICKS,
            Box::new(move |server, _handle| sampler.sample(server)),
        )?;
        self.sampler_task = Some(id);
        Ok(())
    }

    fn on_disable(&mut self, ctx: &mut PluginContext<'_>) -> SdkResult<()> {
        if let Some(id) = self.sampler_task.take() {
            let owner = ctx.folia_owner();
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
            .usage("/spark <profiler|tps|health|tickmonitor|ping|gc|activity>")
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
                server.broadcast(&Component::text(line.plain()));
            }
        }
    }
}
