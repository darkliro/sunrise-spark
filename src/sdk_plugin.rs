//! `sunrise-plugin-sdk` v8.2.0 plugin surface for the Spark engine.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use serde::{Deserialize, Serialize};
use sunrise_plugin_sdk::actor::{CommandActor, MessageSink};
use sunrise_plugin_sdk::admin_panel::{PanelDescriptor, PanelWidget};
use sunrise_plugin_sdk::brigadier::ArgumentType;
use sunrise_plugin_sdk::command::{ArgSpec, CommandContext, CommandSpec};
use sunrise_plugin_sdk::component::Component;
use sunrise_plugin_sdk::config::{ConfigStore, ScopedConfigStore};
use sunrise_plugin_sdk::error::SdkResult;
use sunrise_plugin_sdk::manager::{Plugin, PluginContext};
use sunrise_plugin_sdk::plugin::{CommandResult, PluginMeta};
use sunrise_plugin_sdk::server::ServerContext;

pub use crate::SparkPlugin;
use crate::command::parse;
use crate::config::{CONFIG_PATH, SparkConfig, load_config, save_config};
use crate::engine::{EngineConfig, HostTelemetry, SparkEngine};
use crate::monitor::tick::Report;
use crate::sampler::export::folded::{self, FoldedOptions};
use crate::sampler::source::PerfScriptSource;
use crate::storage::{atomic_write, confined_read_path, confined_write_path};
use crate::world::census;
use crate::{CommandReply, CommandRequest, CommandSender, Nanos, StatWindow, TickEvent};

pub const PLUGIN_NAME: &str = "sunrise-spark";
pub const ROOT_COMMAND: &str = "spark";
pub const TPS_ALIAS: &str = "tps";
pub const COMMAND_PERMISSION: &str = "spark";
pub const TRUSTED_PERMISSION: &str = "spark.profiler";

const SAMPLER_PERIOD_TICKS: u64 = 1;
const MONITOR_PERIOD_TICKS: u64 = 200;
const STATE_FILE: &str = "spark-state.json";
const STATE_VERSION: u32 = 1;
const PROFILE_FILE: &str = "profiler-last.folded";

#[derive(Clone, Debug, Serialize, Deserialize)]
struct StoredSample {
    tick: u64,
    duration_ms: f64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct StoredSparkState {
    #[serde(default)]
    version: u32,
    #[serde(default)]
    ticks_recorded: u64,
    #[serde(default)]
    time_series: Vec<StoredSample>,
}

struct PersistState {
    data_dir: Option<PathBuf>,
    write_lock: Arc<Mutex<()>>,
    time_series: VecDeque<(u64, f64)>,
    ticks_recorded: u64,
    limit: usize,
    revision: u64,
}

/// Thread-safe facade over [`SparkEngine`] shared through the service registry.
pub struct SparkService {
    engine: Mutex<SparkEngine>,
    config: Mutex<SparkConfig>,
    persist: Mutex<PersistState>,
    last_written_revision: Arc<Mutex<u64>>,
}

impl Default for SparkService {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkService {
    pub fn new() -> Self {
        let config = SparkConfig::default().normalized();
        Self {
            engine: Mutex::new(SparkEngine::with_config(config.engine_config())),
            config: Mutex::new(config.clone()),
            persist: Mutex::new(PersistState {
                data_dir: None,
                write_lock: Arc::new(Mutex::new(())),
                time_series: VecDeque::new(),
                ticks_recorded: 0,
                limit: config.time_series_limit,
                revision: 0,
            }),
            last_written_revision: Arc::new(Mutex::new(0)),
        }
    }

    fn lock(&self) -> MutexGuard<'_, SparkEngine> {
        match self.engine.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    /// Current plugin configuration.
    pub fn config(&self) -> SparkConfig {
        self.config
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Applies and clamps a new configuration without holding multiple locks across calls.
    pub fn set_config(&self, config: SparkConfig) {
        let config = config.normalized();
        *self.config.lock().unwrap_or_else(PoisonError::into_inner) = config.clone();
        {
            let mut persist = self.persist.lock().unwrap_or_else(PoisonError::into_inner);
            persist.limit = config.time_series_limit;
            while persist.time_series.len() > persist.limit {
                persist.time_series.pop_front();
            }
        }
        let engine_config: EngineConfig = config.engine_config();
        let mut engine = self.lock();
        engine.reconfigure(engine_config);
        if config.enabled && config.tick_monitor_enabled && !engine.tick_monitor_active() {
            engine.enable_tick_monitor(config.engine_config().tick_monitor_predicate);
        } else if !config.tick_monitor_enabled && engine.tick_monitor_active() {
            engine.disable_tick_monitor();
        }
    }

    /// Reloads `spark.toml` from the plugin-scoped config store.
    pub fn reload_config(
        &self,
        store: &dyn sunrise_plugin_sdk::config::ConfigStore,
    ) -> SdkResult<SparkConfig> {
        let config = load_config(store)?;
        self.set_config(config.clone());
        Ok(config)
    }

    /// Sets the confined plugin data directory used for time-series persistence.
    pub fn set_data_dir(&self, dir: PathBuf) {
        self.persist
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .data_dir = Some(dir);
    }

    fn state_snapshot(&self) -> Option<(PathBuf, u64, StoredSparkState)> {
        let persist = self.persist.lock().unwrap_or_else(PoisonError::into_inner);
        let dir = persist.data_dir.clone()?;
        let state = StoredSparkState {
            version: STATE_VERSION,
            ticks_recorded: persist.ticks_recorded,
            time_series: persist
                .time_series
                .iter()
                .map(|(tick, duration_ms)| StoredSample {
                    tick: *tick,
                    duration_ms: *duration_ms,
                })
                .collect(),
        };
        Some((dir, persist.revision, state))
    }

    /// Restores persisted tick time-series after a crash or restart.
    pub fn load_state(&self) -> Result<bool, String> {
        let Some(dir) = self
            .persist
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .data_dir
            .clone()
        else {
            return Ok(false);
        };
        let path = confined_read_path(&dir, Path::new(STATE_FILE))
            .map_err(|err| format!("resolve {STATE_FILE}: {err}"))?;
        if !path.exists() {
            return Ok(false);
        }
        let bytes =
            std::fs::read(&path).map_err(|err| format!("read {}: {err}", path.display()))?;
        let stored: StoredSparkState =
            serde_json::from_slice(&bytes).map_err(|err| format!("parse {STATE_FILE}: {err}"))?;
        if stored.version != STATE_VERSION {
            return Err(format!(
                "unsupported {STATE_FILE} version {} (expected {STATE_VERSION})",
                stored.version
            ));
        }
        let mut persist = self.persist.lock().unwrap_or_else(PoisonError::into_inner);
        persist.time_series = stored
            .time_series
            .iter()
            .rev()
            .take(persist.limit)
            .rev()
            .map(|sample| (sample.tick, sample.duration_ms))
            .collect();
        persist.ticks_recorded = stored.ticks_recorded;
        persist.revision = persist.revision.saturating_add(1);
        Ok(true)
    }

    /// Atomically persists the tick time-series without holding the engine mutex across I/O.
    pub fn persist_state(&self) -> Result<(), String> {
        let Some((dir, revision, state)) = self.state_snapshot() else {
            return Ok(());
        };
        let write_lock = self
            .persist
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .write_lock
            .clone();
        let _guard = write_lock.lock().unwrap_or_else(PoisonError::into_inner);
        let mut last = self
            .last_written_revision
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if revision < *last {
            return Ok(());
        }
        let result = write_state(&dir, &state);
        if result.is_ok() {
            *last = revision;
        }
        result
    }

    /// Persists the time-series on a background thread off the tick path.
    pub fn persist_state_async(&self) {
        let Some((dir, revision, state)) = self.state_snapshot() else {
            return;
        };
        let write_lock = self
            .persist
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .write_lock
            .clone();
        let last_written = Arc::clone(&self.last_written_revision);
        std::thread::spawn(move || {
            let _guard = write_lock.lock().unwrap_or_else(PoisonError::into_inner);
            let mut last = last_written.lock().unwrap_or_else(PoisonError::into_inner);
            if revision < *last {
                return;
            }
            if write_state(&dir, &state).is_ok() {
                *last = revision;
            }
        });
    }

    /// Returns the persisted rolling tick time-series.
    pub fn time_series(&self) -> Vec<(u64, f64)> {
        self.persist
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .time_series
            .iter()
            .copied()
            .collect()
    }

    /// Routes one parsed `/spark` request through the engine.
    pub fn dispatch(&self, request: &CommandRequest) -> CommandReply {
        self.lock().dispatch(request)
    }

    /// Records a completed tick, returning any tick-monitor reports it triggered.
    pub fn record_tick(&self, event: TickEvent) -> Vec<Report> {
        let reports = {
            let mut engine = self.lock();
            engine.on_tick(event)
        };
        let should_persist = {
            let mut persist = self.persist.lock().unwrap_or_else(PoisonError::into_inner);
            persist.ticks_recorded = persist.ticks_recorded.saturating_add(1);
            persist.revision = persist.revision.saturating_add(1);
            if let Some(duration) = event.duration {
                persist.time_series.push_back((event.started, duration));
                while persist.time_series.len() > persist.limit {
                    persist.time_series.pop_front();
                }
            }
            let interval = self
                .config
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .persist_interval_ticks;
            interval > 0 && persist.ticks_recorded.is_multiple_of(interval)
        };
        if should_persist {
            self.persist_state_async();
        }
        reports
    }

    /// Pulls one profiler sample for the active run, returning an auto-ended result.
    pub fn poll_profiler(
        &self,
        at: Nanos,
        tick_duration: Option<f64>,
    ) -> Option<crate::sampler::runner::ProfileResult> {
        self.lock().poll_profiler(at, tick_duration).ok().flatten()
    }

    /// Installs a `perf script` stack source from the confined data directory.
    pub fn load_profiler_source(&self, name: &str) -> Result<usize, String> {
        let dir = self
            .persist
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .data_dir
            .clone()
            .ok_or_else(|| "spark data directory is not configured".to_owned())?;
        let path = confined_read_path(&dir, Path::new(name))
            .map_err(|err| format!("resolve profiler source '{name}': {err}"))?;
        if !path.is_file() {
            return Err(format!("profiler source '{name}' was not found"));
        }
        let bytes = std::fs::read(&path)
            .map_err(|err| format!("read profiler source '{}': {err}", path.display()))?;
        let text = String::from_utf8(bytes)
            .map_err(|err| format!("profiler source '{name}' is not UTF-8: {err}"))?;
        let source = PerfScriptSource::parse(&text)
            .map_err(|err| format!("parse profiler source '{name}': {err}"))?;
        let remaining = source.remaining();
        self.lock().install_stack_source(Box::new(source));
        Ok(remaining)
    }

    /// Persists the last stopped/auto-ended profile as folded stacks, off-thread.
    pub fn save_profile_async(&self) {
        let Some(dir) = self
            .persist
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .data_dir
            .clone()
        else {
            return;
        };
        let folded = {
            let engine = self.lock();
            let tree = engine.sample_tree();
            if tree.is_empty() {
                None
            } else {
                folded::export(tree, FoldedOptions::default()).ok()
            }
        };
        let Some(text) = folded else {
            return;
        };
        let write_lock = self
            .persist
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .write_lock
            .clone();
        std::thread::spawn(move || {
            let _guard = write_lock.lock().unwrap_or_else(PoisonError::into_inner);
            if let Ok(path) = confined_write_path(&dir, Path::new(PROFILE_FILE)) {
                let _ = atomic_write(&path, text.as_bytes());
            }
        });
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
        } else {
            let points = self.time_series();
            if !points.is_empty() {
                widgets.push(PanelWidget::time_series(points));
            }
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

fn write_state(dir: &Path, state: &StoredSparkState) -> Result<(), String> {
    let path = confined_write_path(dir, Path::new(STATE_FILE))
        .map_err(|err| format!("resolve {STATE_FILE}: {err}"))?;
    let json =
        serde_json::to_vec_pretty(state).map_err(|err| format!("serialize {STATE_FILE}: {err}"))?;
    atomic_write(&path, &json).map_err(|err| format!("write {}: {err}", path.display()))
}

impl Plugin for SparkPlugin {
    fn meta(&self) -> &PluginMeta {
        &self.meta
    }

    fn on_enable(&mut self, ctx: &mut PluginContext<'_>) -> SdkResult<()> {
        let load_result = {
            let store = ctx.config();
            let loaded = load_config(&store);
            let config = match &loaded {
                Ok(config) => config.clone(),
                Err(_) => SparkConfig::default().normalized(),
            };
            if !store.exists(CONFIG_PATH)
                && let Err(err) = save_config(&store, &config)
            {
                Err(err)
            } else {
                loaded
            }
        };
        let config = match load_result {
            Ok(config) => config,
            Err(err) => {
                ctx.logger().warn(
                    PLUGIN_NAME,
                    &format!("failed to load config, using defaults: {err}"),
                );
                SparkConfig::default().normalized()
            }
        };
        self.service.set_config(config);
        self.service.set_data_dir(ctx.data_dir());
        if let Err(err) = self.service.load_state() {
            ctx.logger().warn(
                PLUGIN_NAME,
                &format!("failed to load time-series state: {err}"),
            );
        }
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
        let persist_result = {
            let store = ctx.config();
            save_config(&store, &self.service.config())
        };
        if let Err(err) = persist_result {
            ctx.logger()
                .warn(PLUGIN_NAME, &format!("failed to persist config: {err}"));
        }
        if let Err(err) = self.service.persist_state() {
            ctx.logger().warn(
                PLUGIN_NAME,
                &format!("failed to persist time-series state: {err}"),
            );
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
    if ctx
        .args
        .first()
        .is_some_and(|arg| arg.eq_ignore_ascii_case("config"))
    {
        return handle_config_command(&service, ctx, server, sink);
    }
    sync_from_server(&service, server);
    let request = match build_request(ctx, server) {
        Ok(request) => request,
        Err(error) => return CommandResult::Usage(error.to_string()),
    };
    let profiler = request.sub.as_deref() == Some("profiler");
    let profiler_start = request.has_flag("start")
        || request
            .positionals
            .first()
            .is_some_and(|arg| arg.eq_ignore_ascii_case("start"));
    let profiler_stop = request.has_flag("stop")
        || request.has_flag("upload")
        || request.positionals.first().is_some_and(|arg| {
            arg.eq_ignore_ascii_case("stop") || arg.eq_ignore_ascii_case("upload")
        });
    if profiler
        && profiler_start
        && let Some(file) = request.flag("file")
    {
        match service.load_profiler_source(file) {
            Ok(count) => sink.send_message(&format!(
                "[Spark] Loaded {count} stack sample(s) from profiler source '{file}'."
            )),
            Err(error) => {
                let message = format!("[Spark] {error}");
                sink.send_message(&message);
                return CommandResult::Error(message);
            }
        }
    }
    let reply = service.dispatch(&request);
    for line in &reply.lines {
        sink.send_message(&line.plain());
    }
    if profiler && profiler_stop {
        service.save_profile_async();
    }
    let joined = reply.into_lines().join("\n");
    if joined.is_empty() {
        CommandResult::Ok(None)
    } else {
        CommandResult::Ok(Some(joined))
    }
}

fn handle_config_command(
    service: &SparkService,
    ctx: &CommandContext<'_>,
    server: &mut dyn ServerContext,
    sink: &mut dyn MessageSink,
) -> CommandResult {
    let action = ctx
        .args
        .get(1)
        .map(|arg| arg.to_ascii_lowercase())
        .unwrap_or_else(|| "status".to_owned());
    match action.as_str() {
        "status" | "show" => {
            let config = service.config();
            let message = format!(
                "[Spark] config: enabled={} target_tps={} baseline_ticks={} tick_monitor={} threshold_ms={:.1} time_series_limit={} persist_interval_ticks={}",
                config.enabled,
                config.target_tps,
                config.tick_monitor_baseline_ticks,
                config.tick_monitor_enabled,
                config.tick_monitor_threshold_ms,
                config.time_series_limit,
                config.persist_interval_ticks
            );
            sink.send_message(&message);
            CommandResult::Ok(Some(message))
        }
        "reload" => {
            let store = ScopedConfigStore::new(server.config(), PLUGIN_NAME);
            match service.reload_config(&store) {
                Ok(config) => {
                    let message = format!(
                        "[Spark] Reloaded {CONFIG_PATH} (target_tps={}, tick_monitor={})",
                        config.target_tps, config.tick_monitor_enabled
                    );
                    sink.send_message(&message);
                    CommandResult::Ok(Some(message))
                }
                Err(err) => {
                    let message = format!("[Spark] Failed to reload {CONFIG_PATH}: {err}");
                    sink.send_message(&message);
                    CommandResult::Error(message)
                }
            }
        }
        "set" => {
            let (Some(key), Some(value)) = (ctx.args.get(2), ctx.args.get(3)) else {
                let usage = "Usage: /spark config set <key:string> <value:string>";
                sink.send_message(usage);
                return CommandResult::Usage(usage.to_owned());
            };
            let mut config = service.config();
            if let Err(err) = config.apply_pair(key, value) {
                let message = format!("[Spark] {err}");
                sink.send_message(&message);
                return CommandResult::Error(message);
            }
            let config = config.normalized();
            let store = ScopedConfigStore::new(server.config(), PLUGIN_NAME);
            if let Err(err) = save_config(&store, &config) {
                let message = format!("[Spark] Failed to persist {CONFIG_PATH}: {err}");
                sink.send_message(&message);
                return CommandResult::Error(message);
            }
            service.set_config(config);
            service.persist_state_async();
            let message = format!("[Spark] Updated {key}={value} and persisted {CONFIG_PATH}");
            sink.send_message(&message);
            CommandResult::Ok(Some(message))
        }
        other => {
            let usage = format!(
                "[Spark] Unknown config action '{other}'. Usage: /spark config <status|reload|set>"
            );
            sink.send_message(&usage);
            CommandResult::Usage(usage)
        }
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
        if self
            .service
            .poll_profiler(started, Some(duration))
            .is_some()
        {
            self.service.save_profile_async();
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
    use std::time::{SystemTime, UNIX_EPOCH};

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

    #[test]
    fn crash_restart_restores_tick_time_series() {
        let dir = std::env::temp_dir().join(format!(
            "sunrise-spark-restart-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos())
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let first = SparkService::new();
        first.set_data_dir(dir.clone());
        for index in 0..5u64 {
            first.record_tick(TickEvent {
                index,
                started: index * 50_000_000,
                duration: Some(50.0 + index as f64),
            });
        }
        first.persist_state().expect("persist state");

        let restarted = SparkService::new();
        restarted.set_data_dir(dir.clone());
        assert!(restarted.load_state().expect("load state"));
        let series = restarted.time_series();
        assert_eq!(series.len(), 5);
        assert_eq!(series[0], (0, 50.0));
        assert_eq!(series[4], (200_000_000, 54.0));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn profiler_supports_perf_script_source_and_folded_export() {
        let dir = std::env::temp_dir().join(format!(
            "sunrise-spark-profile-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos())
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        std::fs::write(
            dir.join("sample.perf"),
            "main 1/1 [000] 1.0: 1 cycles:\n\t7f00 app::run\n\t7f10 app::main\n",
        )
        .expect("write perf script");
        let service = SparkService::new();
        service.set_data_dir(dir.clone());
        assert_eq!(service.load_profiler_source("sample.perf").unwrap(), 1);
        service
            .lock()
            .start_profiler(crate::sampler::settings::SamplerSettings::default())
            .unwrap();
        service.poll_profiler(0, Some(50.0));
        let result = service.lock().stop_profiler().unwrap();
        assert_eq!(result.samples, 1);
        let folded =
            folded::export(service.lock().sample_tree(), FoldedOptions::default()).unwrap();
        assert!(folded.contains("app::main"));
        let _ = std::fs::remove_dir_all(dir);
    }
}
