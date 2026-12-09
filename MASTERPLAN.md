# `sunrise-spark` Master Plan

Execution plan for lucko/spark parity in transport-agnostic Rust, for Sunrise
servers and any Rust Minecraft server that can feed tick events and command
lines. Upstream oracle: `/tmp/upstream-spark` (commit `2f9add04`).
Feature list and evidence: `PARITY_AUDIT.md`. Scoring: `PARITY_LEDGER.toml`
(70 features).

## Goal and non-goals

**Goal.** A single crate that owns measurement and analysis — tick statistics,
tick-monitor alerts, CPU/memory/disk/network/ping monitors, thread-stack
sampling with flamegraph/protobuf export, chunk/entity census, health report,
`/spark` command semantics — with zero knowledge of a live server object graph.

**Non-goals.** No JVM engines (async-profiler, JFR, `ThreadMXBean`), no HPROF,
no GC monitoring, no allocation or lock profiling. No second capture file
format: persistent captures stay `.hzperf` (`docs/perf-platform.md` in
`sunrise-org/sunrise`). No network calls unless a user explicitly runs an
upload command.

## Shared seam (Wave 0 — landed)

Lead-owned, already compiles:

- `Cargo.toml` — `edition 2024`, `rust-version 1.95`, `license
  PolyForm-Shield-1.0.0`. Required deps: `serde`, `serde_json`, `thiserror`,
  `regex`, `libc`. Feature `proto` adds `prost`, `prost-types`, `flate2`.
- `src/lib.rs` — module tree, `Error`/`Result`, and the shared types every
  lane compiles against: `TickEvent`, `Nanos`, `Millis`, `StatWindow`,
  `Summary`, `SamplerMode`, `SamplerEngine`, `ThreadGrouper`,
  `ThreadSelector`, `CommandRequest`, `CommandReply`, `ReplyLine`, `Tone`,
  `CommandSender`, `TARGET_TPS`, `TICK_BUDGET_MS`.
- `src/error.rs` — the crate error enum.
- Every `mod.rs` (`src/monitor/mod.rs`, `src/sampler/mod.rs`,
  `src/sampler/export/mod.rs`, `src/command/mod.rs`, `src/world/mod.rs`) —
  module declarations only, no logic.
- Empty stub files for every leaf listed below, so `cargo check` is green
  before, during and after each wave.

**Rule.** Workers own only the leaf files listed for their slice. `lib.rs`,
`error.rs`, `Cargo.toml` and all `mod.rs` files are lead-owned. A worker that
needs a new public type adds it in its own file and re-exports nothing; if a
seam type is wrong, that is a lead escalation, not a local edit.

**Frozen signatures** (so lanes never negotiate):

```rust
stats::RollingWindow::new(window: usize) -> Self
stats::RollingWindow::push(&mut self, value: f64)
stats::RollingWindow::mean(&self) -> f64
stats::RollingWindow::summary(&self) -> Summary        // empty => Summary::ZERO
stats::TpsWindow::new(samples: usize, target_tps: u32) -> Self
stats::TpsWindow::add(&mut self, tps: f64, elapsed: Nanos)

tick::TickStatistics::new(target_tps: u32) -> Self
tick::TickStatistics::on_tick(&mut self, event: TickEvent)
tick::TickStatistics::tps(&self, w: StatWindow) -> f64
tick::TickStatistics::duration(&self, w: StatWindow) -> Option<Summary>

format::tps(tps: f64, target_tps: u32) -> ReplyLine
format::durations(s: &Summary, ideal_ms: f64) -> ReplyLine
format::cpu(load: f64) -> ReplyLine
format::ping(ms: f64) -> ReplyLine

monitor::tick::TickMonitor::new(predicate: ReportPredicate, baseline_ticks: u32) -> Self
monitor::tick::TickMonitor::on_tick(&mut self, now: Nanos) -> Option<Report>

sampler::trie::SampleTree::new() -> Self
sampler::trie::SampleTree::insert(&mut self, stack: &[Frame], window: u32, weight: f64)

command::parse::parse(input: &[String]) -> Result<CommandRequest>
```

---

## Wave 1 — Foundations (7 parallel, disjoint slices)

| Slice | Ledger IDs | Owned files | Depends |
| --- | --- | --- | --- |
| **W1-A Rolling statistics** | `stats.rolling_duration`, `stats.percentiles`, `stats.weighted_tps`, `stats.summary_type` | `src/stats.rs` | seam |
| **W1-B Tick windows** | `tick.tps_windows`, `tick.duration_windows`, `tick.event_contract`, `tick.target_budget` | `src/tick.rs` | W1-A (file compiles) |
| **W1-C Formatting** | `format.tps`, `format.durations`, `format.cpu`, `format.units` | `src/format.rs` | seam |
| **W1-D System monitors** | `monitor.cpu.process_system`, `monitor.cpu.rolling`, `monitor.memory.system`, `monitor.disk.usage`, `monitor.net.interfaces` | `src/monitor/{cpu,memory,disk,net}.rs` | W1-A |
| **W1-E Tick monitor** | `monitor.tick.setup_phase`, `monitor.tick.predicates`, `monitor.tick.report`, `monitor.tick.gc_correlation` | `src/monitor/tick.rs` | seam |
| **W1-F Stack trie** | `sampler.trie`, `sampler.window_slices`, `sampler.aggregation` | `src/sampler/trie.rs` | seam |
| **W1-G Command grammar** | `command.arguments`, `command.tabcomplete`, `command.reply_model` | `src/command/parse.rs` | seam |

**Launch order.** Six slices start from the seam at once: A, C, D, E, F, G.
W1-B starts as soon as `src/stats.rs` compiles, because it calls
`RollingWindow`/`TpsWindow` instead of duplicating them — this is the only
intra-wave dependency, and the frozen signatures make it a short hand-off, not
a redesign.

**Tests are part of each slice.** No separate test lane. Inline `#[cfg(test)]`
modules only; `tests/` is reserved for W4-C.

## Wave 2 — Sampler (6 parallel slices)

| Slice | Ledger IDs | Owned files | Depends |
| --- | --- | --- | --- |
| **W2-A Settings, selector, grouper** | `sampler.settings`, `sampler.modes`, `sampler.thread_selector`, `sampler.thread_grouper` | `src/sampler/{settings,threads}.rs` | seam |
| **W2-B Stack sources** | `sampler.stack_source`, `sampler.engine_selection` | `src/sampler/source.rs` | W1-F |
| **W2-C Runner and lifecycle** | `sampler.lifecycle`, `sampler.only_ticks_over`, `sampler.background`, `sampler.container` | `src/sampler/runner.rs` | W2-A, W2-B |
| **W2-D Text/flamegraph exports** | `sampler.export_folded`, `sampler.export_json`, `sampler.export_flamegraph` | `src/sampler/export/{folded,json,flamegraph}.rs` | W1-F |
| **W2-E Spark protobuf export + upload** | `sampler.proto_model`, `sampler.export_proto`, `sampler.upload` | `src/sampler/export/proto.rs` | W1-F, feature `proto` |
| **W2-F Window statistics** | `sampler.window_statistics`, `sampler.gc_baseline` | `src/sampler/windows.rs` | W1-B |

W2-C starts after W2-A and W2-B land; the other four run concurrently.

**W2-B implementation note.** `StackSource` has three impls: `ReplaySource`
(deterministic fixtures, always available, used by every other lane's tests),
`InProcessSource` (behind `cfg(target_os = "linux")`, SIGPROF + `.eh_frame`
design from `docs/perf-platform.md` §1 — start it as a thin iterator over
`/proc/self/task` names plus a documented `todo!()` sampling loop, so the
feature is visible and honestly incomplete rather than faked), and
`PerfScriptSource` (parses `perf script` text; the async-profiler analogue).

## Wave 3 — Health, census, metrics, admin (5 slices, one ordered pair)

| Slice | Ledger IDs | Owned files | Depends |
| --- | --- | --- | --- |
| **W3-A Ping and allocator stats** | `monitor.ping`, `monitor.ping_summary`, `monitor.gc` | `src/monitor/{ping,gc}.rs` | W1-A |
| **W3-B Health report** | `health.report`, `health.upload`, `health.live_dashboard` | `src/health.rs` | W3-C, W1-B/D/E |
| **W3-C World census and hotspots** | `world.counts`, `world.chunks`, `world.regions`, `world.hotspots` | `src/world/census.rs` | seam |
| **W3-D Metric series and tiers** | `metrics.series`, `metrics.tiers` | `src/metrics.rs` | W1-A |
| **W3-E Activity log and heap** | `activity.log`, `heap.summary`, `heap.dump`, `heap.alloc_census` | `src/{activity,heap}.rs` | seam |

W3-B lands after W3-C in the same wave (health embeds the census). A, C, D, E
are fully parallel from the seam.

## Wave 4 — Commands and engine (3 slices)

| Slice | Ledger IDs | Owned files | Depends |
| --- | --- | --- | --- |
| **W4-A Read-only commands** | `commands.tps_cpu`, `commands.health`, `commands.tickmonitor` | `src/command/{tps,health,tickmonitor}.rs` | W1-C, W1-E, W3-B |
| **W4-B Profiler and admin commands** | `commands.profiler`, `commands.gc_heap`, `commands.ping_activity`, `commands.root_dispatch` | `src/command/{profiler,misc}.rs` | W2-C, W3-A, W3-E |
| **W4-C Engine and config** | `engine.orchestrator`, `engine.config` | `src/engine.rs`, `tests/integration.rs` | everything |

`src/command/mod.rs` (lead-owned) holds only the alias table
(`canonical_subcommand`) and the usage line. Routing is
`command::misc::dispatch(engine, request) -> CommandReply`, owned by W4-B and
called by `engine::Engine` (W4-C), so no two slices share a file. W4-A and
W4-B must not edit `mod.rs`; a missing route is a lead escalation.

---

## Gates

Run on `pc-fixe` from the crate root, always with the shared target directory:

```bash
export PATH="$HOME/.cargo/bin:$PATH"
export CARGO_TARGET_DIR=/srv/build/t3-target/spark
cargo check
cargo test
cargo clippy --all-targets -- -D warnings
cargo check --features proto
```

- **Wave gate:** `cargo check && cargo test` green for the whole crate, not
  just the slice. A slice is done when its ledger IDs have tests and the
  entries flip to `done` in one commit.
- **Wave 2 gate additionally:** `cargo check --features proto`.
- **Wave 4 gate additionally:** `tests/integration.rs` drives
  enable → slow ticks → alert → profiler start/stop → export, with the replay
  source only (no network, no live server).
- No `#[ignore]` tests. No network access in tests. No test reads the real
  `/proc` beyond parsing fixtures.

## Integration boundary

- The host server feeds `TickEvent`s, `PauseEvent`s, ping samples, world
  census snapshots and command lines. The crate never owns a socket, a world
  or a thread pool.
- Persistence: anything that must survive a restart is `.hzperf` (Sunrise).
  `sunrise-spark` produces in-memory structs plus explicit export artifacts.
- Spark viewer compatibility is an export target (`sampler.export_proto`),
  tested by decoding the bytes back with `prost`, not by calling the live
  viewer.
- Uploads (`sampler.upload`, `health.upload`) are opt-in, per invocation, and
  never reuse the telemetry consent switches.

## Risks and decisions

1. **Sampling has no JVM equivalent.** The in-process sampler is the one
   genuinely risky piece. Mitigation: the `StackSource` seam plus the replay
   source means every downstream feature (trie, windows, exports, viewer
   proto) is testable and shippable before the signal handler is written.
2. **Spurious parities are worse than gaps.** Allocation profiling, lock
   profiling, GC and HPROF are `platform` in the ledger and must return
   `Error::Unsupported`. Do not emulate them.
3. **Percentiles must match spark exactly** (nearest-rank, `ceil(p*(n-1))`).
   A user comparing `/spark tps` output with the JVM plugin will notice
   interpolated quantiles.
4. **Window sizes are load-bearing.** 200 / 1200 / 6000 duration samples and
   5/10/60/300/900 TPS samples are the visible contract of `/spark tps`.
5. **Tick numbers in alerts are monitor-relative**, not server-relative
   (`TickMonitor.getCurrentTick` subtracts `zeroTick`).
6. **No daemon threads.** The engine owns a single sampler thread and a single
   1 Hz monitor thread, both joined on `disable()`; anything else is a leak the
   host cannot see.

## Definition of done

- `PARITY_LEDGER.toml` at 100% scored coverage: every `todo` becomes `done`,
  every `platform` entry has an `Unsupported` path and a test asserting the
  message.
- `/spark tps`, `/spark tickmonitor`, `/spark profiler start|stop`, `/spark
  health` produce spark-shaped text and, for the profiler, a protobuf the
  upstream viewer accepts.
- One integrated test proves a slow tick is detected, attributed, and exported
  with the replay source.
