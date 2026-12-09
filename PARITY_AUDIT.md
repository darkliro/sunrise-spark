# lucko/spark Parity Audit for `sunrise-spark`

Upstream oracle: `/tmp/upstream-spark` on `pc-fixe`
(`https://github.com/lucko/spark`, shallow clone of `master`,
commit `2f9add047ecd10fefaba2868489e8d73d5fa5782`, 2026-12-08).
309 Java files, 33,110 lines. GPLv3 (`spark-api` is MIT).

Scope: the feature surface a Rust Minecraft server actually needs — tick
statistics, tick-monitor alerts, CPU/thread sampling with flamegraph output,
chunk/entity census, and the `/spark` command tree. JVM-only machinery is
recorded, given an explicit substitute or dropped; it is never emulated
silently.

---

## 1. Architecture overview

spark is a platform-agnostic core (`spark-common`) with thin adapters
(`spark-bukkit`, `-paper`, `-fabric`, `-forge`, `-neoforge`, `-sponge`,
`-velocity`, `-bungeecord`, `-minecraft`) and a public API module
(`spark-api`, MIT). One `SparkPlugin` per platform supplies the
`SparkPlatform` singleton, which owns:

| Component | Upstream | Observed |
| --- | --- | --- |
| Platform + lifecycle | `common/SparkPlatform.java:70-208` | Constructs all subsystems in `enable()` |
| Tick hooks | `common/tick/{TickHook,TickReporter,SimpleTickReporter}.java` | Callback on tick index, optional per-tick duration |
| Tick statistics | `common/monitor/tick/SparkTickStatistics.java` | TPS + duration rolling averages |
| Tick monitor | `common/monitor/tick/TickMonitor.java` | SETUP → MONITORING state machine |
| System monitors | `common/monitor/{cpu,memory,disk,net,ping,gc}` | 1 Hz polling into rolling averages |
| Sampler | `common/sampler/**` | Two engines, windowed aggregation, protobuf export |
| Metrics series | `common/metric/Metrics.java:41-70` | 1 h retention at 10 s interval |
| Commands | `common/command/**` | 6 modules, custom flag parser, tab completion |
| Viewer/upload | `common/ws/**`, `common/util/BytebinClient` | protobuf upload + websocket live view |
| World census | `common/platform/world/**` | per-chunk entity counts, regions, game rules, data packs |

Design worth copying: measurement, aggregation and formatting are pure Java
classes with no server types. Adapters only answer "what is the tick counter",
"what are the world's chunks", "what threads exist". That maps cleanly onto a
transport-agnostic Rust crate.

---

## 2. Feature-by-feature audit

### 2.1 Rolling statistics

`SparkTickStatistics` keeps two independent rolling families.

**TPS** (`SparkTickStatistics.java:49-70`, `:187-222`). Sampling happens once
per 20 ticks (`TPS_SAMPLE_INTERVAL = 20`, `:49`). Each sample is
`currentTps = TPS_BASE / diff_nanos` with
`TPS_BASE = 1e9 * 20` (`:50`), recorded with its elapsed time into
`TpsRollingAverage` windows of 5, 10, 60, 300 and 900 samples (`:52-56`).
The average is time-weighted, not arithmetic:
`total = Σ(sample_i * time_i)`, `avg = total / Σ(time_i)`
(`:187-222`) — the PaperMC tick-loop formula, pre-seeded with 20 TPS so a
fresh server does not divide by zero. Consequence to preserve: a window that
has only run for 3 s reports the seed value blended with real samples, not the
raw 3 s rate.

**Tick duration** (`:60-62`, `:112-125`). Three `RollingAverage` windows of
200, 1200 and 6000 samples (10 s, 1 min, 5 min at 20 TPS) over the duration
delivered by `TickReporter`. `durationSupported` stays false on platforms
without a per-tick timer, in which case `duration10Sec()` and friends return
null (`:156-176`) rather than zeros. The 10 s window is converted to
`ImmutableDoubleAverageInfo` off-thread before being recorded in metrics
(`:119-122`) because min/median/p95 are O(n log n).

`RollingAverage` (`common/util/RollingAverage.java`) is an `ArrayDeque` with a
running total; `mean/max/min` are O(1)/O(n)/O(n), `percentile(p)` copies and
sorts the window and takes `ceil(p * (n-1))` (`:96-112`) — a nearest-rank
definition, not interpolated. `median()` = `percentile(0.5)` and
`percentile95th()` = `percentile(0.95)` via `ImmutableDoubleAverageInfo`.

### 2.2 Tick monitor (threshold alerts)

`TickMonitor` (`monitor/tick/TickMonitor.java`) is a two-phase state machine:

1. `SETUP` (`:110-172`): the first tick only initialises `lastTickTime`.
   Then each tick's wall duration is fed to a `DoubleSummaryStatistics`
   (`:72`). After 120 ticks (≈6 s) it publishes max/min/average and switches
   to `MONITORING` (`:136-170`).
2. `MONITORING` (`:174-195`): reports a tick when
   `ReportPredicate.shouldReport(duration, duration - avg, 100*(duration-avg)/avg)`
   is true. The message is `Tick #N lasted X ms. (Y% increase from avg)`
   (`:177-192`).

`ReportPredicate` (`monitor/tick/ReportPredicate.java:19-90`) has two:
`PercentageChangeGt(threshold)` (default 100%) and `DurationGt(ms)`. Both
short-circuit when `increaseFromAvg <= 0` (`:56`, `:78`), so a fast tick
is never reported even if the percentage change is large in absolute terms.

A GC notification during `SETUP` zeroes `lastTickTime` so the pause is not
counted in the baseline (`:196-205`); during `MONITORING` it is reported as
`Tick #N included GC lasting X ms (type = ...)`
(`:207-215`). GC correlation is JVM-specific (see §3.3).

### 2.3 CPU, memory, disk, network, ping

- **CPU** (`monitor/cpu/CpuMonitor.java`): a single 1 Hz poller
  (`:62`) feeds six `RollingAverage`s — system and process, each 10 s / 1 min
  / 15 min (`:46-51`). Process load uses `getProcessCpuLoad`, system load
  `getSystemCpuLoad`-equivalent; both are normalised 0.0–1.0 across all cores
  (`:76-83`), so 1.0 means every core busy, not one core.
- **Memory** (`monitor/memory/`): heap/non-heap `MemoryUsage` plus per-pool
  usage, system physical/swap totals (`SystemMemoryInfo.java:58-141`), and a
  10 s allocation-rate estimator (`MemoryMonitor`, `MemoryAllocationInfo`).
- **Disk** (`monitor/disk/DiskUsage.java:31-71`): used/total of the working
  filesystem.
- **Network** (`monitor/net/NetworkMonitor.java`): per-interface byte and
  packet counters into rolling averages; `systemTotals()` and
  `systemAverages()` (`:75-83`).
- **Ping** (`monitor/ping/PingStatistics.java`): a 15-minute window
  (`WINDOW_SIZE_SECONDS = 900`, `:38`) queried every `QUERY_RATE_SECONDS`
  (90 samples, `:39`) over all online players, plus per-player RTT. The
  summary is min/median/p95/max (`PingSummary`).

### 2.4 Sampling engine

Two interchangeable engines (`SamplerType.java`):

- **Async** (`sampler/async/AsyncSampler.java`): JNI binding to
  async-profiler; parses its output; on Windows/macOS falls back to JFR files
  read by `sampler/async/jfr/JfrReader.java`. Requires a native library.
- **Java** (`sampler/java/JavaSampler.java:62-130`): a scheduled task every
  `interval` microseconds calls `ThreadMXBean.dumpAllThreads(false, false)`
  and walks `ThreadInfo.getStackTrace()`. Cheap, allocation-free-ish, but only
  sees Java frames, not native ones.

Both produce the same aggregate: a `ThreadNode` tree of
`StackTraceNode` per frame, with per-time-window sample counts, then serialise
to `SamplerData` protobuf (`spark_sampler.proto:10-110`) and upload it to
`spark.lucko.me` (bytebin), which draws the flame graph.

Three modes (`SamplerMode.java:29-83`): `EXECUTION` (µs → ms, default 4 ms
interval), `ALLOCATION` (bytes, default 512 KiB), `LOCK` (ns → ms, default
10 µs). `LOCK` and `ALLOCATION` are async-profiler only; the Java engine
cannot do them.

Key settings (`SamplerSettings.java:31-63`, `SamplerBuilder.java:39-51`):

| Setting | Semantics |
| --- | --- |
| `interval` | µs (execution/lock) or bytes (allocation) |
| `threadDumper` | ALL / SPECIFIC(name set) / REGEX(case-insensitive patterns) (`ThreadDumper.java:86-241`) |
| `threadGrouper` | BY_NAME / BY_POOL / AS_ONE (`ThreadGrouper.java:82-183`); BY_POOL strips a trailing `-N`, `#N`, ` (N)` via `^(.*?)[-# ]+(?:\d+|\(#?\d+\))$` (`:118`) |
| `autoEndTime` | stop after N s (`completeAfter`) |
| `ticksOver` | only aggregate samples from ticks longer than N ms (Ticked aggregator) |
| `ignoreSleeping` | drop parked threads (execution mode only) |
| `background` | runs unattended; a new start stops it first |

`AbstractSampler` (`:55-183`) owns the future, the window-rotation callback
(`processWindowRotate`, every 60 s — `ProfilingWindowUtils.WINDOW_SIZE_SECONDS
= 60`), live socket fan-out, and `writeMetadataToProto` (`:185-212`).
`SamplerContainer` enforces a single active sampler and supports replacing a
background one. `BackgroundSamplerManager` optionally keeps a rolling history
of 60 windows (`HISTORY_SIZE`, configurable) so `/spark profiler` can show
"what happened just before you asked".

`WindowStatisticsCollector` records, per 60 s window, tick count, TPS, MSPT,
CPU and player count, so the viewer can correlate a spike with a window.

### 2.5 World census and "hotspots"

`WorldInfoProvider` (`platform/world/WorldInfoProvider.java:19-80`) exposes
`pollCounts`, `pollChunks`, `pollGameRules`, `pollDataPacks`. Platform
adapters implement it by reflecting into the server's level/entity sections
(e.g. `spark-fabric/.../PersistentEntitySectionManagerAccessor.java`).

`WorldStatisticsProvider` (`:53-140`) turns that into
`WorldStatistics { entity_counts, worlds[{regions[{chunks[{entity_counts}]}]}] }`
(`spark.proto:156-193`) — i.e. **per-chunk entity counts grouped by region**,
uploaded with the health report and rendered in the viewer.

Important correction to the brief: **upstream spark has no live
"chunk/entity hotspot report"**. There is no ranking by cost, no top-N, no
per-chunk tick attribution. It ships a census, not a hotspot list.
`sunrise-spark` treats the census as parity and the ranking as an explicit
extension (ledger `world.hotspots`).

### 2.6 Metrics and health report

`Metrics` (`metric/Metrics.java:41-70`) records 1 hour at a 10 s interval into
`MetricSeries` (TPS, tick duration, world info, ping, CPU process/system,
heap/non-heap, allocation). `MetricSeries` stores delta-encoded timestamps and
values (`spark.proto:230-233`), which is the right wire shape for a chart.

The health report (`command/modules/HealthModule.java:226-500`) assembles:
TPS, durations, CPU, memory (heap/non-heap/pools), disk, system (OS, CPU,
memory, network), GC statistics, and world census — as text in-game and as
`PlatformStatistics`/`WorldStatistics` protobuf for upload or the live
websocket dashboard (`ws/HealthReportViewerSocket`).

### 2.7 Commands

`/spark` (name from the plugin) dispatches six modules
(`common/command/modules/`):

| Command | Source | Flags |
| --- | --- | --- |
| `profiler` (`sampler`) | `SamplerModule.java:78-...` | subcommands `info`, `start`, `stop`/`upload`, `cancel`, `open`, `trust-viewer`; start flags `--timeout`, `--thread` (repeatable), `--regex`, `--combine-all`, `--not-combined`, `--interval`, `--only-ticks-over`, `--force-java-sampler`, `--alloc`, `--alloc-live-only`, `--lock`, `--ignore-sleeping`; stop flags `--comment`, `--save-to-file` |
| `tps` / `cpu` | `HealthModule.java:127-168` | none; prints TPS 5s/10s/1m/5m/15m, durations min/med/p95/max, CPU system+process |
| `health` | `HealthModule.java:82-300` | `dashboard`, `upload`, `show --memory/--network` |
| `ping` | `HealthModule.java:170-215` | `--player <name>`; else 15 min summary |
| `tickmonitor` | `TickMonitoringModule.java:52-96` | `--threshold <pct>`, `--threshold-tick <ms>`, `--without-gc` |
| `gc` | `GcMonitoringModule.java:66-...` | counts/time per collector since start |
| `gcmonitor` | `GcMonitoringModule.java:140-...` | live GC events |
| `heapsummary` | `HeapAnalysisModule.java:58-66` | `--save-to-file`, `--run-gc-before` |
| `heapdump` | `:67-74` | `--compress`, `--run-gc-before`, `--include-non-live` |
| `activitylog` (`activity`, `log`) | `ActivityLogModule.java:102-...` | `--page N` |

`Arguments` is a hand-written parser: positional list, `--flag value` pairs,
repeatable flags, typed getters returning sentinels (`-1`, empty set) when
absent. Tab completion is declarative per command (`CompletionSupplier`,
`TabCompleter`). Replies go through `CommandResponseHandler` which supports
`reply`, `replyPrefixed`, `broadcastPrefixed` and builds clickable
`Component` links.

---

## 3. Divergences: what cannot be ported as-is

### 3.1 No JVM → no `ThreadMXBean`, no async-profiler, no JFR

There is no portable "give me every thread's stack right now" in Rust. The
honest mapping is a `StackSource` trait with two implementations:

1. **In-process sampler** — the design already specified for Sunrise in
   `docs/perf-platform.md` §1 (`perf/sampler`: SIGPROF/SIGRTMIN per-thread
   timers, `.eh_frame` stack copies, bounded trie). This is the parity
   equivalent of the Java engine and the one we ship.
2. **External `perf script` ingestion** — the dual of async-profiler: run
   `perf record -F N -g -p <pid>`, parse stacks, aggregate identically. Works
   without linking anything into the server.

Consequence: `ALLOCATION` and `LOCK` modes have no generic Rust equivalent
(no allocator hooks by default, no monitor locks). They are recorded as
`platform` in the ledger and must return an explicit `Unsupported` error, not
silently profile execution instead.

### 3.2 No GC, no HPROF

`/spark gc`, `gcmonitor`, `heapsummary`, `heapdump` inspect JVM internals. The
Rust substitutes are allocator-level: resident/virtual memory, allocation
rate, optionally a jemalloc/mimalloc heap profile. Ledger entries
`monitor.gc`, `heap.summary`, `heap.dump` are `platform`; `heap.alloc_census`
is the substitute we actually implement.

### 3.3 GC correlation in the tick monitor

`TickMonitor` listens for GC notifications to explain a long tick. Rust has no
such signal. The hook becomes a generic `LongPause` event the host can publish
(allocator arena refresh, world save, blocking I/O), so the report line becomes
`Tick #N included <cause> lasting X ms` instead of naming a collector.

### 3.4 Protobuf viewer, not JSON

spark emits `SamplerData` protobuf and health `PlatformStatistics` protobuf;
`spark.lucko.me` renders them. There is **no JSON export upstream**. We keep
parity by emitting the same protobuf (feature `proto`) so the existing spark
viewer can open our captures, and add JSON/folded/SVG export as explicit
extensions for offline and CI use.

### 3.5 Clock and tick source

spark reads `System.nanoTime()` and a platform tick counter. In Rust the host
must supply `TickEvent { index, started, duration }`; a monotonic clock is
still read for wall-time sampling, but tick identity comes from the server.
This is the seam that makes the crate testable without a running server.

---

## 4. Overlap with the existing Sunrise perf platform

Sunrise already has a performance platform (`.hzperf` captures, `sunrise-perf`
CLI/MCP, web viewer) specified in `docs/perf-platform.md` of
`sunrise-org/sunrise`: one gzip'd protobuf `Capture`, live-append rules,
`health` tiers (1 s×600, 10 s×360, 60 s×1440, 15 min×672), slow-tick ring,
`sunrise-perf export --pprof|--folded|--perfetto`.

`sunrise-spark` must not become a second capture format:

- Tick TPS/MSPT windows, tick-monitor alerts, health tiers and the census map
  onto `Capture.health`, `Capture.slow` and `Capture.world`; the crate exposes
  plain structs so a host can project them into either `.hzperf` or the spark
  protobuf.
- Sampling reuses the `perf/sampler` producer design rather than inventing a
  third sampling loop.
- The spark viewer path (`SamplerData` protobuf) is an *export target*, not a
  storage contract.

This is a hard boundary: if a future lane needs new persistent state, it goes
into `.hzperf`, not into a `sunrise-spark` file format.

---

## 5. Verified vs assumed

Verified by reading the clone on `pc-fixe` (paths and line numbers above):
TPS sampling interval and weighted formula, duration window sizes, percentile
definition, tick-monitor phases and predicates, GC reset behaviour, CPU poll
rate and averaging windows, ping window, sampler settings/modes/groupers,
window rotation, protobuf message shapes, command names and flags, world
census shape, metrics retention, absence of JSON export and of a hotspot
ranking.

Assumed (not executed): exact async-profiler/JFR behaviour, platform-specific
`WorldInfoProvider` reflection details, the viewer's rendering rules, and the
claim that `spark-common` compiles against current Gradle — none of which
affect the Rust design. No upstream build was run during this audit.
