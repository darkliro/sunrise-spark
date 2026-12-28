# sunrise-spark

Performance diagnostics for [Sunrise](https://github.com/sunrise-org/sunrise) servers, providing TPS/MSPT statistics, tick-monitor alerts, sampling profilers, world census summaries and server health reports.

## What it does

- **Live: TPS and MSPT** — rolling TPS windows (5 s / 10 s / 1 min / 5 min / 15 min) and tick-duration min/median/p95/max/mean summaries (10 s / 1 min / 5 min) with percentiles.
- **Live: Tick monitor** — detects slow ticks against a configurable threshold and reports anomalous ticks with their increase over the average. Alerts are cooldown-throttled and delivered only to operators with the `spark` permission (and logged to console).
- **Host telemetry** — tick stats, memory, world census and recent tick samples come from the SDK 8.2 `ServerMetricsHost` seam; `/spark tps`, `/spark mspt`, `/spark health`, `/spark census` and the admin observability panel render them live.
- **Ping monitor** — player ping samples collected from online players feed `/spark ping` over a 15-minute rolling window.
- **World census hotspots** — per-world chunks, tickets, entities and block entities ranked into hotspots, with totals.
- **No procfs** — CPU, memory and network monitors accept host-fed snapshots; the crate never reads `/proc`.
- **Admin observability panel** — `SparkService::observability_panel()` builds the live `sunrise-spark` panel (TPS/MSPT, memory, chunks/entities, health status, recent tick series and census hotspots) for `AdminConsoleHost` consumers.
- **Awaiting host hooks: Profiler** — the in-process stack-unwinding profiler needs a host stack-source hook; without one it reports an explicit unsupported error instead of pretending to sample. JVM-only allocation/lock engines stay explicitly unsupported.
- **Activity log** — present in the command surface; no events are recorded until profiler hooks land.

## sunrise-plugin-sdk integration

Built against [`sunrise-plugin-sdk`](https://github.com/darkliro/sunrise-plugin-sdk) 8.2.0.

| Item | Value |
|---|---|
| `Plugin` struct | `SparkPlugin` |
| Declared API version | `ApiVersion::new(8, 0)` |
| Registered service | `Arc<SparkService>` (`ctx.register_service`) |
| Commands | `/spark` (alias `/tps`) |
| Sampler task | global fixed-rate task, one tick period, cancelled on disable |
| Monitor task | global fixed-rate poll task, 200 tick period, cancelled on disable |

`Cargo.toml` pins `sunrise-plugin-sdk` to git tag `v8.2.0`; `Cargo.lock` pins the resolved SDK revision. The crate is a `cdylib` + `rlib` and forbids unsafe code (`#![forbid(unsafe_code)]`).

## Commands

The plugin registers `/spark` with `/tps` as an alias. The parser understands these subcommands:

| Command | Description |
|---|---|
| `/spark tps` | Prints TPS over the 5 s / 10 s / 1 min / 5 min / 15 min windows, host tick stats and CPU usage |
| `/spark mspt` | Prints host tick duration percentiles (avg/min/p50/p95/p99/max) and recent tick samples |
| `/spark tickmonitor` | Toggles the slow-tick monitor; `--threshold-tick` sets the threshold |
| `/spark health` / `/spark health show` | Prints the server health report (host memory, census and tick stats) |
| `/spark census` | Prints world chunks, entities, totals and hotspots with host memory |
| `/spark profiler` | Starts, stops, inspects or cancels a sampling profiler |
| `/spark ping` | Reports 15-minute player ping averages (`--player <name>`) |
| `/spark gc` | Reports that GC monitoring is not applicable on this platform |
| `/spark activity` | Lists recorded activity events |
| `/spark heapsummary` / `/spark heapdump` | Returns an explicit unsupported error (JVM-only upstream) |

Players need the `spark` permission to see diagnostics; `/spark tickmonitor` and profiler start/stop/cancel require `spark.profiler`. Console is always allowed.

## Usage

```rust
use sunrise_spark::sdk_plugin::SparkPlugin;

let mut plugin = SparkPlugin::new();
let service = plugin.service();

service.record_tick(sunrise_spark::TickEvent {
    index: 0,
    started: 0,
    duration: Some(50.0),
});
```

The crate is transport-agnostic: a host pushes `TickEvent`s, pause events, ping samples, census snapshots and command lines into the engine and renders returned `CommandReply` values.

## Building

Requires Rust 1.95 and edition 2024. The `sunrise-plugin-sdk` dependency is fetched from its pinned git tag `v8.2.0`; no sibling checkout is required.

```sh
cargo test --locked --all-targets
cargo clippy --locked --all-targets -- -D warnings
```

## Clean-room provenance

Clean-room implementation: zero upstream Java code is copied, translated, linked, or vendored. It is written from public spark documentation and behaviour descriptions. The `PARITY_AUDIT.md`, `PARITY_LEDGER.toml` and `MASTERPLAN.md` files are compatibility checklists, not derived source.

## License

PolyForm Shield License 1.0.0, as declared in `Cargo.toml` and reproduced in [LICENSE](LICENSE). This is a source-available license, not an OSI open-source license.
