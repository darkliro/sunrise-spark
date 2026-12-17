# sunrise-spark

Performance diagnostics for [Sunrise](https://github.com/sunrise-org/sunrise) servers, providing TPS/MSPT statistics, tick-monitor alerts, sampling profilers, world census summaries and server health reports.

## What it does

- **TPS and MSPT** — rolling TPS windows (5 s / 10 s / 1 min / 5 min / 15 min) and tick-duration min/median/p95/max/mean summaries (10 s / 1 min / 5 min) with percentiles.
- **Tick monitor** — detects slow ticks against a configurable threshold and reports anomalous ticks with their increase over the average.
- **Health report** — combines TPS, memory, CPU, disk, GC, ping and network monitors into a human-readable report.
- **Profiler** — execution sampling with in-process or external stack sources, grouping by thread name, pool or as one, and explicit unsupported errors for JVM-only allocation/lock engines.
- **World census** — chunk and entity hotspot breakdowns for modded and vanilla worlds.
- **Activity log** — records profiler and diagnostic activity.

## sunrise-plugin-sdk integration

Built against [`sunrise-plugin-sdk`](https://github.com/darkliro/sunrise-plugin-sdk) 8.1.2.

| Item | Value |
|---|---|
| `Plugin` struct | `SparkPlugin` |
| Declared API version | `ApiVersion::new(8, 0)` |
| Registered service | `Arc<SparkService>` (`ctx.register_service`) |
| Commands | `/spark` (alias `/tps`) |
| Sampler task | global fixed-rate task, one tick period, cancelled on disable |

`Cargo.toml` pins `sunrise-plugin-sdk` to git tag `v8.1.2`; `Cargo.lock` pins the resolved SDK revision. The crate is a `cdylib` + `rlib` and forbids unsafe code (`#![forbid(unsafe_code)]`).

## Commands

The plugin registers `/spark` with `/tps` as an alias. The parser understands these subcommands:

| Command | Description |
|---|---|
| `/spark tps` | Prints TPS over the 5 s / 10 s / 1 min / 5 min / 15 min windows and MSPT percentiles |
| `/spark tickmonitor` | Toggles the slow-tick monitor; `--threshold-tick` sets the threshold |
| `/spark health` / `/spark health show` | Prints the server health report |
| `/spark profiler` | Starts, stops, inspects or cancels a sampling profiler |
| `/spark ping` | Reports ping statistics |
| `/spark gc` | Reports that GC monitoring is not applicable on this platform |
| `/spark activity` | Lists recorded activity events |
| `/spark heapsummary` / `/spark heapdump` | Returns an explicit unsupported error (JVM-only upstream) |

Players need the `spark` permission; trusted profiler operations require `spark.profiler`. Console is allowed.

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

Requires Rust 1.95 and edition 2024. The `sunrise-plugin-sdk` dependency is fetched from its pinned git tag `v8.1.2`; no sibling checkout is required.

```sh
cargo test --locked --all-targets
cargo clippy --locked --all-targets -- -D warnings
```

## Clean-room provenance

Clean-room implementation: zero upstream Java code is copied, translated, linked, or vendored. It is written from public spark documentation and behaviour descriptions. The `PARITY_AUDIT.md`, `PARITY_LEDGER.toml` and `MASTERPLAN.md` files are compatibility checklists, not derived source.

## License

PolyForm Shield License 1.0.0, as declared in `Cargo.toml` and reproduced in [LICENSE](LICENSE). This is a source-available license, not an OSI open-source license.
