//! End-to-end lifecycle test for `sunrise-spark` as an SDK 5.0.0 plugin.

use std::sync::Arc;

use sunrise_plugin_sdk::actor::{CommandActor, VecMessageSink};
use sunrise_plugin_sdk::error::SdkResult;
use sunrise_plugin_sdk::live_host::LiveServerHost;
use sunrise_plugin_sdk::manager::{PluginManager, PluginState};
use sunrise_plugin_sdk::plugin::CommandResult;
use sunrise_spark::TickEvent;
use sunrise_spark::sdk_plugin::{PLUGIN_NAME, SparkPlugin, SparkService};

fn dispatch(
    host: &mut LiveServerHost,
    actor: &CommandActor,
    line: &str,
) -> (SdkResult<CommandResult>, Vec<String>) {
    let dispatcher = std::mem::take(host.commands_mut());
    let mut sink = VecMessageSink::new();
    let result = dispatcher.dispatch(actor, host, line, &mut sink);
    *host.commands_mut() = dispatcher;
    (result, sink.messages().to_vec())
}

#[test]
fn spark_plugin_boots_serves_commands_and_tears_down() -> SdkResult<()> {
    let plugin = SparkPlugin::new();
    let service = plugin.service();

    let mut manager = PluginManager::new();
    manager.register(Box::new(plugin))?;

    let mut host = LiveServerHost::new();
    assert_eq!(manager.enable_all(&mut host)?, vec![PLUGIN_NAME]);
    assert_eq!(manager.state(PLUGIN_NAME), Some(&PluginState::Enabled));
    assert_eq!(host.commands().command_count(), 1);
    assert!(host.services().contains::<SparkService>());

    let registered = host.services().require::<SparkService>()?;
    assert!(Arc::ptr_eq(&registered, &service));

    let actor = CommandActor::console();
    for index in 0..400u64 {
        service.record_tick(TickEvent {
            index,
            started: index * 50_000_000,
            duration: Some(50.0),
        });
    }
    assert_eq!(service.ticks_seen(), 400);

    let (result, messages) = dispatch(&mut host, &actor, "/spark tps");
    assert!(
        matches!(result, Ok(CommandResult::Ok(Some(_)))),
        "{result:?}"
    );
    assert_eq!(messages[0], "TPS from last 5s, 10s, 1m, 5m, 15m:");
    assert_eq!(messages[1].matches("20.0").count(), 5, "{messages:?}");

    let (result, messages) = dispatch(&mut host, &actor, "/tps");
    assert!(
        matches!(result, Ok(CommandResult::Ok(Some(_)))),
        "{result:?}"
    );
    assert_eq!(messages[0], "TPS from last 5s, 10s, 1m, 5m, 15m:");

    host.advance_folia(3);
    assert_eq!(service.ticks_seen(), 403);

    let (_, health) = dispatch(&mut host, &actor, "/spark health show");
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

    let (result, messages) = dispatch(&mut host, &actor, "/spark tickmonitor");
    assert!(
        matches!(result, Ok(CommandResult::Ok(Some(_)))),
        "{result:?}"
    );
    assert!(
        messages
            .iter()
            .any(|line| line.contains("Tick monitor started.")),
        "{messages:?}"
    );
    let (_, messages) = dispatch(&mut host, &actor, "/spark tickmonitor");
    assert_eq!(messages, vec!["Tick monitor disabled.".to_owned()]);

    manager.disable_all(&mut host)?;
    assert_eq!(manager.state(PLUGIN_NAME), Some(&PluginState::Disabled));
    assert_eq!(host.commands().command_count(), 0);
    assert_eq!(host.event_bus().listener_count(), 0);
    assert!(!host.services().contains::<SparkService>());
    assert!(host.folia().folia_handle().is_empty());

    host.advance_folia(5);
    assert_eq!(service.ticks_seen(), 403);
    Ok(())
}
