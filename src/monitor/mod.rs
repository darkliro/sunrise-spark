//! Periodic monitors: CPU, memory, disk, network, ping, allocator stats and
//! tick-threshold monitoring.
//!
//! Each monitor is a plain poller that feeds [`crate::stats::RollingWindow`]s;
//! none of them touches a server object graph.

pub mod cpu;
pub mod disk;
pub mod memory;
pub mod net;
pub mod ping;
pub mod tick;
