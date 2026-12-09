//! Export formats for a finished sample tree.
//!
//! `proto` is the parity path: it emits the upstream spark `SamplerData`
//! protobuf so `spark.lucko.me` can open our captures. `folded`, `json` and
//! `flamegraph` are explicit extensions for offline and CI use.

pub mod flamegraph;
pub mod folded;
pub mod json;
pub mod proto;
