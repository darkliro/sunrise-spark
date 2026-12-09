//! Crate error type.

use thiserror::Error;

/// Every fallible operation in the crate returns this.
///
/// `Unsupported` is the explicit path for JVM-only features (allocation and
/// lock profiling, GC monitoring, heap dumps): the command reports it instead
/// of silently degrading to something that looks like a result.
#[derive(Debug, Error)]
pub enum Error {
    #[error("not supported on this platform: {0}")]
    Unsupported(&'static str),

    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("a profiler is already running")]
    SamplerBusy,

    #[error("no profiler is running")]
    NoSampler,

    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),

    #[error("{0}")]
    Message(String),
}

pub type Result<T> = std::result::Result<T, Error>;
