//! Thread-stack sampling: settings, thread selection, aggregation trie, sources,
//! the runner, per-window statistics and exports.
//!
//! The trie, the exports and the runner are platform-free; only
//! `source::InProcessSource` needs Linux signals.

pub mod export;
pub mod runner;
pub mod settings;
pub mod source;
pub mod threads;
pub mod trie;
pub mod windows;
