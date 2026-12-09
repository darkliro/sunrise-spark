//! Thread-stack sampling: settings, thread selection, aggregation trie, sources,
//! the runner, per-window statistics and exports.
//!
//! The trie, the exports and the runner are platform-free; only
//! `source::InProcessSource` needs Linux signals.

pub mod trie;
