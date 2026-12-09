//! Thread selection and grouping.
//!
//! Ports spark's `ThreadDumper` matching rules and `ThreadGrouper` labels.
//! Rust threads have names and process-local ids, so selection is by name and
//! regex; grouping tracks the ids seen per group for the `(xN)` labels spark
//! adds to `by-pool` and `as-one` output.

use std::collections::{BTreeMap, BTreeSet};

use regex::{Regex, RegexBuilder};

use crate::sampler::trie::group_key;
use crate::{Error, Result, ThreadGrouper, ThreadSelector};

/// A compiled selector. Invalid regexes fail once, at construction.
#[derive(Debug, Clone)]
pub struct ThreadFilter {
    selector: ThreadSelector,
    names: Vec<String>,
    patterns: Vec<Regex>,
}

impl ThreadFilter {
    pub fn new(selector: ThreadSelector) -> Result<Self> {
        let mut names = Vec::new();
        let mut patterns = Vec::new();

        match &selector {
            ThreadSelector::All => {}
            ThreadSelector::Specific(values) => {
                names.extend(values.iter().map(|name| name.to_lowercase()));
            }
            ThreadSelector::Regex(values) => {
                for pattern in values {
                    let regex = RegexBuilder::new(pattern)
                        .case_insensitive(true)
                        .build()
                        .map_err(|error| {
                            Error::InvalidArgument(format!(
                                "invalid thread regex '{pattern}': {error}"
                            ))
                        })?;
                    patterns.push(regex);
                }
            }
        }

        Ok(Self {
            selector,
            names,
            patterns,
        })
    }

    /// The selector this filter was built from.
    pub fn selector(&self) -> &ThreadSelector {
        &self.selector
    }

    /// Whether a thread name passes the selector.
    pub fn includes(&self, thread_name: &str) -> bool {
        match &self.selector {
            ThreadSelector::All => true,
            ThreadSelector::Specific(_) => {
                let lower = thread_name.to_lowercase();
                self.names.iter().any(|name| name == &lower)
            }
            ThreadSelector::Regex(_) => self
                .patterns
                .iter()
                .any(|pattern| pattern.is_match(thread_name)),
        }
    }

    /// Whether the selector deliberately matches nothing (`--thread` with no values).
    pub fn is_empty(&self) -> bool {
        match &self.selector {
            ThreadSelector::All => false,
            ThreadSelector::Specific(names) => names.is_empty(),
            ThreadSelector::Regex(patterns) => patterns.is_empty(),
        }
    }
}

/// The group key for one thread, without touching state.
pub fn group_for(grouper: ThreadGrouper, thread_name: &str) -> String {
    group_key(grouper, thread_name)
}

/// Strips a trailing pool suffix (`worker-3`, `worker #3`, `worker (3)`).
pub fn pool_group(thread_name: &str) -> String {
    crate::sampler::trie::strip_pool_suffix(thread_name)
}

/// Stateful grouper that remembers which threads landed in each group so the
/// display label can include the thread count (`Worker (x4)`, `All (x6)`).
#[derive(Debug, Clone)]
pub struct Grouper {
    grouper: ThreadGrouper,
    seen: BTreeMap<String, BTreeSet<u64>>,
}

impl Grouper {
    pub fn new(grouper: ThreadGrouper) -> Self {
        Self {
            grouper,
            seen: BTreeMap::new(),
        }
    }

    /// Groups a thread and records its id for label counts.
    pub fn group(&mut self, thread_id: u64, thread_name: &str) -> String {
        let group = group_for(self.grouper, thread_name);
        self.seen
            .entry(group.clone())
            .or_default()
            .insert(thread_id);
        group
    }

    /// The spark display label for a group.
    pub fn label(&self, group: &str) -> String {
        match self.grouper {
            ThreadGrouper::ByName => group.to_owned(),
            ThreadGrouper::ByPool => match self.thread_count(group) {
                0 => group.to_owned(),
                count => format!("{group} (x{count})"),
            },
            ThreadGrouper::AsOne => {
                let count = self.seen.get("root").map(BTreeSet::len).unwrap_or(0);
                format!("All (x{count})")
            }
        }
    }

    /// How many distinct threads were recorded in a group.
    pub fn thread_count(&self, group: &str) -> usize {
        self.seen.get(group).map(BTreeSet::len).unwrap_or(0)
    }

    /// Every group seen so far, in stable order.
    pub fn groups(&self) -> impl Iterator<Item = (&str, usize)> {
        self.seen
            .iter()
            .map(|(group, threads)| (group.as_str(), threads.len()))
    }

    pub fn grouper(&self) -> ThreadGrouper {
        self.grouper
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selector_all_includes_everything() {
        let filter = ThreadFilter::new(ThreadSelector::All).unwrap();
        assert!(filter.includes("main"));
        assert!(filter.includes("worker-1"));
        assert!(!filter.is_empty());
    }

    #[test]
    fn specific_is_case_insensitive() {
        let filter = ThreadFilter::new(ThreadSelector::Specific(vec![
            "Main".to_owned(),
            "RENDER".to_owned(),
        ]))
        .unwrap();
        assert!(filter.includes("main"));
        assert!(filter.includes("render"));
        assert!(!filter.includes("worker"));
    }

    #[test]
    fn regex_is_case_insensitive() {
        let filter =
            ThreadFilter::new(ThreadSelector::Regex(vec!["^worker-\\d+$".to_owned()])).unwrap();
        assert!(filter.includes("Worker-12"));
        assert!(!filter.includes("worker-a"));
    }

    #[test]
    fn regex_invalid_is_error() {
        let error = ThreadFilter::new(ThreadSelector::Regex(vec!["(".to_owned()])).unwrap_err();
        assert!(matches!(error, Error::InvalidArgument(_)));
    }

    #[test]
    fn empty_specific_matches_nothing() {
        let filter = ThreadFilter::new(ThreadSelector::Specific(Vec::new())).unwrap();
        assert!(filter.is_empty());
        assert!(!filter.includes("main"));
    }

    #[test]
    fn by_name_grouping() {
        let mut grouper = Grouper::new(ThreadGrouper::ByName);
        assert_eq!(grouper.group(1, "worker-1"), "worker-1");
        assert_eq!(grouper.group(2, "worker-2"), "worker-2");
        assert_eq!(grouper.label("worker-1"), "worker-1");
    }

    #[test]
    fn by_pool_grouping_strips_suffix() {
        for name in [
            "Test Pool 1",
            "Test Pool - 2",
            "Test Pool - #3",
            "Test Pool (4)",
            "Test Pool - (5)",
            "Test Pool (#6)",
        ] {
            assert_eq!(pool_group(name), "Test Pool", "{name}");
        }
        assert_eq!(pool_group("main"), "main");
    }

    #[test]
    fn as_one_grouping_counts_threads() {
        let mut grouper = Grouper::new(ThreadGrouper::AsOne);
        assert_eq!(grouper.group(1, "main"), "root");
        assert_eq!(grouper.group(2, "worker"), "root");
        assert_eq!(grouper.label("root"), "All (x2)");
    }

    #[test]
    fn labels_count_threads() {
        let mut grouper = Grouper::new(ThreadGrouper::ByPool);
        grouper.group(1, "worker-1");
        grouper.group(2, "worker-2");
        assert_eq!(grouper.label("worker"), "worker (x2)");
        assert_eq!(grouper.label("missing"), "missing");
    }
}
