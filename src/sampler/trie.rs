//! Stack aggregation trie with per-window sample counts.
//!
//! Ports spark's `ThreadNode`/`StackTraceNode` aggregation and
//! `ProfilingWindowUtils` (`sampler/node/*`, `sampler/window/*`). The sampler
//! thread is the single writer; exports clone a snapshot. Child maps are
//! ordered so an identical input always renders in the same order.

use std::collections::BTreeMap;
use std::sync::OnceLock;

use regex::Regex;

use crate::ThreadGrouper;

/// Duration of one profiling window, in seconds.
pub const WINDOW_SIZE_SECONDS: u64 = 60;
/// Duration of one profiling window, in milliseconds.
pub const WINDOW_SIZE_MILLIS: i64 = WINDOW_SIZE_SECONDS as i64 * 1000;
/// Number of windows retained for continuous profiling (one hour).
pub const HISTORY_SIZE: u32 = 60;
/// Deepest stack spark keeps; deeper frames are dropped on insert.
pub const MAX_STACK_DEPTH: usize = 300;

/// One stack frame, keyed by module + symbol + file + line.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Frame {
    pub module: String,
    pub symbol: String,
    pub file: Option<String>,
    pub line: u32,
}

impl Frame {
    /// A frame with no source location.
    pub fn new(module: impl Into<String>, symbol: impl Into<String>) -> Self {
        Self {
            module: module.into(),
            symbol: symbol.into(),
            file: None,
            line: 0,
        }
    }

    /// Attaches a source file and line.
    pub fn with_location(mut self, file: impl Into<String>, line: u32) -> Self {
        self.file = Some(file.into());
        self.line = line;
        self
    }
}

/// One node in the aggregation trie.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SampleNode {
    frame: Option<Frame>,
    times: BTreeMap<u32, f64>,
    children: BTreeMap<Frame, SampleNode>,
}

impl SampleNode {
    fn with_frame(frame: Frame) -> Self {
        Self {
            frame: Some(frame),
            times: BTreeMap::new(),
            children: BTreeMap::new(),
        }
    }

    /// The frame this node represents, or `None` for a thread root.
    pub fn frame(&self) -> Option<&Frame> {
        self.frame.as_ref()
    }

    /// Per-window inclusive time, in microseconds.
    pub fn times(&self) -> &BTreeMap<u32, f64> {
        &self.times
    }

    /// Inclusive time in one window.
    pub fn time(&self, window: u32) -> f64 {
        self.times.get(&window).copied().unwrap_or(0.0)
    }

    /// Inclusive time summed over every live window.
    pub fn total_time(&self) -> f64 {
        self.times.values().sum()
    }

    /// Windows with recorded time.
    pub fn windows(&self) -> impl Iterator<Item = u32> + '_ {
        self.times.keys().copied()
    }

    /// Children in frame order.
    pub fn children(&self) -> impl Iterator<Item = (&Frame, &SampleNode)> {
        self.children.iter()
    }

    /// Number of direct children.
    pub fn child_count(&self) -> usize {
        self.children.len()
    }

    fn add_time(&mut self, window: u32, weight: f64) {
        *self.times.entry(window).or_insert(0.0) += weight;
    }

    /// Drops windows for which `keep` is false, recursively removing branches
    /// that become empty. Returns whether this node is now empty.
    pub fn prune(&mut self, keep: &impl Fn(u32) -> bool) -> bool {
        self.times.retain(|window, _| keep(*window));
        self.children.retain(|_, child| !child.prune(keep));
        self.times.is_empty() && self.children.is_empty()
    }
}

/// Per-thread (or per-group) aggregation roots.
#[derive(Debug, Clone)]
pub struct SampleTree {
    grouper: ThreadGrouper,
    roots: BTreeMap<String, SampleNode>,
}

impl Default for SampleTree {
    fn default() -> Self {
        Self::new()
    }
}

impl SampleTree {
    /// A tree that groups sampled threads by name.
    pub fn new() -> Self {
        Self {
            grouper: ThreadGrouper::ByName,
            roots: BTreeMap::new(),
        }
    }

    /// A tree using the given thread grouping strategy.
    pub fn with_grouper(grouper: ThreadGrouper) -> Self {
        Self {
            grouper,
            roots: BTreeMap::new(),
        }
    }

    /// The thread grouping strategy.
    pub fn grouper(&self) -> ThreadGrouper {
        self.grouper
    }

    /// Inserts a stack into the unnamed root.
    pub fn insert(&mut self, stack: &[Frame], window: u32, weight: f64) {
        self.insert_thread("", stack, window, weight);
    }

    /// Inserts a stack observed on `thread`, applying the configured grouper.
    ///
    /// Every node on the path, including the thread root, accumulates the full
    /// `weight` as inclusive time. Frames are stored leaf-first.
    pub fn insert_thread(&mut self, thread: &str, stack: &[Frame], window: u32, weight: f64) {
        if stack.is_empty() {
            return;
        }
        let group = group_key(self.grouper, thread);
        let root = self.roots.entry(group).or_default();
        root.add_time(window, weight);

        let mut node = root;
        for frame in stack.iter().rev().take(MAX_STACK_DEPTH) {
            node = node
                .children
                .entry(frame.clone())
                .or_insert_with(|| SampleNode::with_frame(frame.clone()));
            node.add_time(window, weight);
        }
    }

    /// Roots keyed by thread group, in stable order.
    pub fn roots(&self) -> impl Iterator<Item = (&str, &SampleNode)> {
        self.roots.iter().map(|(name, node)| (name.as_str(), node))
    }

    /// The root for one thread group.
    pub fn root(&self, group: &str) -> Option<&SampleNode> {
        self.roots.get(group)
    }

    /// Number of thread-group roots.
    pub fn len(&self) -> usize {
        self.roots.len()
    }

    /// Whether no sample has been inserted.
    pub fn is_empty(&self) -> bool {
        self.roots.is_empty()
    }

    /// Total inclusive time across every root and window.
    pub fn total_time(&self) -> f64 {
        self.roots.values().map(SampleNode::total_time).sum()
    }

    /// Drops windows for which `keep` is false and removes dead branches.
    pub fn prune(&mut self, keep: impl Fn(u32) -> bool) {
        self.roots.retain(|_, root| !root.prune(&keep));
    }

    /// Keeps only the last [`HISTORY_SIZE`] windows relative to `current_window`.
    pub fn prune_history(&mut self, current_window: u32) {
        let oldest = current_window.saturating_sub(HISTORY_SIZE);
        self.prune(|window| window >= oldest);
    }
}

/// Maps a thread name to its group under `grouper`.
pub fn group_key(grouper: ThreadGrouper, thread: &str) -> String {
    match grouper {
        ThreadGrouper::ByName => thread.to_owned(),
        ThreadGrouper::AsOne => "root".to_owned(),
        ThreadGrouper::ByPool => strip_pool_suffix(thread),
    }
}

fn pool_pattern() -> &'static Regex {
    static PATTERN: OnceLock<Regex> = OnceLock::new();
    PATTERN.get_or_init(|| Regex::new(r"^(.*?)[-# ]+(?:\d+|\(#?\d+\))$").expect("valid pool regex"))
}

/// Strips a trailing numeric pool suffix, mirroring spark's `ByPool` pattern.
pub fn strip_pool_suffix(thread: &str) -> String {
    match pool_pattern().captures(thread) {
        Some(captures) => captures[1].trim().to_owned(),
        None => thread.to_owned(),
    }
}

/// Milliseconds since the epoch to a 60 s profiling window.
///
/// Boundaries are offset by a per-process random amount (spark's
/// `WINDOW_ADJUSTMENT_MILLIS`) so servers started together do not all flush at
/// the same instant.
pub fn monotonic_time_to_window(time_ms: i64) -> u32 {
    monotonic_time_to_window_adjusted(time_ms, window_adjustment_millis())
}

/// Like [`monotonic_time_to_window`], with an explicit offset for tests.
pub fn monotonic_time_to_window_adjusted(time_ms: i64, adjustment_ms: i64) -> u32 {
    ((time_ms + adjustment_ms).div_euclid(WINDOW_SIZE_MILLIS)).max(0) as u32
}

fn window_adjustment_millis() -> i64 {
    static ADJUSTMENT: OnceLock<i64> = OnceLock::new();
    *ADJUSTMENT.get_or_init(|| {
        use std::time::{SystemTime, UNIX_EPOCH};
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|elapsed| elapsed.subsec_nanos() as i64)
            .unwrap_or(0);
        let mut state = nanos ^ (std::process::id() as i64 & 0xffff);
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state.rem_euclid(WINDOW_SIZE_MILLIS) - WINDOW_SIZE_MILLIS / 2
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(module: &str, symbol: &str) -> Frame {
        Frame::new(module, symbol)
    }

    #[test]
    fn equal_stacks_merge() {
        let mut tree = SampleTree::new();
        let stack = vec![frame("app", "main"), frame("net", "read")];
        tree.insert(&stack, 10, 500.0);
        tree.insert(&stack, 10, 250.0);

        let root = tree.root("").unwrap();
        assert_eq!(root.child_count(), 1);
        assert!((root.time(10) - 750.0).abs() < 1e-9);
        let (_, leaf) = root.children().next().unwrap();
        assert_eq!(leaf.child_count(), 1);
    }

    #[test]
    fn child_order_is_deterministic() {
        let common = frame("app", "common");
        let mut first = SampleTree::new();
        let mut second = SampleTree::new();
        first.insert(&[frame("z", "z"), common.clone()], 0, 1.0);
        first.insert(&[frame("a", "a"), common.clone()], 0, 1.0);
        second.insert(&[frame("a", "a"), common.clone()], 0, 1.0);
        second.insert(&[frame("z", "z"), common.clone()], 0, 1.0);

        let order = |tree: &SampleTree| -> Vec<String> {
            tree.root("")
                .unwrap()
                .children()
                .next()
                .unwrap()
                .1
                .children()
                .map(|(frame, _)| frame.symbol.clone())
                .collect()
        };
        assert_eq!(order(&first), order(&second));
        assert_eq!(order(&first), vec!["a".to_owned(), "z".to_owned()]);
    }

    #[test]
    fn frame_identity_includes_module() {
        let mut tree = SampleTree::new();
        tree.insert(&[frame("alpha", "run")], 0, 1.0);
        tree.insert(&[frame("beta", "run")], 0, 1.0);
        assert_eq!(tree.root("").unwrap().child_count(), 2);
    }

    #[test]
    fn frame_identity_includes_file_and_line() {
        let mut tree = SampleTree::new();
        tree.insert(&[frame("app", "run").with_location("main.rs", 10)], 0, 1.0);
        tree.insert(&[frame("app", "run").with_location("main.rs", 11)], 0, 1.0);
        assert_eq!(tree.root("").unwrap().child_count(), 2);
    }

    #[test]
    fn sample_lands_in_correct_window() {
        assert_eq!(monotonic_time_to_window_adjusted(0, 0), 0);
        assert_eq!(monotonic_time_to_window_adjusted(59_999, 0), 0);
        assert_eq!(monotonic_time_to_window_adjusted(60_000, 0), 1);
        assert_eq!(monotonic_time_to_window_adjusted(119_999, 0), 1);
        assert_eq!(monotonic_time_to_window_adjusted(120_000, 0), 2);
    }

    #[test]
    fn prune_removes_dead_branches() {
        let mut tree = SampleTree::new();
        tree.insert(&[frame("app", "old")], 0, 10.0);
        tree.insert(&[frame("app", "live")], 5, 20.0);
        tree.prune(|window| window >= 5);

        let root = tree.root("").unwrap();
        assert_eq!(root.child_count(), 1);
        let (frame, _) = root.children().next().unwrap();
        assert_eq!(frame.symbol, "live");
        assert_eq!(root.time(0), 0.0);
    }

    #[test]
    fn prune_history_drops_old_windows() {
        let mut tree = SampleTree::new();
        tree.insert(&[frame("app", "run")], 0, 1.0);
        tree.insert(&[frame("app", "run")], 100, 1.0);
        tree.prune_history(100);
        assert!(tree.total_time() > 0.0);
        assert!(!tree.root("").unwrap().windows().any(|w| w == 0));
    }

    #[test]
    fn inclusive_time_sums_to_total() {
        let mut tree = SampleTree::new();
        let leaf = frame("app", "leaf");
        let caller = frame("app", "caller");
        // Leaf-first stacks: the last frame is the outermost caller.
        tree.insert(&[leaf, caller.clone()], 1, 3.0);
        tree.insert(&[caller], 1, 2.0);

        let root = tree.root("").unwrap();
        assert!((root.time(1) - 5.0).abs() < 1e-9);
        assert!((tree.total_time() - 5.0).abs() < 1e-9);
        let (_, caller_node) = root.children().next().unwrap();
        assert!((caller_node.time(1) - 5.0).abs() < 1e-9);
        let (_, leaf_node) = caller_node.children().next().unwrap();
        assert!((leaf_node.time(1) - 3.0).abs() < 1e-9);
    }

    #[test]
    fn grouping_merges_threads() {
        let mut tree = SampleTree::with_grouper(ThreadGrouper::ByPool);
        let stack = vec![frame("app", "run")];
        tree.insert_thread("worker-1", &stack, 0, 1.0);
        tree.insert_thread("worker-2", &stack, 0, 1.0);
        assert_eq!(tree.len(), 1);
        assert!((tree.root("worker").unwrap().time(0) - 2.0).abs() < 1e-9);
    }

    #[test]
    fn grouping_strips_pool_suffixes() {
        for name in [
            "Test Pool 1",
            "Test Pool - 2",
            "Test Pool - #3",
            "Test Pool (4)",
            "Test Pool - (5)",
            "Test Pool (#6)",
        ] {
            assert_eq!(strip_pool_suffix(name), "Test Pool", "{name}");
        }
        assert_eq!(strip_pool_suffix("main"), "main");
    }

    #[test]
    fn as_one_groups_every_thread() {
        let mut tree = SampleTree::with_grouper(ThreadGrouper::AsOne);
        tree.insert_thread("main", &[frame("app", "run")], 0, 1.0);
        tree.insert_thread("worker", &[frame("app", "other")], 0, 1.0);
        assert_eq!(tree.len(), 1);
        assert_eq!(tree.root("root").unwrap().child_count(), 2);
    }

    #[test]
    fn deep_stack_is_bounded() {
        let mut tree = SampleTree::new();
        let stack: Vec<Frame> = (0..MAX_STACK_DEPTH + 10)
            .map(|index| frame("deep", &format!("f{index}")))
            .collect();
        tree.insert(&stack, 0, 1.0);
        // Only the last MAX_STACK_DEPTH frames survive.
        let (frame, mut node) = tree.root("").unwrap().children().next().unwrap();
        assert_eq!(frame.symbol, stack.last().unwrap().symbol);
        let mut depth = 1;
        while let Some((_, child)) = node.children().next() {
            node = child;
            depth += 1;
        }
        assert_eq!(depth, MAX_STACK_DEPTH);
        assert_eq!(
            node.frame().unwrap().symbol,
            stack[stack.len() - MAX_STACK_DEPTH].symbol
        );
    }
}
