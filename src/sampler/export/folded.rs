//! Folded-stack export (`stack;stack;stack count`) for inferno and CI.
//!
//! This is an explicit extension: upstream spark only exports protobuf. The
//! stack order is caller-first, matching `perf`/inferno folded input, and the
//! count is inclusive sample time divided by the configured sample weight.

use crate::sampler::trie::{Frame, SampleNode, SampleTree};
use crate::{Error, Result};

/// How to render a tree as folded stacks.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FoldedOptions {
    /// Restrict time to one profiling window (`None` sums every window).
    pub window: Option<u32>,
    /// Units of tree time per sample (interval × 1000 for microseconds).
    pub sample_weight: f64,
    /// Prefix each line with its thread-group root.
    pub thread_prefix: bool,
}

impl Default for FoldedOptions {
    fn default() -> Self {
        Self {
            window: None,
            sample_weight: 1.0,
            thread_prefix: true,
        }
    }
}

/// Renders one line per leaf stack. An empty tree renders an empty string.
pub fn export(tree: &SampleTree, options: FoldedOptions) -> Result<String> {
    if !options.sample_weight.is_finite() || options.sample_weight <= 0.0 {
        return Err(Error::InvalidArgument(format!(
            "invalid folded sample weight '{}'",
            options.sample_weight
        )));
    }

    let mut lines = Vec::new();
    for (thread, root) in tree.roots() {
        let mut path = Vec::new();
        if options.thread_prefix && !thread.is_empty() {
            path.push(clean(thread));
        }
        walk(root, &mut path, &mut lines, options);
    }
    Ok(lines.join("\n"))
}

fn walk(node: &SampleNode, path: &mut Vec<String>, lines: &mut Vec<String>, options: FoldedOptions) {
    for (frame, child) in node.children() {
        path.push(frame_label(frame));
        let time = match options.window {
            Some(window) => child.time(window),
            None => child.total_time(),
        };
        if time > 0.0 && child.child_count() == 0 {
            let count = (time / options.sample_weight).round().max(1.0) as u64;
            lines.push(format!("{} {count}", path.join(";")));
        }
        walk(child, path, lines, options);
        path.pop();
    }
}

fn frame_label(frame: &Frame) -> String {
    let label = if frame.module.is_empty() {
        frame.symbol.clone()
    } else {
        format!("{}::{}", frame.module, frame.symbol)
    };
    clean(&label)
}

fn clean(value: &str) -> String {
    value.replace([';', '\n', '\r'], "_")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tree() -> SampleTree {
        let mut tree = SampleTree::new();
        tree.insert_thread(
            "main",
            &[
                Frame::new("app", "inner"),
                Frame::new("app", "outer"),
            ],
            0,
            6.0,
        );
        tree.insert_thread("main", &[Frame::new("app", "other")], 0, 4.0);
        tree.insert_thread("worker", &[Frame::new("app", "task")], 1, 3.0);
        tree
    }

    #[test]
    fn one_line_per_leaf() {
        let output = export(&tree(), FoldedOptions::default()).unwrap();
        let lines: Vec<&str> = output.lines().collect();
        assert_eq!(lines.len(), 3);
    }

    #[test]
    fn thread_prefix_included() {
        let output = export(&tree(), FoldedOptions::default()).unwrap();
        assert!(output.contains("main;app::outer;app::inner 6"), "{output}");
        assert!(output.contains("worker;app::task 3"), "{output}");
    }

    #[test]
    fn thread_prefix_can_be_disabled() {
        let options = FoldedOptions {
            thread_prefix: false,
            ..FoldedOptions::default()
        };
        let output = export(&tree(), options).unwrap();
        assert!(output.contains("app::outer;app::inner 6"), "{output}");
        assert!(!output.contains("main;"), "{output}");
    }

    #[test]
    fn window_filter_selects_time() {
        let options = FoldedOptions {
            window: Some(1),
            ..FoldedOptions::default()
        };
        let output = export(&tree(), options).unwrap();
        assert_eq!(output, "worker;app::task 3");
    }

    #[test]
    fn sample_weight_converts_time_to_counts() {
        let options = FoldedOptions {
            window: Some(0),
            sample_weight: 2.0,
            ..FoldedOptions::default()
        };
        let output = export(&tree(), options).unwrap();
        assert!(output.contains("main;app::outer;app::inner 3"), "{output}");
        assert!(output.contains("main;app::other 2"), "{output}");
    }

    #[test]
    fn invalid_weight_errors() {
        for weight in [0.0, -1.0, f64::NAN] {
            let options = FoldedOptions {
                sample_weight: weight,
                ..FoldedOptions::default()
            };
            assert!(matches!(
                export(&tree(), options),
                Err(Error::InvalidArgument(_))
            ));
        }
    }

    #[test]
    fn semicolons_are_escaped() {
        let mut tree = SampleTree::new();
        tree.insert(&[Frame::new("app", "a;b")], 0, 1.0);
        let output = export(&tree, FoldedOptions::default()).unwrap();
        assert!(output.contains("app::a_b 1"), "{output}");
        assert_eq!(output.matches(';').count(), 1, "{output}");
    }
}
