//! d3-flame-graph JSON export.
//!
//! Explicit extension: spark's viewer consumes protobuf only. The schema is
//! versioned so CI and offline tooling can rely on it: a root object with
//! metadata plus `{name, value, times, children}` nodes in stable order.

use std::collections::BTreeMap;

use serde::Serialize;

use crate::sampler::trie::{Frame, SampleNode, SampleTree};
use crate::{Error, Result};

/// Schema identifier emitted in every document.
pub const SCHEMA: &str = "sunrise-spark/flamegraph/1";

/// How to render a tree as flame-graph JSON.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct JsonOptions {
    /// Restrict values to one window (`None` sums every window).
    pub window: Option<u32>,
    /// Units of tree time per sample (interval × 1000 for microseconds).
    pub sample_weight: f64,
}

impl Default for JsonOptions {
    fn default() -> Self {
        Self {
            window: None,
            sample_weight: 1.0,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct FlamegraphJson {
    pub schema: &'static str,
    pub window: Option<u32>,
    pub sample_weight: f64,
    pub total: f64,
    pub roots: Vec<JsonNode>,
}

#[derive(Debug, Serialize)]
pub struct JsonNode {
    pub name: String,
    pub value: f64,
    pub times: BTreeMap<u32, f64>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub children: Vec<JsonNode>,
}

/// Renders the tree as pretty JSON. An empty tree renders `roots: []`.
pub fn export(tree: &SampleTree, options: JsonOptions) -> Result<String> {
    if !options.sample_weight.is_finite() || options.sample_weight <= 0.0 {
        return Err(Error::InvalidArgument(format!(
            "invalid JSON sample weight '{}'",
            options.sample_weight
        )));
    }

    let roots: Vec<JsonNode> = tree
        .roots()
        .map(|(thread, root)| JsonNode {
            name: thread.to_owned(),
            value: scaled(time_of(root, options.window), options.sample_weight),
            times: root.times().clone(),
            children: root
                .children()
                .map(|(frame, child)| node(frame_label(frame), child, options))
                .collect(),
        })
        .collect();

    let total: f64 = tree
        .roots()
        .map(|(_, root)| time_of(root, options.window))
        .sum();

    let document = FlamegraphJson {
        schema: SCHEMA,
        window: options.window,
        sample_weight: options.sample_weight,
        total: scaled(total, options.sample_weight),
        roots,
    };

    serde_json::to_string_pretty(&document)
        .map_err(|error| Error::Message(format!("failed to encode flamegraph JSON: {error}")))
}

fn node(name: String, sample: &SampleNode, options: JsonOptions) -> JsonNode {
    JsonNode {
        name,
        value: scaled(time_of(sample, options.window), options.sample_weight),
        times: sample.times().clone(),
        children: sample
            .children()
            .map(|(frame, child)| node(frame_label(frame), child, options))
            .collect(),
    }
}

fn time_of(node: &SampleNode, window: Option<u32>) -> f64 {
    match window {
        Some(window) => node.time(window),
        None => node.total_time(),
    }
}

fn scaled(time: f64, weight: f64) -> f64 {
    time / weight
}

fn frame_label(frame: &Frame) -> String {
    if frame.module.is_empty() {
        frame.symbol.clone()
    } else {
        format!("{}::{}", frame.module, frame.symbol)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    fn tree() -> SampleTree {
        let mut tree = SampleTree::new();
        tree.insert_thread(
            "main",
            &[Frame::new("app", "inner"), Frame::new("app", "outer")],
            0,
            6.0,
        );
        tree.insert_thread("main", &[Frame::new("app", "other")], 0, 4.0);
        tree.insert_thread("worker", &[Frame::new("app", "task")], 1, 3.0);
        tree
    }

    fn parse(options: JsonOptions) -> Value {
        serde_json::from_str(&export(&tree(), options).unwrap()).unwrap()
    }

    #[test]
    fn schema_is_stable() {
        let value = parse(JsonOptions::default());
        assert_eq!(value["schema"], SCHEMA);
        assert_eq!(value["schema"], "sunrise-spark/flamegraph/1");
    }

    #[test]
    fn tree_values_and_children() {
        let value = parse(JsonOptions::default());
        let roots = value["roots"].as_array().unwrap();
        assert_eq!(roots.len(), 2);
        assert_eq!(roots[0]["name"], "main");
        assert_eq!(roots[0]["value"], 10.0);
        assert_eq!(roots[0]["children"].as_array().unwrap().len(), 2);
        assert_eq!(roots[0]["children"][0]["name"], "app::outer");
        assert_eq!(roots[0]["children"][0]["value"], 6.0);
    }

    #[test]
    fn window_times_are_included() {
        let value = parse(JsonOptions {
            window: Some(1),
            ..JsonOptions::default()
        });
        assert_eq!(value["window"], 1);
        let roots = value["roots"].as_array().unwrap();
        assert_eq!(roots[0]["value"], 0.0);
        assert_eq!(roots[1]["value"], 3.0);
        assert_eq!(roots[1]["times"]["1"], 3.0);
    }

    #[test]
    fn metadata_lists_weight_and_total() {
        let value = parse(JsonOptions {
            sample_weight: 2.0,
            ..JsonOptions::default()
        });
        assert_eq!(value["sample_weight"], 2.0);
        assert_eq!(value["total"], 6.5);
        assert_eq!(value["roots"][0]["value"], 5.0);
    }

    #[test]
    fn invalid_weight_errors() {
        for weight in [0.0, -1.0, f64::NAN] {
            let options = JsonOptions {
                sample_weight: weight,
                ..JsonOptions::default()
            };
            assert!(matches!(
                export(&tree(), options),
                Err(Error::InvalidArgument(_))
            ));
        }
    }

    #[test]
    fn empty_tree_has_empty_roots() {
        let value: Value =
            serde_json::from_str(&export(&SampleTree::new(), JsonOptions::default()).unwrap())
                .unwrap();
        assert_eq!(value["roots"].as_array().unwrap().len(), 0);
        assert_eq!(value["total"], 0.0);
    }
}
