//! Command grammar: positionals, long flags, repeatable flags, tab completion.
//!
//! Ports spark's `Arguments` and `TabCompleter` (`command/Arguments.java`,
//! `command/tabcomplete/*`). spark returns `-1` / empty sets for absent typed
//! flags; here they are `Option` / empty slices and callers apply defaults.

use std::collections::BTreeMap;

use crate::command::canonical_subcommand;
use crate::{CommandRequest, CommandSender, Error, Result};

/// Canonical subcommands listed by `/spark`, in spark's order.
pub const SUBCOMMANDS: &[&str] = &[
    "profiler",
    "tps",
    "mspt",
    "health",
    "census",
    "tickmonitor",
    "ping",
    "gc",
    "heapsummary",
    "heapdump",
    "activity",
];

/// Whether a flag carries a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlagKind {
    /// Presence only (`--lock`, `--upload`).
    Bool,
    /// Requires at least one value token (`--thread`, `--interval`).
    Value,
}

/// Every flag spark's commands accept, with its value behaviour.
pub const FLAGS: &[(&str, FlagKind)] = &[
    ("alloc", FlagKind::Bool),
    ("alloc-live-only", FlagKind::Bool),
    ("cancel", FlagKind::Bool),
    ("combine-all", FlagKind::Bool),
    ("force-java-sampler", FlagKind::Bool),
    ("ignore-sleeping", FlagKind::Bool),
    ("include-non-live", FlagKind::Bool),
    ("info", FlagKind::Bool),
    ("lock", FlagKind::Bool),
    ("memory", FlagKind::Bool),
    ("network", FlagKind::Bool),
    ("not-combined", FlagKind::Bool),
    ("open", FlagKind::Bool),
    ("regex", FlagKind::Bool),
    ("run-gc-before", FlagKind::Bool),
    ("save-to-file", FlagKind::Bool),
    ("separate-parent-calls", FlagKind::Bool),
    ("start", FlagKind::Bool),
    ("stop", FlagKind::Bool),
    ("trust-viewer", FlagKind::Bool),
    ("upload", FlagKind::Bool),
    ("without-gc", FlagKind::Bool),
    ("comment", FlagKind::Value),
    ("compress", FlagKind::Value),
    ("file", FlagKind::Value),
    ("id", FlagKind::Value),
    ("interval", FlagKind::Value),
    ("only-ticks-over", FlagKind::Value),
    ("page", FlagKind::Value),
    ("player", FlagKind::Value),
    ("thread", FlagKind::Value),
    ("threshold", FlagKind::Value),
    ("threshold-tick", FlagKind::Value),
    ("timeout", FlagKind::Value),
];

/// Parses a raw `/spark` invocation with an unprivileged sender.
///
/// Use [`parse_with_sender`] when the host knows who ran the command.
pub fn parse(input: &[String]) -> Result<CommandRequest> {
    parse_with_sender(
        input,
        CommandSender {
            name: "console".to_owned(),
            trusted: false,
        },
    )
}

/// Parses a raw `/spark` invocation.
///
/// `input` starts with the root command (with or without a leading `/`). The
/// first token after the root is the subcommand; later bare tokens are
/// positionals. Long flags keep every occurrence, and a value flag consumes
/// consecutive bare tokens (joined with spaces) as one value.
pub fn parse_with_sender(input: &[String], sender: CommandSender) -> Result<CommandRequest> {
    let Some(root) = input.first() else {
        return Err(Error::InvalidArgument("expected a command".to_owned()));
    };
    let command = root.trim_start_matches('/').to_ascii_lowercase();
    if command.is_empty() {
        return Err(Error::InvalidArgument("expected a command name".to_owned()));
    }

    let rest = &input[1..];
    let mut sub = None;
    let mut positionals = Vec::new();
    let mut flags: BTreeMap<String, Vec<String>> = BTreeMap::new();

    let mut index = 0;
    while index < rest.len() {
        let token = &rest[index];
        let Some(raw_name) = token.strip_prefix("--") else {
            if index == 0 {
                sub = Some(token.to_ascii_lowercase());
            } else {
                positionals.push(token.clone());
            }
            index += 1;
            continue;
        };

        let name = raw_name.to_ascii_lowercase();
        if name.is_empty() {
            return Err(Error::InvalidArgument("empty flag name".to_owned()));
        }
        let kind = flag_kind(&name)
            .ok_or_else(|| Error::InvalidArgument(format!("unknown flag '--{name}'")))?;
        index += 1;

        if kind == FlagKind::Bool {
            flags.entry(name).or_default();
            continue;
        }

        let start = index;
        while index < rest.len() && !rest[index].starts_with("--") {
            index += 1;
        }
        if index == start {
            return Err(Error::InvalidArgument(format!(
                "flag '--{name}' requires a value"
            )));
        }
        flags
            .entry(name)
            .or_default()
            .push(rest[start..index].join(" "));
    }

    Ok(CommandRequest {
        command,
        sub,
        positionals,
        flags,
        sender,
    })
}

fn flag_kind(name: &str) -> Option<FlagKind> {
    FLAGS
        .iter()
        .find(|(known, _)| *known == name)
        .map(|(_, kind)| *kind)
}

/// A typed integer flag; absent yields `None`, non-numeric an error.
///
/// Matches spark's `intFlag`: the value is made absolute before returning.
pub fn int_flag(request: &CommandRequest, name: &str) -> Result<Option<i64>> {
    match request.flag(name) {
        None => Ok(None),
        Some(value) => value
            .parse::<i64>()
            .map(|number| Some(number.abs()))
            .map_err(|_| invalid_number(name, value)),
    }
}

/// A typed floating-point flag; absent yields `None`, non-numeric an error.
pub fn double_flag(request: &CommandRequest, name: &str) -> Result<Option<f64>> {
    match request.flag(name) {
        None => Ok(None),
        Some(value) => value
            .parse::<f64>()
            .map(|number| Some(number.abs()))
            .map_err(|_| invalid_number(name, value)),
    }
}

/// Whether a boolean flag was supplied.
pub fn bool_flag(request: &CommandRequest, name: &str) -> bool {
    request.has_flag(name)
}

fn invalid_number(name: &str, value: &str) -> Error {
    Error::InvalidArgument(format!("invalid number for '--{name}': '{value}'"))
}

/// Completes the arguments that follow the root command.
///
/// With no input it lists every subcommand and flag. A trailing `--partial`
/// completes flag names, excluding flags already used; anything else completes
/// subcommands, excluding ones already typed. Prefix matching ignores case,
/// like spark's `CompletionSupplier.startsWith`.
pub fn complete(input: &[String]) -> Vec<String> {
    if input.is_empty() {
        let mut out: Vec<String> = SUBCOMMANDS.iter().map(|name| (*name).to_owned()).collect();
        out.extend(FLAGS.iter().map(|(name, _)| format!("--{name}")));
        return out;
    }

    let Some(last) = input.last() else {
        return Vec::new();
    };
    let last = last.as_str();
    if let Some(partial) = last.strip_prefix("--") {
        let partial = partial.to_ascii_lowercase();
        let used: Vec<String> = input
            .iter()
            .filter_map(|token| token.strip_prefix("--"))
            .map(|name| name.to_ascii_lowercase())
            .collect();
        return FLAGS
            .iter()
            .filter(|(name, _)| {
                !used.iter().any(|used| used == name) && starts_with_ignore_case(name, &partial)
            })
            .map(|(name, _)| format!("--{name}"))
            .collect();
    }

    SUBCOMMANDS
        .iter()
        .filter(|name| !input.iter().any(|token| token == *name))
        .filter(|name| starts_with_ignore_case(name, last))
        .map(|name| (*name).to_owned())
        .collect()
}

fn starts_with_ignore_case(text: &str, prefix: &str) -> bool {
    text.get(..prefix.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
}

/// Resolves a subcommand alias, re-exported for callers of this module.
pub fn canonical(name: &str) -> Option<&'static str> {
    canonical_subcommand(name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ReplyLine, Tone};

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_owned()).collect()
    }

    #[test]
    fn flag_with_value() {
        let request = parse(&args(&["spark", "tps", "--thread", "main"])).unwrap();
        assert_eq!(request.command, "spark");
        assert_eq!(request.sub.as_deref(), Some("tps"));
        assert_eq!(request.flag("thread"), Some("main"));
    }

    #[test]
    fn flag_value_joins_tokens() {
        let request = parse(&args(&["spark", "tps", "--thread", "main", "netty"])).unwrap();
        assert_eq!(request.flag("thread"), Some("main netty"));
    }

    #[test]
    fn repeatable_flag() {
        let request = parse(&args(&[
            "spark", "tps", "--thread", "main", "--thread", "worker",
        ]))
        .unwrap();
        assert_eq!(request.flag_all("thread").join(","), "main,worker");
        assert_eq!(request.flag("thread"), Some("worker"));
    }

    #[test]
    fn bool_flag_has_no_value() {
        let request = parse(&args(&["spark", "profiler", "start", "--lock"])).unwrap();
        assert_eq!(request.sub.as_deref(), Some("profiler"));
        assert_eq!(request.positionals, vec!["start".to_owned()]);
        assert!(request.has_flag("lock"));
        assert_eq!(request.flag("lock"), None);
    }

    #[test]
    fn missing_value_errors() {
        let error = parse(&args(&["spark", "tps", "--thread"])).unwrap_err();
        assert!(error.to_string().contains("requires a value"), "{error}");
        let error = parse(&args(&["spark", "tps", "--interval", "--lock"])).unwrap_err();
        assert!(error.to_string().contains("requires a value"), "{error}");
    }

    #[test]
    fn unknown_flag_errors() {
        let error = parse(&args(&["spark", "tps", "--nonsense"])).unwrap_err();
        assert!(
            error.to_string().contains("unknown flag '--nonsense'"),
            "{error}"
        );
    }

    #[test]
    fn positional_order() {
        let request = parse(&args(&["spark", "activity", "list", "page"])).unwrap();
        assert_eq!(request.sub.as_deref(), Some("activity"));
        assert_eq!(
            request.positionals,
            vec!["list".to_owned(), "page".to_owned()]
        );
    }

    #[test]
    fn flag_names_are_case_insensitive() {
        let request = parse(&args(&["/spark", "TPS", "--THREAD", "main"])).unwrap();
        assert_eq!(request.command, "spark");
        assert_eq!(request.sub.as_deref(), Some("tps"));
        assert_eq!(request.flag("thread"), Some("main"));
    }

    #[test]
    fn empty_input_errors() {
        assert!(parse(&[]).is_err());
    }

    #[test]
    fn typed_getters() {
        let request = parse(&args(&[
            "spark",
            "profiler",
            "--interval",
            "-40",
            "--timeout",
            "30",
        ]))
        .unwrap();
        assert_eq!(double_flag(&request, "interval").unwrap(), Some(40.0));
        assert_eq!(int_flag(&request, "timeout").unwrap(), Some(30));
        assert_eq!(int_flag(&request, "page").unwrap(), None);
        assert!(!bool_flag(&request, "lock"));
    }

    #[test]
    fn typed_getter_rejects_garbage() {
        let request = parse(&args(&["spark", "tps", "--threshold", "soon"])).unwrap();
        assert!(int_flag(&request, "threshold").is_err());
        assert!(double_flag(&request, "threshold").is_err());
    }

    #[test]
    fn canonical_aliases() {
        assert_eq!(canonical("cpu"), Some("tps"));
        assert_eq!(canonical("sampler"), Some("profiler"));
        assert_eq!(canonical("nope"), None);
    }

    #[test]
    fn completes_subcommands() {
        assert_eq!(complete(&args(&["pro"])), ["profiler"]);
        assert_eq!(complete(&args(&["tick"])), ["tickmonitor"]);
        assert_eq!(complete(&args(&["tps"])), Vec::<String>::new());
    }

    #[test]
    fn excludes_used_flags() {
        let completions = complete(&args(&["--thread", "main", "--"]));
        assert!(!completions.contains(&"--thread".to_owned()));
        assert!(completions.contains(&"--interval".to_owned()));
    }

    #[test]
    fn empty_input_lists_all() {
        let completions = complete(&[]);
        assert_eq!(completions.len(), SUBCOMMANDS.len() + FLAGS.len());
        assert!(completions.contains(&"profiler".to_owned()));
        assert!(completions.contains(&"--thread".to_owned()));
    }

    #[test]
    fn completes_flag_prefix() {
        let completions = complete(&args(&["--thr"]));
        assert_eq!(completions, ["--thread", "--threshold", "--threshold-tick"]);
    }

    #[test]
    fn broadcast_flag_propagates() {
        let mut reply = crate::CommandReply::new();
        reply.line("hello");
        let reply = reply.broadcast();
        assert!(reply.broadcast);
        assert_eq!(reply.into_lines(), ["hello"]);
    }

    #[test]
    fn tone_segments_preserved() {
        let line = ReplyLine::segments(vec![
            ("Tick ".to_owned(), Tone::Gray),
            ("#5".to_owned(), Tone::Gold),
        ]);
        assert_eq!(line.plain(), "Tick #5");
        let ReplyLine::Segments(parts) = &line else {
            panic!("expected segments")
        };
        assert_eq!(parts[1].1, Tone::Gold);
    }
}
