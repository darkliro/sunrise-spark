//! Stack sources: deterministic replay fixtures, the in-process Linux sampler
//! and `perf script` ingestion.
//!
//! `StackSource` is the seam that lets every downstream feature work before a
//! real signal handler exists. The in-process implementation enumerates
//! threads honestly but cannot unwind stacks yet; it returns an explicit
//! `Unsupported` error rather than fabricating frames.

use std::collections::VecDeque;

use crate::sampler::trie::Frame;
use crate::{Error, Result, SamplerEngine};

/// One thread as reported by a source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadInfo {
    /// Process-local thread id (`/proc/self/task/<tid>`).
    pub id: u64,
    pub name: String,
}

/// One captured stack. Frames are stored leaf-first, matching the trie.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadSample {
    pub thread_id: u64,
    pub thread: String,
    pub stack: Vec<Frame>,
}

impl ThreadSample {
    pub fn new(thread_id: u64, thread: impl Into<String>, stack: Vec<Frame>) -> Self {
        Self {
            thread_id,
            thread: thread.into(),
            stack,
        }
    }
}

/// A source of sampled stacks.
///
/// `sample` returns one stack per call so the host controls the sampling
/// cadence; `Ok(None)` means the source is exhausted (replay) or produced
/// nothing this pass.
pub trait StackSource: Send {
    /// Short engine label used in command replies (`in-process`, `perf`, `replay`).
    fn name(&self) -> &'static str;

    /// Threads currently visible to the source.
    fn threads(&self) -> Result<Vec<ThreadInfo>>;

    /// Captures the next stack, if any.
    fn sample(&mut self) -> Result<Option<ThreadSample>>;
}

/// Deterministic fixture source used by tests and examples.
#[derive(Debug, Clone, Default)]
pub struct ReplaySource {
    samples: VecDeque<ThreadSample>,
}

impl ReplaySource {
    pub fn new(samples: Vec<ThreadSample>) -> Self {
        Self {
            samples: samples.into(),
        }
    }

    /// Wraps plain stacks under a single `main` thread.
    pub fn from_stacks(stacks: Vec<Vec<Frame>>) -> Self {
        Self::new(
            stacks
                .into_iter()
                .map(|stack| ThreadSample::new(1, "main", stack))
                .collect(),
        )
    }

    pub fn remaining(&self) -> usize {
        self.samples.len()
    }
}

impl FromIterator<ThreadSample> for ReplaySource {
    fn from_iter<T: IntoIterator<Item = ThreadSample>>(iter: T) -> Self {
        Self::new(iter.into_iter().collect())
    }
}

impl StackSource for ReplaySource {
    fn name(&self) -> &'static str {
        "replay"
    }

    fn threads(&self) -> Result<Vec<ThreadInfo>> {
        let mut threads: Vec<ThreadInfo> = Vec::new();
        for sample in &self.samples {
            if !threads
                .iter()
                .any(|thread| thread.id == sample.thread_id && thread.name == sample.thread)
            {
                threads.push(ThreadInfo {
                    id: sample.thread_id,
                    name: sample.thread.clone(),
                });
            }
        }
        threads.sort_by_key(|thread| thread.id);
        Ok(threads)
    }

    fn sample(&mut self) -> Result<Option<ThreadSample>> {
        Ok(self.samples.pop_front())
    }
}

/// In-process sampler.
///
/// Thread enumeration reads `/proc/self/task/*/comm` on Linux. Stack capture
/// (SIGPROF + `.eh_frame` unwinding, see `docs/perf-platform.md` §1) is not
/// implemented; the source reports that instead of returning empty stacks.
#[derive(Debug, Clone, Default)]
pub struct InProcessSource {
    threads: Option<Vec<ThreadInfo>>,
}

impl InProcessSource {
    pub fn new() -> Self {
        Self::default()
    }

    /// Builds a source over an explicit thread list (host adapters, tests).
    pub fn from_threads(threads: Vec<ThreadInfo>) -> Self {
        Self {
            threads: Some(threads),
        }
    }
}

impl StackSource for InProcessSource {
    fn name(&self) -> &'static str {
        "in-process"
    }

    fn threads(&self) -> Result<Vec<ThreadInfo>> {
        if let Some(threads) = &self.threads {
            return Ok(threads.clone());
        }
        read_proc_threads()
    }

    fn sample(&mut self) -> Result<Option<ThreadSample>> {
        Err(Error::Unsupported("in-process stack unwinding"))
    }
}

#[cfg(target_os = "linux")]
fn read_proc_threads() -> Result<Vec<ThreadInfo>> {
    let entries = std::fs::read_dir("/proc/self/task")?;
    let mut threads = Vec::new();
    for entry in entries {
        let entry = entry?;
        let Some(id) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<u64>().ok())
        else {
            continue;
        };
        let Ok(contents) = std::fs::read_to_string(entry.path().join("comm")) else {
            continue;
        };
        threads.push(parse_comm(id, &contents));
    }
    threads.sort_by_key(|thread| thread.id);
    Ok(threads)
}

#[cfg(not(target_os = "linux"))]
fn read_proc_threads() -> Result<Vec<ThreadInfo>> {
    Err(Error::Unsupported("in-process thread enumeration"))
}

/// Parses one `/proc/self/task/<tid>/comm` file, newline included.
fn parse_comm(id: u64, contents: &str) -> ThreadInfo {
    ThreadInfo {
        id,
        name: contents.trim().to_owned(),
    }
}

/// Ingests the text output of `perf script`.
#[derive(Debug, Clone, Default)]
pub struct PerfScriptSource {
    samples: VecDeque<ThreadSample>,
}

impl PerfScriptSource {
    /// Parses `perf script` output. Malformed lines are skipped; a well-formed
    /// sample header starts a new stack and indented lines are its frames.
    pub fn parse(text: &str) -> Result<Self> {
        Ok(Self {
            samples: parse_perf_script(text).into(),
        })
    }

    pub fn from_samples(samples: Vec<ThreadSample>) -> Self {
        Self {
            samples: samples.into(),
        }
    }

    pub fn remaining(&self) -> usize {
        self.samples.len()
    }
}

impl StackSource for PerfScriptSource {
    fn name(&self) -> &'static str {
        "perf"
    }

    fn threads(&self) -> Result<Vec<ThreadInfo>> {
        let mut threads: Vec<ThreadInfo> = Vec::new();
        for sample in &self.samples {
            if !threads
                .iter()
                .any(|thread| thread.id == sample.thread_id && thread.name == sample.thread)
            {
                threads.push(ThreadInfo {
                    id: sample.thread_id,
                    name: sample.thread.clone(),
                });
            }
        }
        threads.sort_by_key(|thread| thread.id);
        Ok(threads)
    }

    fn sample(&mut self) -> Result<Option<ThreadSample>> {
        Ok(self.samples.pop_front())
    }
}

fn parse_perf_script(text: &str) -> Vec<ThreadSample> {
    let mut samples = Vec::new();
    let mut current: Option<(u64, String, Vec<Frame>)> = None;

    let flush = |current: &mut Option<(u64, String, Vec<Frame>)>,
                 samples: &mut Vec<ThreadSample>| {
        if let Some((thread_id, thread, stack)) = current.take()
            && !stack.is_empty()
        {
            samples.push(ThreadSample {
                thread_id,
                thread,
                stack,
            });
        }
    };

    for line in text.lines() {
        if line.trim().is_empty() {
            continue;
        }
        if line.starts_with(' ') || line.starts_with('\t') {
            if let Some((_, _, stack)) = current.as_mut()
                && let Some(frame) = parse_frame(line)
            {
                stack.push(frame);
            }
        } else {
            flush(&mut current, &mut samples);
            if let Some((id, name)) = parse_header(line) {
                current = Some((id, name, Vec::new()));
            }
        }
    }
    flush(&mut current, &mut samples);
    samples
}

fn parse_header(line: &str) -> Option<(u64, String)> {
    let mut parts = line.split_whitespace();
    let comm = parts.next()?;
    let pid_tid = parts.next()?;
    let tid = match pid_tid.split_once('/') {
        Some((_, tid)) => tid,
        None => pid_tid,
    };
    let id = tid.parse::<u64>().ok()?;
    Some((id, comm.to_owned()))
}

fn parse_frame(line: &str) -> Option<Frame> {
    let trimmed = line.trim();
    let mut parts = trimmed.splitn(2, char::is_whitespace);
    let address = parts.next()?;
    if address.is_empty() {
        return None;
    }
    let rest = parts.next()?.trim();
    if rest.is_empty() {
        return None;
    }

    let (symbol_part, module) = match rest.rfind(" (") {
        Some(index) if rest.ends_with(')') => {
            let module = &rest[index + 2..rest.len() - 1];
            (
                rest[..index].trim(),
                if module.is_empty() {
                    None
                } else {
                    Some(module.to_owned())
                },
            )
        }
        _ => (rest, None),
    };

    let symbol = symbol_part
        .split("+0x")
        .next()
        .unwrap_or(symbol_part)
        .trim();
    if symbol.is_empty() {
        return None;
    }

    Some(Frame {
        module: module.unwrap_or_default(),
        symbol: symbol.to_owned(),
        file: None,
        line: 0,
    })
}

/// Chooses between the in-process and external engines.
///
/// The in-process engine is preferred; external `perf` ingestion is the
/// explicit fallback. `force` turns a missing preferred engine into an error
/// instead of a silent switch, matching spark's `--force-java-sampler`.
pub fn select_source(
    preference: SamplerEngine,
    force: bool,
    in_process_available: bool,
    external_available: bool,
) -> Result<SamplerEngine> {
    let available = |engine: SamplerEngine| match engine {
        SamplerEngine::InProcess => in_process_available,
        SamplerEngine::External => external_available,
    };

    if force {
        return if available(preference) {
            Ok(preference)
        } else {
            Err(unsupported(preference))
        };
    }

    if available(preference) {
        return Ok(preference);
    }

    let fallback = match preference {
        SamplerEngine::InProcess => SamplerEngine::External,
        SamplerEngine::External => SamplerEngine::InProcess,
    };
    if available(fallback) {
        return Ok(fallback);
    }
    Err(unsupported(preference))
}

fn unsupported(engine: SamplerEngine) -> Error {
    match engine {
        SamplerEngine::InProcess => Error::Unsupported("in-process stack sampling"),
        SamplerEngine::External => Error::Unsupported("external perf ingestion"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PERF_SCRIPT: &str = "\
java 4242/4242 [002] 1234.567890: 100000 cpu-clock:
        ffffffff8100abcd native_loop+0x1c ([kernel.kallsyms])
        7f2a1b2c3d4e com/example/Server.tick(Server.java:42) (/tmp/perf-4242.map)
java 4242/4242 [002] 1234.568890: 100000 cpu-clock:
        7f2a1b2c3d4e com/example/Server.tick(Server.java:42) (/tmp/perf-4242.map)
        7f2a1b2c3d4e com/example/Server.run(Server.java:10) (/tmp/perf-4242.map)
worker 4243/4243 [003] 1234.569890: 100000 cpu-clock:
        ffffffff8100beef idle ([kernel.kallsyms])
";

    #[test]
    fn replay_source_yields_samples_in_order() {
        let stack = vec![Frame::new("app", "run")];
        let mut source = ReplaySource::from_stacks(vec![stack.clone(), stack.clone()]);
        assert_eq!(source.remaining(), 2);
        assert_eq!(source.sample().unwrap().unwrap().stack, stack);
        assert_eq!(source.sample().unwrap().unwrap().stack, stack);
        assert!(source.sample().unwrap().is_none());
        assert_eq!(source.remaining(), 0);
    }

    #[test]
    fn replay_source_reports_threads() {
        let source = ReplaySource::new(vec![
            ThreadSample::new(2, "worker", vec![Frame::new("app", "work")]),
            ThreadSample::new(1, "main", vec![Frame::new("app", "run")]),
        ]);
        let threads = source.threads().unwrap();
        assert_eq!(
            threads,
            vec![
                ThreadInfo {
                    id: 1,
                    name: "main".to_owned()
                },
                ThreadInfo {
                    id: 2,
                    name: "worker".to_owned()
                }
            ]
        );
    }

    #[test]
    fn perf_script_parses_threads_and_stacks() {
        let source = PerfScriptSource::parse(PERF_SCRIPT).unwrap();
        assert_eq!(source.remaining(), 3);
        let threads = source.threads().unwrap();
        assert_eq!(threads.len(), 2);
        assert_eq!(threads[0].name, "java");
        assert_eq!(threads[1].name, "worker");
    }

    #[test]
    fn perf_script_frame_module_and_location() {
        let mut source = PerfScriptSource::parse(PERF_SCRIPT).unwrap();
        let first = source.sample().unwrap().unwrap();
        assert_eq!(first.thread_id, 4242);
        assert_eq!(first.stack.len(), 2);
        assert_eq!(first.stack[0].symbol, "native_loop");
        assert_eq!(first.stack[0].module, "[kernel.kallsyms]");
        assert_eq!(first.stack[1].module, "/tmp/perf-4242.map");
        assert_eq!(
            first.stack[1].symbol,
            "com/example/Server.tick(Server.java:42)"
        );
    }

    #[test]
    fn perf_script_skips_malformed_lines() {
        let text = "not a header\n        orphan frame\n";
        let source = PerfScriptSource::parse(text).unwrap();
        assert_eq!(source.remaining(), 0);
    }

    #[test]
    fn in_process_reads_fixture_comm() {
        assert_eq!(
            parse_comm(7, "main\n"),
            ThreadInfo {
                id: 7,
                name: "main".to_owned()
            }
        );
    }

    #[test]
    fn in_process_sampling_is_unsupported() {
        let mut source = InProcessSource::new();
        let error = source.sample().unwrap_err();
        assert!(matches!(
            error,
            Error::Unsupported("in-process stack unwinding")
        ));
    }

    #[test]
    fn source_selection_prefers_in_process() {
        assert_eq!(
            select_source(SamplerEngine::InProcess, false, true, true).unwrap(),
            SamplerEngine::InProcess
        );
        assert_eq!(
            select_source(SamplerEngine::External, false, true, true).unwrap(),
            SamplerEngine::External
        );
    }

    #[test]
    fn source_selection_falls_back_to_external() {
        assert_eq!(
            select_source(SamplerEngine::InProcess, false, false, true).unwrap(),
            SamplerEngine::External
        );
        assert_eq!(
            select_source(SamplerEngine::External, false, true, false).unwrap(),
            SamplerEngine::InProcess
        );
    }

    #[test]
    fn source_selection_rejects_missing() {
        assert!(matches!(
            select_source(SamplerEngine::InProcess, false, false, false),
            Err(Error::Unsupported("in-process stack sampling"))
        ));
        assert!(matches!(
            select_source(SamplerEngine::External, false, false, false),
            Err(Error::Unsupported("external perf ingestion"))
        ));
    }

    #[test]
    fn forced_source_requires_availability() {
        assert!(select_source(SamplerEngine::External, true, true, false).is_err());
        assert_eq!(
            select_source(SamplerEngine::External, true, true, true).unwrap(),
            SamplerEngine::External
        );
    }
}
