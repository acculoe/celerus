// Copyright 2026 Acculoe Futureworks
// Licensed under the Apache License, Version 2.0

use crate::cache::{ActionCache, CachedOutcome, WorkspaceIndex};
use crate::config::{CelerusConfig, TaskConfig};
use crate::history::{HistoryStore, RunRecord, git_changed_files};
use crate::psi::{PsiScheduler, ThrottleState, sample_system_pressure};
use crate::sandbox::{
    build_direct_command, build_sandboxed_command, bwrap_available, terminate_process_group,
};
use colored::Colorize;
use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const PSI_SAMPLE_INTERVAL: Duration = Duration::from_millis(100);

#[derive(Debug, Clone)]
pub struct RunOptions {
    pub tasks: Vec<String>,
    pub no_cache: bool,
    pub max_jobs: Option<usize>,
    pub fail_fast: Option<bool>,
    pub sandbox: Option<bool>,
    pub stream: Option<bool>,
    pub verbose: bool,
    pub json: bool,
    pub cancelled: Arc<AtomicBool>,
}

struct WorkerOutcome {
    result: TaskResult,
    cancelled_by_fail_fast: bool,
    streamed: bool,
}

struct SpawnContext {
    root: PathBuf,
    use_sandbox: bool,
    stream_live: bool,
    user_cancelled: Arc<AtomicBool>,
    worker_cancel: Arc<AtomicBool>,
    io_lock: Arc<Mutex<()>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TaskResult {
    pub name: String,
    pub digest: String,
    pub exit_code: i32,
    pub duration_ms: u64,
    pub cached: bool,
    pub flaked: bool,
    pub timed_out: bool,
    pub stdout: String,
    pub stderr: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct RunReport {
    pub results: Vec<TaskResult>,
    pub total_ms: u64,
    pub total_us: u64,
    pub cache_hits: usize,
    pub failed: usize,
    pub skipped: usize,
    pub throttle_events: usize,
    pub interrupted: bool,
}

static CTRLC_INSTALLED: AtomicBool = AtomicBool::new(false);

fn ensure_ctrlc_handler(cancelled: &Arc<AtomicBool>) {
    if !CTRLC_INSTALLED.swap(true, Ordering::Relaxed) {
        let flag = Arc::clone(cancelled);
        let _ = ctrlc::set_handler(move || {
            flag.store(true, Ordering::Relaxed);
        });
    }
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

pub fn execute(root: &Path, cfg: &CelerusConfig, opts: &RunOptions) -> Result<RunReport, String> {
    let start = Instant::now();
    let selected = cfg.select_tasks(&opts.tasks)?;
    let selected_set: HashSet<String> = selected.iter().cloned().collect();

    let cache = ActionCache::open(root)?;
    let mut index = WorkspaceIndex::open(root);
    let mut history: Option<HistoryStore> = None;

    let configured_max = opts.max_jobs.unwrap_or(cfg.engine.max_jobs);
    let fail_fast = opts.fail_fast.unwrap_or(cfg.engine.fail_fast);
    let global_sandbox = opts.sandbox.unwrap_or(cfg.engine.sandbox);
    let global_stream = opts.stream.unwrap_or(cfg.engine.stream);
    let io_lock = Arc::new(Mutex::new(()));
    let worker_cancel = Arc::new(AtomicBool::new(false));

    // Only probe `bwrap --version` when at least one task actually requests sandboxing.
    let sandbox_requested = global_sandbox
        || selected
            .iter()
            .any(|name| cfg.tasks[name].sandbox == Some(true));
    let has_bwrap = if sandbox_requested {
        bwrap_available()
    } else {
        false
    };
    if global_sandbox && !has_bwrap && !opts.json {
        eprintln!(
            "{} --sandbox requested but `bwrap` was not found; falling back to direct execution",
            "warn:".yellow().bold()
        );
    }

    let mut scheduler = PsiScheduler::new(configured_max, cfg.engine.min_free_mem_mb);
    let mut last_psi_sample: Option<Instant> = None;

    if !opts.json {
        println!(
            "{} running {} task(s) | max_jobs={}",
            "celerus".cyan().bold(),
            selected.len(),
            scheduler.max_jobs,
        );
    }

    // Lazily populated on first cache miss so 100%-cached runs avoid spawning `git status`
    // and querying SQLite PTS history.
    let mut changed_files: Option<Vec<String>> = None;
    let mut scores: Option<HashMap<String, f64>> = None;

    let mut pending: HashSet<String> = selected_set;
    let mut completed: HashMap<String, TaskResult> = HashMap::new();
    let mut running: HashSet<String> = HashSet::new();
    let mut results: Vec<TaskResult> = Vec::new();
    let mut pending_records: Vec<RunRecord> = Vec::with_capacity(selected.len());
    let mut ready_digests: HashMap<String, String> = HashMap::new();
    let mut cache_hits = 0usize;
    let mut failed = 0usize;
    let mut throttle_events = 0usize;
    let mut wrote_cache = false;
    let mut aborted = false;

    let (tx, rx) = mpsc::channel::<WorkerOutcome>();

    let handle_finished = |outcome: WorkerOutcome,
                           history: &Option<HistoryStore>,
                           cache: &ActionCache,
                           index: &mut WorkspaceIndex,
                           completed: &mut HashMap<String, TaskResult>,
                           results: &mut Vec<TaskResult>,
                           pending_records: &mut Vec<RunRecord>,
                           failed: &mut usize,
                           wrote_cache: &mut bool,
                           aborted: &mut bool| {
        if outcome.cancelled_by_fail_fast {
            // Cancelled in-flight sibling after another task tripped fail_fast:
            // leave it out of `results` and `history` so it counts cleanly as skipped.
            return;
        }
        let mut res = outcome.result;
        if !res.cached {
            if let Some(hist) = history.as_ref() {
                res.flaked =
                    res.flaked || hist.is_flake_transition(&res.name, &res.digest, res.exit_code);
            }
            pending_records.push(RunRecord {
                task: res.name.clone(),
                digest: res.digest.clone(),
                exit_code: res.exit_code,
                duration_ms: res.duration_ms,
                cached: false,
                timestamp: unix_now(),
            });
        }

        if res.exit_code == 0 {
            let task_cfg = &cfg.tasks[&res.name];
            if task_cfg.cache && !res.cached {
                let artifacts = cache
                    .capture_outputs_indexed(root, &res.name, &task_cfg.outputs, Some(index))
                    .unwrap_or_default();
                if cache
                    .put(&CachedOutcome {
                        digest: res.digest.clone(),
                        task: res.name.clone(),
                        exit_code: 0,
                        stdout: res.stdout.clone(),
                        stderr: res.stderr.clone(),
                        duration_ms: res.duration_ms,
                        timestamp: unix_now(),
                        artifacts,
                    })
                    .is_ok()
                {
                    *wrote_cache = true;
                }
            }
            if !opts.json {
                let _guard = io_lock.lock();
                print_task_line(&res, opts.verbose && !outcome.streamed);
            }
        } else {
            *failed += 1;
            if !opts.json {
                let _guard = io_lock.lock();
                print_task_line(&res, !outcome.streamed);
            }
            if fail_fast {
                *aborted = true;
                worker_cancel.store(true, Ordering::Relaxed);
            }
        }

        completed.insert(res.name.clone(), res.clone());
        results.push(res);
    };

    while !pending.is_empty() || !running.is_empty() {
        while let Ok(outcome) = rx.try_recv() {
            running.remove(&outcome.result.name);
            handle_finished(
                outcome,
                &history,
                &cache,
                &mut index,
                &mut completed,
                &mut results,
                &mut pending_records,
                &mut failed,
                &mut wrote_cache,
                &mut aborted,
            );
        }

        if opts.cancelled.load(Ordering::Relaxed) {
            aborted = true;
            worker_cancel.store(true, Ordering::Relaxed);
        }

        if aborted {
            if running.is_empty() {
                break;
            }
            if let Ok(outcome) = rx.recv_timeout(Duration::from_millis(50)) {
                running.remove(&outcome.result.name);
                handle_finished(
                    outcome,
                    &history,
                    &cache,
                    &mut index,
                    &mut completed,
                    &mut results,
                    &mut pending_records,
                    &mut failed,
                    &mut wrote_cache,
                    &mut aborted,
                );
            }
            continue;
        }

        // Remove any tasks blocked by a failed upstream dependency.
        let blocked_by_failure: Vec<String> = pending
            .iter()
            .filter(|name| {
                let task = &cfg.tasks[*name];
                task.deps
                    .iter()
                    .any(|dep| completed.get(dep).is_some_and(|r| r.exit_code != 0))
            })
            .cloned()
            .collect();
        for name in blocked_by_failure {
            pending.remove(&name);
        }

        // Fast-path inline resolution for ready cache hits so multi-level cached DAGs
        // complete in a single tight pass with zero channel round-trips or sleeps.
        let mut uncached_ready: Vec<(String, String, bool)> = Vec::new();
        let mut resolved_cache_hit = true;
        while resolved_cache_hit && !aborted {
            resolved_cache_hit = false;
            let mut ready: Vec<String> = pending
                .iter()
                .filter(|name| {
                    let task = &cfg.tasks[*name];
                    task.deps
                        .iter()
                        .all(|dep| completed.get(dep).is_some_and(|r| r.exit_code == 0))
                })
                .cloned()
                .collect();
            ready.sort();

            uncached_ready.clear();
            for name in ready {
                let task = &cfg.tasks[&name];
                let use_sandbox = task.sandbox.unwrap_or(global_sandbox) && has_bwrap;
                let digest = if let Some(existing) = ready_digests.get(&name) {
                    existing.clone()
                } else {
                    let dep_digests: Vec<(String, String)> = task
                        .deps
                        .iter()
                        .filter_map(|d| completed.get(d).map(|r| (d.clone(), r.digest.clone())))
                        .collect();
                    let d = ActionCache::compute_digest_indexed(
                        &mut index,
                        &name,
                        task,
                        &dep_digests,
                        use_sandbox,
                    )?;
                    ready_digests.insert(name.clone(), d.clone());
                    d
                };

                if task.is_group() {
                    pending.remove(&name);
                    ready_digests.remove(&name);
                    let res = TaskResult {
                        name: name.clone(),
                        digest,
                        exit_code: 0,
                        duration_ms: 0,
                        cached: false,
                        flaked: false,
                        timed_out: false,
                        stdout: String::new(),
                        stderr: String::new(),
                    };
                    if !opts.json {
                        let _guard = io_lock.lock();
                        println!(
                            "  [{}] {:<24} {}",
                            "GROUP ".green().bold(),
                            name.bold(),
                            "<1ms".dimmed()
                        );
                    }
                    completed.insert(name, res.clone());
                    results.push(res);
                    resolved_cache_hit = true;
                    continue;
                }

                if !opts.no_cache
                    && task.cache
                    && let Some(hit) = cache.get(&digest)
                    && cache
                        .restore_outputs_indexed(root, &hit.artifacts, Some(&mut index))
                        .unwrap_or(false)
                {
                    pending.remove(&name);
                    ready_digests.remove(&name);
                    cache_hits += 1;
                    let res = TaskResult {
                        name: name.clone(),
                        digest,
                        exit_code: hit.exit_code,
                        duration_ms: 0,
                        cached: true,
                        flaked: false,
                        timed_out: false,
                        stdout: hit.stdout,
                        stderr: hit.stderr,
                    };
                    if !opts.json {
                        let _guard = io_lock.lock();
                        print_task_line(&res, opts.verbose);
                    }
                    completed.insert(name, res.clone());
                    results.push(res);
                    resolved_cache_hit = true;
                    continue;
                }

                uncached_ready.push((name, digest, use_sandbox));
            }
        }

        if pending.is_empty() && running.is_empty() {
            break;
        }

        let mut spawned_any = false;
        if !uncached_ready.is_empty() {
            // Rate-limit `/proc/pressure` sampling to at most once per 100ms.
            let should_sample =
                last_psi_sample.is_none_or(|last| last.elapsed() >= PSI_SAMPLE_INTERVAL);
            if should_sample {
                let pressure = sample_system_pressure();
                let state = scheduler.evaluate(pressure);
                last_psi_sample = Some(Instant::now());
                if state != ThrottleState::Healthy && !running.is_empty() {
                    throttle_events += 1;
                }
            }

            // Lazily install Ctrl+C handler, SQLite history, git changed files, and PTS scores only on cache misses.
            ensure_ctrlc_handler(&opts.cancelled);
            if history.is_none() {
                history = Some(HistoryStore::open(root)?);
            }
            if changed_files.is_none() {
                changed_files = Some(git_changed_files(root));
            }
            if scores.is_none() {
                scores = Some(
                    if cfg.engine.predictive_ordering && uncached_ready.len() > 1 {
                        history
                            .as_ref()
                            .map(|h| {
                                h.score_tasks(&selected, changed_files.as_deref().unwrap_or(&[]))
                            })
                            .unwrap_or_default()
                    } else {
                        HashMap::new()
                    },
                );
            }

            if let Some(score_map) = &scores
                && !score_map.is_empty()
            {
                uncached_ready.sort_by(|(a, _, _), (b, _, _)| {
                    let sa = score_map.get(a).copied().unwrap_or(1.0);
                    let sb = score_map.get(b).copied().unwrap_or(1.0);
                    sb.partial_cmp(&sa)
                        .unwrap_or(std::cmp::Ordering::Equal)
                        .then_with(|| a.cmp(b))
                });
            }

            for (name, digest, use_sandbox) in uncached_ready {
                if running.len() >= scheduler.current_limit {
                    break;
                }
                pending.remove(&name);
                ready_digests.remove(&name);
                let task = cfg.tasks[&name].clone();
                let stream_live = !opts.json && task.stream.unwrap_or(global_stream);

                running.insert(name.clone());
                spawned_any = true;
                let tx_clone = tx.clone();
                let spawn_ctx = SpawnContext {
                    root: root.to_path_buf(),
                    use_sandbox,
                    stream_live,
                    user_cancelled: Arc::clone(&opts.cancelled),
                    worker_cancel: Arc::clone(&worker_cancel),
                    io_lock: Arc::clone(&io_lock),
                };
                if stream_live {
                    let _guard = io_lock.lock();
                    println!("  [{}] {}", "RUN   ".blue().bold(), name.bold());
                    let _ = std::io::stdout().flush();
                }
                thread::spawn(move || {
                    let outcome = run_task_process(&spawn_ctx, &name, &task, &digest);
                    let _ = tx_clone.send(outcome);
                });
            }
        }

        if !spawned_any && !running.is_empty() {
            // Event-driven wakeup: returns immediately when any running task finishes.
            if let Ok(outcome) = rx.recv_timeout(Duration::from_millis(50)) {
                running.remove(&outcome.result.name);
                handle_finished(
                    outcome,
                    &history,
                    &cache,
                    &mut index,
                    &mut completed,
                    &mut results,
                    &mut pending_records,
                    &mut failed,
                    &mut wrote_cache,
                    &mut aborted,
                );
            }
        } else if !spawned_any && running.is_empty() && !pending.is_empty() {
            break;
        }
    }

    // Flush stat cache (only writes if any file hash changed) and commit history in 1 transaction.
    index.flush();
    if let Some(ref mut hist) = history {
        let _ = hist.record_batch(&pending_records, changed_files.as_deref().unwrap_or(&[]));
    }

    // Only scan/prune LRU cache when new entries were actually written.
    if wrote_cache && cfg.engine.max_cache_mb > 0 {
        let _ = cache.prune_lru(cfg.engine.max_cache_mb * 1024 * 1024);
    }

    let elapsed = start.elapsed();
    let skipped = selected.len().saturating_sub(results.len());
    Ok(RunReport {
        results,
        total_ms: elapsed.as_millis() as u64,
        total_us: elapsed.as_micros() as u64,
        cache_hits,
        failed,
        skipped,
        throttle_events,
        interrupted: opts.cancelled.load(Ordering::Relaxed),
    })
}

fn drain_pipe<R: Read + Send + 'static>(
    pipe: R,
    task_name: String,
    is_stderr: bool,
    stream_live: bool,
    io_lock: Arc<Mutex<()>>,
) -> thread::JoinHandle<String> {
    thread::spawn(move || {
        if !stream_live {
            let mut pipe = pipe;
            let mut buf = Vec::new();
            let _ = pipe.read_to_end(&mut buf);
            return String::from_utf8_lossy(&buf).to_string();
        }
        let mut reader = BufReader::new(pipe);
        let mut full = Vec::new();
        let mut line = Vec::new();
        loop {
            line.clear();
            match reader.read_until(b'\n', &mut line) {
                Ok(0) | Err(_) => break,
                Ok(_) => {
                    full.extend_from_slice(&line);
                    let text = String::from_utf8_lossy(&line);
                    let trimmed = text.trim_end_matches(['\r', '\n']);
                    let _guard = io_lock.lock();
                    if is_stderr {
                        let _ = writeln!(std::io::stderr(), "    [{task_name}] ! {trimmed}");
                        let _ = std::io::stderr().flush();
                    } else {
                        let _ = writeln!(std::io::stdout(), "    [{task_name}] | {trimmed}");
                        let _ = std::io::stdout().flush();
                    }
                }
            }
        }
        String::from_utf8_lossy(&full).to_string()
    })
}

fn run_task_process(
    ctx: &SpawnContext,
    name: &str,
    task: &TaskConfig,
    digest: &str,
) -> WorkerOutcome {
    let work_dir = match &task.cwd {
        Some(rel) => ctx.root.join(rel),
        None => ctx.root.clone(),
    };
    let attempts = task.retries + 1;
    let mut last_result = None;
    let t0 = Instant::now();

    for attempt in 0..attempts {
        if ctx.worker_cancel.load(Ordering::Relaxed) || ctx.user_cancelled.load(Ordering::Relaxed) {
            let by_fail_fast = !ctx.user_cancelled.load(Ordering::Relaxed);
            return WorkerOutcome {
                result: TaskResult {
                    name: name.to_string(),
                    digest: digest.to_string(),
                    exit_code: 130,
                    duration_ms: t0.elapsed().as_millis() as u64,
                    cached: false,
                    flaked: false,
                    timed_out: false,
                    stdout: String::new(),
                    stderr: "interrupted by signal\n".to_string(),
                },
                cancelled_by_fail_fast: by_fail_fast,
                streamed: ctx.stream_live,
            };
        }

        let mut cmd = if ctx.use_sandbox {
            build_sandboxed_command(&ctx.root, &work_dir, &task.cmd, task.offline)
        } else {
            build_direct_command(&work_dir, &task.cmd)
        };
        for (k, v) in &task.env {
            cmd.env(k, v);
        }
        for key in &task.pass_env {
            if let Ok(val) = std::env::var(key) {
                cmd.env(key, val);
            }
        }
        cmd.stdout(Stdio::piped()).stderr(Stdio::piped());

        let attempt_start = Instant::now();
        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(err) => {
                return WorkerOutcome {
                    result: TaskResult {
                        name: name.to_string(),
                        digest: digest.to_string(),
                        exit_code: 127,
                        duration_ms: t0.elapsed().as_millis() as u64,
                        cached: false,
                        flaked: false,
                        timed_out: false,
                        stdout: String::new(),
                        stderr: format!("failed to spawn command: {err}\n"),
                    },
                    cancelled_by_fail_fast: false,
                    streamed: ctx.stream_live,
                };
            }
        };

        // Drain stdout/stderr concurrently so large outputs never block the pipe.
        let stdout_handle = child.stdout.take().map(|pipe| {
            drain_pipe(
                pipe,
                name.to_string(),
                false,
                ctx.stream_live,
                Arc::clone(&ctx.io_lock),
            )
        });
        let stderr_handle = child.stderr.take().map(|pipe| {
            drain_pipe(
                pipe,
                name.to_string(),
                true,
                ctx.stream_live,
                Arc::clone(&ctx.io_lock),
            )
        });

        let timeout = task.timeout_secs.map(Duration::from_secs);
        let mut timed_out = false;
        let mut interrupted = false;
        let mut cancelled_by_fail_fast = false;
        let mut poll_ms = 1u64;
        let exit_code = loop {
            match child.try_wait() {
                Ok(Some(status)) => break status.code().unwrap_or(1),
                Ok(None) => {
                    if ctx.worker_cancel.load(Ordering::Relaxed)
                        || ctx.user_cancelled.load(Ordering::Relaxed)
                    {
                        interrupted = true;
                        cancelled_by_fail_fast = !ctx.user_cancelled.load(Ordering::Relaxed);
                        terminate_process_group(child.id());
                        let _ = child.kill();
                        let _ = child.wait();
                        break 130;
                    }
                    if let Some(limit) = timeout
                        && attempt_start.elapsed() >= limit
                    {
                        timed_out = true;
                        terminate_process_group(child.id());
                        let _ = child.kill();
                        let _ = child.wait();
                        break 124;
                    }
                    thread::sleep(Duration::from_millis(poll_ms));
                    poll_ms = (poll_ms * 2).min(10);
                }
                Err(_) => break 1,
            }
        };

        let stdout = stdout_handle
            .and_then(|h| h.join().ok())
            .unwrap_or_default();
        let mut stderr = stderr_handle
            .and_then(|h| h.join().ok())
            .unwrap_or_default();
        if timed_out {
            stderr.push_str(&format!(
                "\ncelerus: task '{name}' timed out after {}s\n",
                task.timeout_secs.unwrap_or(0)
            ));
        }

        let res = TaskResult {
            name: name.to_string(),
            digest: digest.to_string(),
            exit_code,
            duration_ms: t0.elapsed().as_millis() as u64,
            cached: false,
            flaked: attempt > 0 && exit_code == 0,
            timed_out,
            stdout,
            stderr,
        };
        if exit_code == 0 || interrupted {
            return WorkerOutcome {
                result: res,
                cancelled_by_fail_fast,
                streamed: ctx.stream_live,
            };
        }
        last_result = Some(res);
    }

    WorkerOutcome {
        result: last_result.expect("at least one attempt executed"),
        cancelled_by_fail_fast: false,
        streamed: ctx.stream_live,
    }
}

fn print_task_line(res: &TaskResult, show_output: bool) {
    let badge = if res.exit_code == 0 {
        if res.cached {
            "CACHED".cyan().bold()
        } else if res.flaked {
            "FLAKY✓".yellow().bold()
        } else {
            "PASS  ".green().bold()
        }
    } else if res.timed_out {
        "TIMOUT".red().bold()
    } else {
        "FAIL  ".red().bold()
    };

    let dur = if res.cached {
        "<1ms".dimmed().to_string()
    } else if res.duration_ms >= 1000 {
        format!("{:.2}s", res.duration_ms as f64 / 1000.0)
    } else {
        format!("{}ms", res.duration_ms)
    };

    println!("  [{}] {:<24} {}", badge, res.name.bold(), dur);
    if show_output {
        if !res.stdout.trim().is_empty() {
            for line in res.stdout.lines() {
                println!("    | {line}");
            }
        }
        if !res.stderr.trim().is_empty() {
            for line in res.stderr.lines() {
                eprintln!("    ! {line}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::EngineConfig;
    use std::collections::BTreeMap;
    use std::fs;

    #[test]
    fn executes_dag_and_hits_blake3_cache_on_second_run() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join("input.txt"), "hello").unwrap();

        let mut tasks = BTreeMap::new();
        let mut s1 = TaskConfig::simple("echo step1-ok", vec!["input.txt".into()]);
        s1.sandbox = Some(false);
        let mut s2 = TaskConfig::simple("echo step2-ok", vec!["input.txt".into()]);
        s2.deps = vec!["step1".into()];
        s2.sandbox = Some(false);
        tasks.insert("step1".into(), s1);
        tasks.insert("step2".into(), s2);

        let cfg = CelerusConfig {
            engine: EngineConfig::default(),
            tasks,
        };
        let opts = RunOptions {
            tasks: vec![],
            no_cache: false,
            max_jobs: Some(2),
            fail_fast: Some(true),
            sandbox: Some(false),
            stream: None,
            verbose: false,
            json: true,
            cancelled: Arc::new(AtomicBool::new(false)),
        };

        let first = execute(tmp.path(), &cfg, &opts).unwrap();
        assert_eq!(first.failed, 0);
        assert_eq!(first.cache_hits, 0);
        assert_eq!(first.results.len(), 2);

        let second = execute(tmp.path(), &cfg, &opts).unwrap();
        assert_eq!(second.failed, 0);
        assert_eq!(second.cache_hits, 2);
    }

    #[test]
    fn fail_fast_cancels_running_sibling_and_group_tasks_complete_inline() {
        let tmp = tempfile::tempdir().unwrap();
        let (fail_cmd, slow_cmd) = if cfg!(windows) {
            ("exit /b 1", "ping -n 15 127.0.0.1 > nul")
        } else {
            ("exit 1", "sleep 15")
        };
        let mut tasks = BTreeMap::new();
        let mut fast_fail = TaskConfig::simple(fail_cmd, vec![]);
        fast_fail.cache = false;
        fast_fail.sandbox = Some(false);
        let mut slow_sib = TaskConfig::simple(slow_cmd, vec![]);
        slow_sib.cache = false;
        slow_sib.sandbox = Some(false);
        tasks.insert("a-fail".into(), fast_fail);
        tasks.insert("b-slow".into(), slow_sib);

        let cfg = CelerusConfig {
            engine: EngineConfig {
                max_jobs: 2,
                fail_fast: true,
                predictive_ordering: false,
                ..EngineConfig::default()
            },
            tasks,
        };
        let opts = RunOptions {
            tasks: vec![],
            no_cache: true,
            max_jobs: Some(2),
            fail_fast: Some(true),
            sandbox: Some(false),
            stream: Some(false),
            verbose: false,
            json: true,
            cancelled: Arc::new(AtomicBool::new(false)),
        };

        let t0 = Instant::now();
        let report = execute(tmp.path(), &cfg, &opts).unwrap();
        assert!(
            t0.elapsed() < Duration::from_secs(5),
            "fail_fast should cancel running sibling quickly, took {:?}",
            t0.elapsed()
        );
        assert_eq!(report.failed, 1);
        assert!(!report.interrupted);
        assert_eq!(report.skipped, 1);
    }
}
