// Copyright 2026 Acculoe Futureworks
// Licensed under the Apache License, Version 2.0

mod cache;
mod config;
mod engine;
mod history;
mod psi;
mod sandbox;

use crate::cache::{ActionCache, WorkspaceIndex};
use crate::config::{CelerusConfig, auto_detect_config, import_github_workflows};
use crate::engine::{RunOptions, execute};
use crate::history::HistoryStore;
use crate::psi::sample_system_pressure;
use crate::sandbox::bwrap_available;
use clap::{Parser, Subcommand};
use colored::Colorize;
use serde::Serialize;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

#[derive(Parser)]
#[command(
    name = "celerus",
    version,
    about = "Celerus — Fast, PSI-aware local CI engine (Acculoe Futureworks)"
)]
struct Cli {
    /// Path to repository root (defaults to current directory)
    #[arg(short = 'C', long, global = true)]
    dir: Option<PathBuf>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Auto-detect project scripts and generate celerus.toml
    Init {
        /// Overwrite existing celerus.toml if present
        #[arg(long)]
        force: bool,
    },
    /// Run CI tasks with BLAKE3 caching, PSI scheduling, and PTS fail-fast ordering
    Run {
        /// Specific task names to run (omit to run all tasks)
        tasks: Vec<String>,
        /// Bypass BLAKE3 action cache and force fresh execution
        #[arg(long)]
        no_cache: bool,
        /// Override maximum concurrent jobs
        #[arg(short = 'j', long)]
        jobs: Option<usize>,
        /// Keep running remaining tasks even after a failure
        #[arg(long)]
        no_fail_fast: bool,
        /// Run tasks inside unprivileged bwrap micro-sandboxes
        #[arg(long)]
        sandbox: bool,
        /// Stream task stdout/stderr live while tasks execute
        #[arg(long)]
        stream: bool,
        /// Show stdout/stderr for passing tasks too
        #[arg(short = 'v', long)]
        verbose: bool,
        /// Emit machine-readable JSON report to stdout
        #[arg(long)]
        json: bool,
    },
    /// Watch task inputs and automatically re-run when files change
    Watch {
        /// Specific task names to watch (omit to watch all tasks)
        tasks: Vec<String>,
        /// Poll interval in milliseconds (default: 400)
        #[arg(long, default_value_t = 400)]
        interval_ms: u64,
        /// Run tasks inside unprivileged bwrap micro-sandboxes
        #[arg(long)]
        sandbox: bool,
    },
    /// Show live Linux PSI telemetry, memory headroom, sandbox availability, and cache stats
    Status {
        /// Emit machine-readable JSON status to stdout
        #[arg(long)]
        json: bool,
    },
    /// Diagnose environment readiness (Linux PSI, bwrap, git, celerus.toml, cache)
    Doctor,
    /// Show task run history, average durations, failure rates, and detected flakes
    History,
    /// Import runnable steps from .github/workflows/*.yml into celerus.toml
    ImportGha {
        /// Overwrite existing tasks with the same name
        #[arg(long)]
        force: bool,
    },
    /// Manage the local BLAKE3 action cache
    Cache {
        #[command(subcommand)]
        action: CacheCommands,
    },
}

#[derive(Subcommand)]
enum CacheCommands {
    /// Remove all cached action outcomes and blobs from .celerus/cache
    Clean,
    /// Evict oldest cached entries until cache size is within max_mb
    Prune {
        /// Maximum target cache size in MiB (defaults to celerus.toml engine.max_cache_mb)
        #[arg(long)]
        max_mb: Option<u64>,
    },
}

#[derive(Serialize)]
struct StatusJson {
    pressure: psi::SystemPressure,
    bwrap_available: bool,
    cache: cache::CacheStats,
}

fn install_signal_handler() -> Arc<AtomicBool> {
    let cancelled = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&cancelled);
    let _ = ctrlc::set_handler(move || {
        flag.store(true, Ordering::Relaxed);
    });
    cancelled
}

fn fingerprint_tasks(
    root: &Path,
    cfg: &CelerusConfig,
    selected: &[String],
    sandbox: bool,
) -> String {
    let mut index = WorkspaceIndex::open(root);
    let mut h = blake3::Hasher::new();
    for name in selected {
        if let Some(task) = cfg.tasks.get(name)
            && let Ok(dig) =
                ActionCache::compute_digest_indexed(&mut index, name, task, &[], sandbox)
        {
            h.update(name.as_bytes());
            h.update(dig.as_bytes());
        }
    }
    index.flush();
    h.finalize().to_hex().to_string()
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let root = cli
        .dir
        .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));
    let config_path = root.join("celerus.toml");

    match cli.command {
        Commands::Init { force } => {
            if config_path.exists() && !force {
                eprintln!(
                    "{} {} already exists (use --force to overwrite)",
                    "error:".red().bold(),
                    config_path.display()
                );
                return ExitCode::FAILURE;
            }
            let cfg = auto_detect_config(&root);
            if let Err(err) = cfg.save(&config_path) {
                eprintln!("{} {err}", "error:".red().bold());
                return ExitCode::FAILURE;
            }
            println!(
                "{} wrote {} with {} auto-detected task(s): {}",
                "celerus".cyan().bold(),
                config_path.display(),
                cfg.tasks.len(),
                cfg.tasks.keys().cloned().collect::<Vec<_>>().join(", ")
            );
            ExitCode::SUCCESS
        }

        Commands::Run {
            tasks,
            no_cache,
            jobs,
            no_fail_fast,
            sandbox,
            stream,
            verbose,
            json,
        } => {
            let cfg = match CelerusConfig::load(&config_path) {
                Ok(c) => c,
                Err(err) => {
                    eprintln!("{} {err}", "error:".red().bold());
                    eprintln!("hint: run `celerus init` to generate celerus.toml");
                    return ExitCode::FAILURE;
                }
            };
            // Signal handler is installed lazily on first cache miss so 100%-cached runs
            // avoid spawning a background signal-watcher thread.
            let cancelled = Arc::new(AtomicBool::new(false));
            let opts = RunOptions {
                tasks,
                no_cache,
                max_jobs: jobs,
                fail_fast: if no_fail_fast { Some(false) } else { None },
                sandbox: if sandbox { Some(true) } else { None },
                stream: if stream { Some(true) } else { None },
                verbose,
                json,
                cancelled,
            };
            match execute(&root, &cfg, &opts) {
                Ok(report) => {
                    if json {
                        println!(
                            "{}",
                            serde_json::to_string_pretty(&report).unwrap_or_else(|_| "{}".into())
                        );
                    } else {
                        let elapsed_str = if report.total_us < 10_000 {
                            format!("{:.2}ms", report.total_us as f64 / 1000.0)
                        } else if report.total_ms < 1000 {
                            format!("{}ms", report.total_ms)
                        } else {
                            format!("{:.2}s", report.total_ms as f64 / 1000.0)
                        };
                        println!(
                            "\n{} done in {} | passed={} | cached={} | failed={} | skipped={} | psi_throttles={}",
                            "celerus".cyan().bold(),
                            elapsed_str,
                            report.results.len().saturating_sub(report.failed),
                            report.cache_hits,
                            report.failed,
                            report.skipped,
                            report.throttle_events
                        );
                    }
                    if report.interrupted {
                        ExitCode::from(130)
                    } else if report.failed > 0 {
                        ExitCode::FAILURE
                    } else {
                        ExitCode::SUCCESS
                    }
                }
                Err(err) => {
                    eprintln!("{} {err}", "error:".red().bold());
                    ExitCode::FAILURE
                }
            }
        }

        Commands::Watch {
            tasks,
            interval_ms,
            sandbox,
        } => {
            let cfg = match CelerusConfig::load(&config_path) {
                Ok(c) => c,
                Err(err) => {
                    eprintln!("{} {err}", "error:".red().bold());
                    return ExitCode::FAILURE;
                }
            };
            let selected = match cfg.select_tasks(&tasks) {
                Ok(s) => s,
                Err(err) => {
                    eprintln!("{} {err}", "error:".red().bold());
                    return ExitCode::FAILURE;
                }
            };
            let cancelled = install_signal_handler();
            println!(
                "{} watching {} task(s) (press Ctrl+C to stop)...",
                "celerus".cyan().bold(),
                selected.len()
            );
            let mut last_fp = String::new();
            while !cancelled.load(Ordering::Relaxed) {
                let fp = fingerprint_tasks(&root, &cfg, &selected, sandbox);
                if fp != last_fp {
                    last_fp = fp;
                    let run_cancel = Arc::new(AtomicBool::new(false));
                    let opts = RunOptions {
                        tasks: tasks.clone(),
                        no_cache: false,
                        max_jobs: None,
                        fail_fast: None,
                        sandbox: if sandbox { Some(true) } else { None },
                        stream: None,
                        verbose: false,
                        json: false,
                        cancelled: run_cancel,
                    };
                    let _ = execute(&root, &cfg, &opts);
                }
                thread::sleep(Duration::from_millis(interval_ms.max(100)));
            }
            ExitCode::SUCCESS
        }

        Commands::Status { json } => {
            let pressure = sample_system_pressure();
            let bwrap = bwrap_available();
            let cache_stats = ActionCache::open(&root)
                .map(|c| c.stats())
                .unwrap_or_default();
            if json {
                let payload = StatusJson {
                    pressure,
                    bwrap_available: bwrap,
                    cache: cache_stats,
                };
                println!(
                    "{}",
                    serde_json::to_string_pretty(&payload).unwrap_or_else(|_| "{}".into())
                );
                return ExitCode::SUCCESS;
            }
            println!("{}", "Celerus System & Engine Status".cyan().bold());
            println!("  CPU cores:      {}", pressure.cpu_cores);
            if let (Some(avail), Some(total)) = (pressure.mem_available_mb, pressure.mem_total_mb) {
                println!(
                    "  Memory:         {} MiB available / {} MiB total",
                    avail, total
                );
            }
            if let Some(mem) = pressure.memory {
                println!(
                    "  PSI memory:     some avg10={:.2}% avg60={:.2}% | full avg10={:.2}%",
                    mem.some_avg10, mem.some_avg60, mem.full_avg10
                );
            } else {
                println!("  PSI memory:     unavailable");
            }
            if let Some(io) = pressure.io {
                println!(
                    "  PSI io:         some avg10={:.2}% | full avg10={:.2}%",
                    io.some_avg10, io.full_avg10
                );
            }
            if let Some(cpu) = pressure.cpu {
                println!(
                    "  PSI cpu:        some avg10={:.2}% avg60={:.2}%",
                    cpu.some_avg10, cpu.some_avg60
                );
            }
            if let Some(pct) = pressure.mem_pressure_pct {
                println!("  Mem pressure:   {pct:.0}%");
            }
            println!(
                "  Micro-sandbox:  {}",
                if bwrap {
                    "bwrap available".green().to_string()
                } else if cfg!(target_os = "linux") {
                    "bwrap not installed".yellow().to_string()
                } else {
                    "direct execution (bwrap is Linux-only)"
                        .dimmed()
                        .to_string()
                }
            );
            println!(
                "  Action cache:   {} entries, {} blobs ({:.1} KiB)",
                cache_stats.entries,
                cache_stats.blobs,
                cache_stats.total_bytes as f64 / 1024.0
            );
            ExitCode::SUCCESS
        }

        Commands::Doctor => {
            println!("{}", "Celerus Doctor".cyan().bold());
            let pressure = sample_system_pressure();
            let ok = "OK".green().bold();
            let warn = "WARN".yellow().bold();

            let has_pressure = pressure.memory.is_some()
                || pressure.mem_available_mb.is_some()
                || pressure.mem_pressure_pct.is_some();
            let pressure_detail = if pressure.memory.is_some() {
                "Linux PSI (/proc/pressure/memory) active"
            } else if cfg!(target_os = "macos") && pressure.mem_available_mb.is_some() {
                "macOS VM memory pressure & RAM telemetry active"
            } else if cfg!(target_os = "windows") && pressure.mem_available_mb.is_some() {
                "Windows GlobalMemoryStatusEx telemetry active"
            } else {
                "unavailable (falling back to CPU core limits)"
            };
            println!(
                "  [{}] Pressure telemetry: {}",
                if has_pressure { &ok } else { &warn },
                pressure_detail
            );
            let bwrap = bwrap_available();
            println!(
                "  [{}] Bubblewrap (bwrap): {}",
                if bwrap { &ok } else { &warn },
                if bwrap {
                    "installed"
                } else if cfg!(target_os = "linux") {
                    "not found (--sandbox will fall back to direct execution)"
                } else {
                    "Linux-only (direct execution used on this OS)"
                }
            );
            let has_git = Command::new("git")
                .arg("--version")
                .output()
                .is_ok_and(|o| o.status.success());
            println!(
                "  [{}] Git: {}",
                if has_git { &ok } else { &warn },
                if has_git {
                    "installed (PTS diff correlation enabled)"
                } else {
                    "not found"
                }
            );
            match CelerusConfig::load(&config_path) {
                Ok(cfg) => println!(
                    "  [{}] Config ({}): valid ({} tasks)",
                    ok,
                    config_path.display(),
                    cfg.tasks.len()
                ),
                Err(err) => println!("  [{}] Config: {err}", warn),
            }
            ExitCode::SUCCESS
        }

        Commands::History => {
            let store = match HistoryStore::open(&root) {
                Ok(s) => s,
                Err(err) => {
                    eprintln!("{} {err}", "error:".red().bold());
                    return ExitCode::FAILURE;
                }
            };
            let rows = store.summaries();
            if rows.is_empty() {
                println!("No Celerus runs recorded yet in {}", root.display());
                return ExitCode::SUCCESS;
            }
            println!(
                "{:<24} {:>6} {:>6} {:>10} {:>7}",
                "TASK".bold(),
                "RUNS".bold(),
                "FAILS".bold(),
                "AVG MS".bold(),
                "FLAKES".bold()
            );
            for row in rows {
                println!(
                    "{:<24} {:>6} {:>6} {:>10.1} {:>7}",
                    row.task, row.runs, row.failures, row.avg_ms, row.flake_count
                );
            }
            ExitCode::SUCCESS
        }

        Commands::ImportGha { force } => {
            let imported = match import_github_workflows(&root) {
                Ok(t) => t,
                Err(err) => {
                    eprintln!("{} {err}", "error:".red().bold());
                    return ExitCode::FAILURE;
                }
            };
            if imported.is_empty() {
                println!("No runnable `run:` steps found in .github/workflows/");
                return ExitCode::SUCCESS;
            }
            let mut cfg = CelerusConfig::load(&config_path).unwrap_or_else(|_| CelerusConfig {
                engine: Default::default(),
                tasks: Default::default(),
            });
            let mut added = 0usize;
            for (name, task) in imported {
                if force || !cfg.tasks.contains_key(&name) {
                    cfg.tasks.insert(name, task);
                    added += 1;
                }
            }
            if let Err(err) = cfg.save(&config_path) {
                eprintln!("{} {err}", "error:".red().bold());
                return ExitCode::FAILURE;
            }
            println!(
                "{} imported {} GitHub Actions step(s) into {}",
                "celerus".cyan().bold(),
                added,
                config_path.display()
            );
            ExitCode::SUCCESS
        }

        Commands::Cache { action } => match action {
            CacheCommands::Clean => match ActionCache::open(&root).and_then(|c| c.clean()) {
                Ok(removed) => {
                    println!(
                        "{} removed {} cached file(s)",
                        "celerus".cyan().bold(),
                        removed
                    );
                    ExitCode::SUCCESS
                }
                Err(err) => {
                    eprintln!("{} {err}", "error:".red().bold());
                    ExitCode::FAILURE
                }
            },
            CacheCommands::Prune { max_mb } => {
                let target_mb = max_mb.unwrap_or_else(|| {
                    CelerusConfig::load(&config_path)
                        .map(|c| c.engine.max_cache_mb)
                        .unwrap_or(512)
                });
                match ActionCache::open(&root).and_then(|c| c.prune_lru(target_mb * 1024 * 1024)) {
                    Ok(removed) => {
                        println!(
                            "{} pruned {} cached file(s) (target <= {} MiB)",
                            "celerus".cyan().bold(),
                            removed,
                            target_mb
                        );
                        ExitCode::SUCCESS
                    }
                    Err(err) => {
                        eprintln!("{} {err}", "error:".red().bold());
                        ExitCode::FAILURE
                    }
                }
            }
        },
    }
}
