# Celerus

**Fast, PSI-aware local CI engine that accelerates verification on any hardware.**  
*Copyright 2026 Acculoe Futureworks — Apache License 2.0*

[![CI](https://github.com/acculoe/celerus/actions/workflows/ci.yml/badge.svg)](https://github.com/acculoe/celerus/actions/workflows/ci.yml)

Celerus accelerates local builds, checks, and test suites on Linux, macOS, and Windows—from high-core workstations and self-hosted servers to resource-constrained hardware—by combining five proven systems techniques into a single native Rust binary (~4.5 MB, no runtime dependencies):

1. **BLAKE3 Content-Addressable Action Cache + Output Artifacts:** Respects `.gitignore` (via `ripgrep`'s `ignore` crate), hashes commands, static/forwarded env vars, dependency digests, and input globs, snapshots declared `outputs`, and replays unchanged checks in `<1ms` with automatic LRU disk eviction.
2. **Memory-Pressure-Aware Dynamic Scheduler:** Samples the platform's own signal in real time—Linux PSI (`/proc/pressure/*` and `/proc/meminfo`), macOS VM pressure (`kern.memorystatus_vm_pressure_level`), and Windows memory load (`GlobalMemoryStatusEx`)—ramping concurrency up when hardware has headroom and throttling back *before* swap thrashing or OOM kills.
3. **Predictive Test Selection (PTS) & Flake Memory:** Records run history and `git status` changed files in `.celerus/history.db` (embedded SQLite), ordering ready tasks so the fastest, highest-failure-likelihood checks run first (`fail-fast`) and automatically flagging flaky transitions.
4. **Containerless Micro-Sandboxing (`bwrap`) & Process-Group Cleanup:** Optional unprivileged Linux namespace isolation (read-only system binds, isolated `/tmp`, `--die-with-parent`, `--unshare-net` offline mode), plus POSIX session process groups on Linux and macOS (`setsid`/`killpg`) and a Windows process-tree kill (`taskkill /T /F`) so timeouts and `Ctrl+C` leave zero orphaned processes.
5. **Drop-In Workflow Adoption:** `celerus init` auto-detects Rust, Node/pnpm, and Python projects; `celerus import-gha` imports runnable steps directly from `.github/workflows/*.yml`.

```mermaid
flowchart TD
    CLI["celerus run / watch"] --> Graph["DAG & Git Diff"]
    Graph --> PTS["PTS Ranker & Flake Memory (SQLite)"]
    PTS --> Cache{"BLAKE3 Action Cache + Output Blobs"}
    Cache -- "Hit (<1ms)" --> Out["Instant Replay & Artifact Restore"]
    Cache -- "Miss" --> Sched["Memory-Pressure Scheduler"]
    Sched --> Sandbox["Process Group (bwrap optional on Linux)"]
    Sandbox --> Store["Cache, Artifacts & Telemetry Writeback"]
    Store --> Out
```

## Install

```bash
cargo install --path .
```

## Quickstart

```bash
# Auto-detect checks in any repo (Rust, Node/pnpm, Python)
celerus init

# Or import existing GitHub Actions workflows
celerus import-gha

# Verify platform pressure signals, bwrap (Linux), git, and config readiness
celerus doctor

# Run all checks (BLAKE3 cached + PSI-scheduled + PTS-ordered)
celerus run

# Run inside unprivileged bwrap micro-sandboxes (Linux; no Docker required)
celerus run --sandbox

# Watch inputs and auto-re-run on file changes
celerus watch

# Machine-readable JSON output for scripts/CI
celerus run --json
celerus status --json

# View run history, average durations, failures, and detected flakes
celerus history
```

## Configuration (`celerus.toml`)

```toml
[engine]
max_jobs = 0              # 0 = auto (~75% of logical cores)
min_free_mem_mb = 1024    # throttle if available RAM drops below 1 GiB
max_cache_mb = 512        # automatic LRU eviction cap for .celerus/cache
fail_fast = true
sandbox = false
predictive_ordering = true

[tasks.build]
cmd = "pnpm run build"
inputs = ["package.json", "tsconfig.json", "src/**/*"]
outputs = ["dist/**"]
pass_env = ["NODE_ENV"]
timeout_secs = 120

[tasks.test]
cmd = "pnpm run test"
deps = ["build"]
inputs = ["package.json", "src/**/*", "tests/**/*"]
offline = true
retries = 1
```

## CI

- **Linux** — format, clippy, tests, and a release build, plus a self-check that runs Celerus against its own repository.
- **Windows** — native `cargo fmt`, `clippy`, `test`, and a release build.
- **macOS** — the same checks on a weekly schedule and on demand.

Linux and Windows run on every push. The badge above tracks the push workflow.

## Benchmark

Run the reproducible local benchmark script:

```bash
chmod +x benchmarks/bench.sh
./benchmarks/bench.sh
```

## Credits & License

Built by **Acculoe Futureworks** with **Neo** (Acculoe Agent).  
Licensed under the **Apache License, Version 2.0**. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
