# Celerus

**Fast, PSI-aware local CI engine that accelerates verification on any hardware.**  
*Copyright 2026 Acculoe Futureworks — Apache License 2.0*

[![CI](https://github.com/acculoe/celerus/actions/workflows/ci.yml/badge.svg)](https://github.com/acculoe/celerus/actions/workflows/ci.yml)

Celerus accelerates local builds, checks, and test suites on Linux, macOS, and Windows—from high-core workstations and self-hosted servers to resource-constrained hardware—by combining five proven systems techniques into a single native Rust binary (~4.6 MB, no runtime dependencies):

1. **BLAKE3 Content-Addressable Action Cache + Output Artifacts:** Single-walk workspace indexing with a binary directory-mtime & stat cache (racy-clean protected), O(k) fast hashing for literal input paths, parallel BLAKE3 hashing, zero-regex fast glob matching, atomic crash-safe binary cache entries, and zero-copy verification of unchanged `outputs` with automatic LRU disk eviction.
2. **Memory-Pressure-Aware Dynamic Scheduler:** Samples the platform's own signal in real time—Linux PSI (`/proc/pressure/*` and `/proc/meminfo`), macOS VM pressure (`kern.memorystatus_vm_pressure_level`), and Windows memory load (`GlobalMemoryStatusEx`)—ramping concurrency up when hardware has headroom and throttling back *before* swap thrashing or OOM kills.
3. **Predictive Test Selection (PTS) & Flake Memory:** Lazily opens embedded SQLite (`.celerus/history.db`, WAL mode) on cache misses to record execution history and `git status` changed files, ordering ready tasks so the fastest, highest-failure-likelihood checks run first (`fail-fast`, immediately cancelling running siblings on failure) and automatically flagging flaky transitions.
4. **Containerless Micro-Sandboxing (`bwrap`) & Process-Group Cleanup:** Optional unprivileged Linux namespace isolation (read-only system binds, isolated `/tmp`, `--die-with-parent`, `--unshare-net` offline mode), plus POSIX session process groups on Linux and macOS (`setsid`/`killpg`) and Windows process-tree kills (`taskkill /T /F`) so timeouts, `fail_fast`, `SIGINT`, and `SIGTERM` leave zero orphaned processes.
5. **Drop-In Workflow Adoption & Live Streaming:** `celerus init` auto-detects Rust, Node/pnpm, and Python projects; `celerus import-gha` imports runnable steps from `.github/workflows/*.yml`; `--stream` (or `stream = true`) streams line-prefixed logs live while still capturing output for BLAKE3 cache replay; `default_tasks` and composite dependency-only group targets model multi-stage pipelines cleanly.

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

# Stream line-prefixed stdout/stderr live while still populating the cache
celerus run --stream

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
stream = false            # set true (or pass --stream) for live prefixed output
default_tasks = ["ci"]    # optional default targets when `celerus run` has no args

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

[tasks.ci]
deps = ["build", "test"]  # composite group target (no shell command spawned)
```

## CI

- **Linux** — format, clippy, tests, and a release build, plus a self-check that runs Celerus against its own repository.
- **Windows** — native `cargo fmt`, `clippy`, `test`, and a release build.
- **macOS** — the same checks on a weekly schedule and on demand.

Linux and Windows run on every push. The badge above tracks the push workflow.

## Benchmark

Measured on the Celerus repository itself (`check`, `clippy`, `fmt`, `test`, and `build` with output artifact verification):

| Scenario | Time | Speedup vs. Naive |
| --- | --- | --- |
| Naive sequential (`cargo check && cargo test`) | `4,860 ms` | `1×` |
| Celerus v0.3.0 cached run (wall-clock, uncontended) | `5–15 ms` | **`320× – 970×`** |
| Celerus v0.3.0 engine execution (`--json` `total_us`) | `1.43 ms` | **`~3,400×`** |

Run the reproducible local benchmark script:

```bash
chmod +x benchmarks/bench.sh
./benchmarks/bench.sh
```

## Credits & License

Built by **[Acculoe FutureWorks](https://acculoe.com)**.  
Licensed under the **Apache License, Version 2.0**. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
