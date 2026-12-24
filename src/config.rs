// Copyright 2026 Acculoe Futureworks
// Licensed under the Apache License, Version 2.0

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::Path;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CelerusConfig {
    #[serde(default)]
    pub engine: EngineConfig,
    #[serde(default)]
    pub tasks: BTreeMap<String, TaskConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EngineConfig {
    /// Maximum concurrent tasks when hardware has headroom (0 = auto based on CPU cores).
    #[serde(default)]
    pub max_jobs: usize,
    /// Minimum available RAM (MiB) before throttling new task spawns.
    #[serde(default = "default_min_free_mem_mb")]
    pub min_free_mem_mb: u64,
    /// Maximum disk size (MiB) for .celerus/cache before automatic LRU eviction.
    #[serde(default = "default_max_cache_mb")]
    pub max_cache_mb: u64,
    /// Stop scheduling new tasks as soon as any task fails.
    #[serde(default = "default_true")]
    pub fail_fast: bool,
    /// Enable containerless bwrap micro-sandboxing by default when available.
    #[serde(default)]
    pub sandbox: bool,
    /// Enable Predictive Test Selection ordering using local SQLite history.
    #[serde(default = "default_true")]
    pub predictive_ordering: bool,
    /// Stream task stdout/stderr live while tasks execute (prefixed by task name).
    #[serde(default)]
    pub stream: bool,
    /// Optional default tasks executed when `celerus run` is invoked with no task arguments.
    /// Empty means run all tasks defined in `celerus.toml`.
    #[serde(default)]
    pub default_tasks: Vec<String>,
}

fn default_min_free_mem_mb() -> u64 {
    1024
}

fn default_max_cache_mb() -> u64 {
    512
}

fn default_true() -> bool {
    true
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            max_jobs: 0,
            min_free_mem_mb: default_min_free_mem_mb(),
            max_cache_mb: default_max_cache_mb(),
            fail_fast: true,
            sandbox: false,
            predictive_ordering: true,
            stream: false,
            default_tasks: vec![],
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskConfig {
    /// Shell command to execute. May be omitted when `deps` is non-empty to define a composite group task.
    #[serde(default)]
    pub cmd: String,
    /// Upstream task names that must succeed before this task runs.
    #[serde(default)]
    pub deps: Vec<String>,
    /// Glob patterns for input files hashed into the BLAKE3 action cache key.
    #[serde(default)]
    pub inputs: Vec<String>,
    /// Optional glob patterns for generated output files cached & restored on cache hits.
    #[serde(default)]
    pub outputs: Vec<String>,
    /// Optional working directory relative to repo root.
    #[serde(default)]
    pub cwd: Option<String>,
    /// Static environment variables passed to the task (hashed into cache key).
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Host environment variable names forwarded to the task and hashed into cache key.
    #[serde(default)]
    pub pass_env: Vec<String>,
    /// Whether this task's result can be cached by BLAKE3 digest.
    #[serde(default = "default_true")]
    pub cache: bool,
    /// Override global sandbox setting for this task.
    #[serde(default)]
    pub sandbox: Option<bool>,
    /// Disable network access inside the bwrap sandbox for deterministic tests.
    #[serde(default)]
    pub offline: bool,
    /// Number of automatic retries on failure (useful for known flaky tests).
    #[serde(default)]
    pub retries: u32,
    /// Optional per-task timeout in seconds; terminates the task's process group when exceeded.
    #[serde(default)]
    pub timeout_secs: Option<u64>,
    /// Override global live-streaming output setting for this task.
    #[serde(default)]
    pub stream: Option<bool>,
}

impl TaskConfig {
    pub fn simple(cmd: impl Into<String>, inputs: Vec<String>) -> Self {
        Self {
            cmd: cmd.into(),
            deps: vec![],
            inputs,
            outputs: vec![],
            cwd: None,
            env: BTreeMap::new(),
            pass_env: vec![],
            cache: true,
            sandbox: None,
            offline: false,
            retries: 0,
            timeout_secs: None,
            stream: None,
        }
    }

    /// True when this task is a pure composite/group target with dependencies and no shell command.
    pub fn is_group(&self) -> bool {
        self.cmd.trim().is_empty()
    }
}

impl CelerusConfig {
    pub fn load(path: &Path) -> Result<Self, String> {
        let raw = fs::read_to_string(path)
            .map_err(|e| format!("failed to read {}: {e}", path.display()))?;
        let cfg: Self =
            toml::from_str(&raw).map_err(|e| format!("failed to parse {}: {e}", path.display()))?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn save(&self, path: &Path) -> Result<(), String> {
        let content =
            toml::to_string_pretty(self).map_err(|e| format!("failed to serialize config: {e}"))?;
        let header = "# Celerus CI configuration (Apache-2.0, Acculoe Futureworks)\n\n";
        fs::write(path, format!("{header}{content}"))
            .map_err(|e| format!("failed to write {}: {e}", path.display()))
    }

    pub fn validate(&self) -> Result<(), String> {
        for def in &self.engine.default_tasks {
            if !self.tasks.contains_key(def) {
                return Err(format!(
                    "engine.default_tasks references unknown task '{def}'"
                ));
            }
        }
        for (name, task) in &self.tasks {
            if task.cmd.trim().is_empty() && task.deps.is_empty() {
                return Err(format!(
                    "task '{name}' has an empty command and no dependencies"
                ));
            }
            if task.timeout_secs == Some(0) {
                return Err(format!("task '{name}' has timeout_secs = 0 (must be >= 1)"));
            }
            for dep in &task.deps {
                if !self.tasks.contains_key(dep) {
                    return Err(format!("task '{name}' depends on unknown task '{dep}'"));
                }
            }
        }
        // Check for dependency cycles via Kahn's algorithm.
        let mut indegree: HashMap<&str, usize> = self
            .tasks
            .iter()
            .map(|(k, v)| (k.as_str(), v.deps.len()))
            .collect();
        let mut dependents: HashMap<&str, Vec<&str>> = HashMap::new();
        for (name, task) in &self.tasks {
            for dep in &task.deps {
                dependents
                    .entry(dep.as_str())
                    .or_default()
                    .push(name.as_str());
            }
        }
        let mut ready: Vec<&str> = indegree
            .iter()
            .filter_map(|(&k, &deg)| if deg == 0 { Some(k) } else { None })
            .collect();
        let mut visited = 0usize;
        while let Some(node) = ready.pop() {
            visited += 1;
            if let Some(children) = dependents.get(node) {
                for &child in children {
                    if let Some(deg) = indegree.get_mut(child) {
                        *deg -= 1;
                        if *deg == 0 {
                            ready.push(child);
                        }
                    }
                }
            }
        }
        if visited != self.tasks.len() {
            return Err("dependency cycle detected in celerus.toml tasks".to_string());
        }
        Ok(())
    }

    /// Collect the requested tasks plus all of their transitive dependencies.
    /// When `requested` is empty, uses `engine.default_tasks` if configured, otherwise all tasks.
    pub fn select_tasks(&self, requested: &[String]) -> Result<Vec<String>, String> {
        let roots: &[String] = if requested.is_empty() {
            if self.engine.default_tasks.is_empty() {
                return Ok(self.tasks.keys().cloned().collect());
            }
            &self.engine.default_tasks
        } else {
            requested
        };
        let mut selected = HashSet::new();
        let mut stack: Vec<String> = roots.to_vec();
        while let Some(name) = stack.pop() {
            let task = self
                .tasks
                .get(&name)
                .ok_or_else(|| format!("unknown task '{name}'"))?;
            if selected.insert(name) {
                for dep in &task.deps {
                    stack.push(dep.clone());
                }
            }
        }
        let mut out: Vec<String> = selected.into_iter().collect();
        out.sort();
        Ok(out)
    }
}

/// Auto-detect common project tasks from Cargo.toml, package.json, or pyproject.toml.
pub fn auto_detect_config(root: &Path) -> CelerusConfig {
    let mut tasks = BTreeMap::new();

    if root.join("Cargo.toml").exists() {
        tasks.insert(
            "check".into(),
            TaskConfig::simple(
                "cargo check --all-targets",
                vec![
                    "Cargo.toml".into(),
                    "Cargo.lock".into(),
                    "src/**/*.rs".into(),
                ],
            ),
        );
        let mut test = TaskConfig::simple(
            "cargo test",
            vec![
                "Cargo.toml".into(),
                "Cargo.lock".into(),
                "src/**/*.rs".into(),
                "tests/**/*.rs".into(),
            ],
        );
        test.deps = vec!["check".into()];
        tasks.insert("test".into(), test);
    }

    if let Ok(raw) = fs::read_to_string(root.join("package.json"))
        && let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw)
    {
        let pm = if root.join("pnpm-lock.yaml").exists() {
            "pnpm run"
        } else if root.join("yarn.lock").exists() {
            "yarn"
        } else {
            "npm run"
        };
        if let Some(scripts) = val.get("scripts").and_then(|s| s.as_object()) {
            for candidate in ["lint", "typecheck", "test", "build"] {
                if scripts.contains_key(candidate) && !tasks.contains_key(candidate) {
                    tasks.insert(
                        candidate.into(),
                        TaskConfig::simple(
                            format!("{pm} {candidate}"),
                            vec![
                                "package.json".into(),
                                "tsconfig*.json".into(),
                                "src/**/*".into(),
                                "packages/**/*".into(),
                            ],
                        ),
                    );
                }
            }
        }
    }

    if root.join("pyproject.toml").exists() && !tasks.contains_key("pytest") {
        tasks.insert(
            "pytest".into(),
            TaskConfig::simple("pytest", vec!["pyproject.toml".into(), "**/*.py".into()]),
        );
    }

    if tasks.is_empty() {
        tasks.insert(
            "smoke".into(),
            TaskConfig::simple("echo 'Celerus is ready!'", vec!["celerus.toml".into()]),
        );
    }

    CelerusConfig {
        engine: EngineConfig::default(),
        tasks,
    }
}

/// Import runnable `run:` steps from `.github/workflows/*.yml` into Celerus tasks.
pub fn import_github_workflows(root: &Path) -> Result<BTreeMap<String, TaskConfig>, String> {
    let wf_dir = root.join(".github/workflows");
    if !wf_dir.is_dir() {
        return Err(format!(
            "no .github/workflows directory found in {}",
            root.display()
        ));
    }
    let mut imported = BTreeMap::new();
    let entries =
        fs::read_dir(&wf_dir).map_err(|e| format!("failed to read {}: {e}", wf_dir.display()))?;
    for entry in entries.flatten() {
        let path = entry.path();
        let ext = path.extension().and_then(|s| s.to_str()).unwrap_or("");
        if ext != "yml" && ext != "yaml" {
            continue;
        }
        let stem = path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("workflow")
            .to_string();
        let raw = fs::read_to_string(&path)
            .map_err(|e| format!("failed to read {}: {e}", path.display()))?;
        let doc: serde_yaml::Value = serde_yaml::from_str(&raw)
            .map_err(|e| format!("failed to parse {}: {e}", path.display()))?;
        let Some(jobs) = doc.get("jobs").and_then(|j| j.as_mapping()) else {
            continue;
        };
        for (job_key, job_val) in jobs {
            let job_name = job_key.as_str().unwrap_or("job");
            let Some(steps) = job_val.get("steps").and_then(|s| s.as_sequence()) else {
                continue;
            };
            let mut prev_task: Option<String> = None;
            for (idx, step) in steps.iter().enumerate() {
                let Some(run_cmd) = step.get("run").and_then(|r| r.as_str()) else {
                    continue;
                };
                let step_slug = step
                    .get("name")
                    .and_then(|n| n.as_str())
                    .map(slugify)
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| format!("step-{}", idx + 1));
                let task_id = format!("{}-{}-{}", slugify(&stem), slugify(job_name), step_slug);
                let mut task = TaskConfig::simple(run_cmd.trim(), vec!["**/*".into()]);
                task.deps = prev_task.iter().cloned().collect();
                task.cwd = step
                    .get("working-directory")
                    .and_then(|w| w.as_str())
                    .map(String::from);
                imported.insert(task_id.clone(), task);
                prev_task = Some(task_id);
            }
        }
    }
    Ok(imported)
}

fn slugify(input: &str) -> String {
    let mut out = String::new();
    let mut last_dash = false;
    for ch in input.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
            last_dash = false;
        } else if !last_dash && !out.is_empty() {
            out.push('-');
            last_dash = true;
        }
    }
    out.trim_end_matches('-').to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_dependency_cycles_and_zero_timeout() {
        let mut tasks = BTreeMap::new();
        let mut a = TaskConfig::simple("echo a", vec![]);
        a.deps = vec!["b".into()];
        let mut b = TaskConfig::simple("echo b", vec![]);
        b.deps = vec!["a".into()];
        tasks.insert("a".into(), a);
        tasks.insert("b".into(), b);
        let cfg = CelerusConfig {
            engine: EngineConfig::default(),
            tasks,
        };
        assert!(cfg.validate().is_err());

        let mut t = TaskConfig::simple("echo ok", vec![]);
        t.timeout_secs = Some(0);
        let cfg2 = CelerusConfig {
            engine: EngineConfig::default(),
            tasks: BTreeMap::from([("bad".into(), t)]),
        };
        assert!(cfg2.validate().is_err());
    }

    #[test]
    fn selects_transitive_dependencies() {
        let mut tasks = BTreeMap::new();
        for (name, deps) in [
            ("lint", vec![]),
            ("build", vec!["lint"]),
            ("test", vec!["build"]),
        ] {
            let mut t = TaskConfig::simple(format!("echo {name}"), vec![]);
            t.deps = deps.into_iter().map(String::from).collect();
            tasks.insert(name.into(), t);
        }
        let cfg = CelerusConfig {
            engine: EngineConfig::default(),
            tasks,
        };
        assert!(cfg.validate().is_ok());
        assert_eq!(
            cfg.select_tasks(&["test".into()]).unwrap(),
            vec!["build", "lint", "test"]
        );
    }

    #[test]
    fn supports_default_tasks_and_composite_group_tasks() {
        let mut tasks = BTreeMap::new();
        tasks.insert("lint".into(), TaskConfig::simple("echo lint", vec![]));
        tasks.insert("test".into(), TaskConfig::simple("echo test", vec![]));
        tasks.insert("nightly".into(), TaskConfig::simple("echo nightly", vec![]));
        let mut gate = TaskConfig::simple("", vec![]);
        gate.deps = vec!["lint".into(), "test".into()];
        assert!(gate.is_group());
        tasks.insert("gate".into(), gate);

        let cfg = CelerusConfig {
            engine: EngineConfig {
                default_tasks: vec!["gate".into()],
                ..EngineConfig::default()
            },
            tasks,
        };
        assert!(cfg.validate().is_ok());
        // Omitting task arguments runs only default_tasks + transitive deps (excluding `nightly`).
        assert_eq!(cfg.select_tasks(&[]).unwrap(), vec!["gate", "lint", "test"]);

        // Empty command with no dependencies must still be rejected.
        let bad = CelerusConfig {
            engine: EngineConfig::default(),
            tasks: BTreeMap::from([("empty".into(), TaskConfig::simple("   ", vec![]))]),
        };
        assert!(bad.validate().is_err());

        // Unknown default task must be rejected.
        let bad_default = CelerusConfig {
            engine: EngineConfig {
                default_tasks: vec!["missing".into()],
                ..EngineConfig::default()
            },
            tasks: BTreeMap::from([("lint".into(), TaskConfig::simple("echo lint", vec![]))]),
        };
        assert!(bad_default.validate().is_err());
    }
}
