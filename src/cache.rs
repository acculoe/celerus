// Copyright 2026 Acculoe Futureworks
// Licensed under the Apache License, Version 2.0

use crate::config::TaskConfig;
use globset::{Glob, GlobSet, GlobSetBuilder};
use ignore::WalkBuilder;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CachedArtifact {
    pub path: String,
    pub blob: String,
    pub executable: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CachedOutcome {
    pub digest: String,
    pub task: String,
    pub exit_code: i32,
    pub stdout: String,
    pub stderr: String,
    pub duration_ms: u64,
    pub timestamp: u64,
    #[serde(default)]
    pub artifacts: Vec<CachedArtifact>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct CacheStats {
    pub entries: usize,
    pub blobs: usize,
    pub total_bytes: u64,
}

pub struct ActionCache {
    dir: PathBuf,
    blobs_dir: PathBuf,
}

impl ActionCache {
    pub fn open(root: &Path) -> Result<Self, String> {
        let dir = root.join(".celerus/cache");
        let blobs_dir = dir.join("blobs");
        fs::create_dir_all(&blobs_dir)
            .map_err(|e| format!("failed to create cache dir {}: {e}", blobs_dir.display()))?;
        Ok(Self { dir, blobs_dir })
    }

    pub fn compute_digest(
        root: &Path,
        task_name: &str,
        task: &TaskConfig,
        dep_digests: &[(String, String)],
        sandboxed: bool,
    ) -> Result<String, String> {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"celerus-ac-v2\0");
        hasher.update(task_name.as_bytes());
        hasher.update(b"\0");
        hasher.update(task.cmd.as_bytes());
        hasher.update(b"\0");
        if let Some(cwd) = &task.cwd {
            hasher.update(cwd.as_bytes());
        }
        hasher.update(b"\0");
        hasher.update(if sandboxed {
            b"sandbox=1"
        } else {
            b"sandbox=0"
        });
        hasher.update(if task.offline { b"net=0" } else { b"net=1" });

        for (k, v) in &task.env {
            hasher.update(b"\0env:");
            hasher.update(k.as_bytes());
            hasher.update(b"=");
            hasher.update(v.as_bytes());
        }

        let mut pass_sorted = task.pass_env.clone();
        pass_sorted.sort();
        for key in pass_sorted {
            hasher.update(b"\0pass:");
            hasher.update(key.as_bytes());
            hasher.update(b"=");
            if let Ok(val) = std::env::var(&key) {
                hasher.update(val.as_bytes());
            } else {
                hasher.update(b"<unset>");
            }
        }

        for (dep, dig) in dep_digests {
            hasher.update(b"\0dep:");
            hasher.update(dep.as_bytes());
            hasher.update(b"=");
            hasher.update(dig.as_bytes());
        }

        if !task.inputs.is_empty() {
            let globset = compile_globs(&task.inputs, task_name)?;
            let matched_files = walk_matching_files(root, &globset, true);
            for rel in matched_files {
                let norm = normalize_rel_path(&rel);
                hasher.update(b"\0file:");
                hasher.update(norm.as_bytes());
                hasher.update(b"\0");
                if let Ok(bytes) = fs::read(root.join(&rel)) {
                    hasher.update(&bytes);
                }
            }
        }

        Ok(hasher.finalize().to_hex().to_string())
    }

    /// Snapshot output files matching `patterns` into content-addressed blobs.
    pub fn capture_outputs(
        &self,
        root: &Path,
        task_name: &str,
        patterns: &[String],
    ) -> Result<Vec<CachedArtifact>, String> {
        if patterns.is_empty() {
            return Ok(vec![]);
        }
        let globset = compile_globs(patterns, task_name)?;
        // Outputs are often gitignored (e.g. dist/, build/), so disable gitignore filtering here.
        let matched = walk_matching_files(root, &globset, false);
        let mut artifacts = Vec::new();
        for rel in matched {
            let full = root.join(&rel);
            let Ok(bytes) = fs::read(&full) else {
                continue;
            };
            let blob = blake3::hash(&bytes).to_hex().to_string();
            let blob_path = self.blobs_dir.join(&blob);
            if !blob_path.exists() {
                fs::write(&blob_path, &bytes).map_err(|e| {
                    format!("failed to store output blob {}: {e}", blob_path.display())
                })?;
            }
            let executable = is_executable(&full);
            artifacts.push(CachedArtifact {
                path: normalize_rel_path(&rel),
                blob,
                executable,
            });
        }
        Ok(artifacts)
    }

    /// Restore cached output artifacts back into the workspace.
    /// Returns `false` if any referenced blob is missing (triggering a clean cache miss).
    pub fn restore_outputs(
        &self,
        root: &Path,
        artifacts: &[CachedArtifact],
    ) -> Result<bool, String> {
        for art in artifacts {
            let blob_path = self.blobs_dir.join(&art.blob);
            if !blob_path.exists() {
                return Ok(false);
            }
            let dest = root.join(&art.path);
            if let Some(parent) = dest.parent() {
                fs::create_dir_all(parent)
                    .map_err(|e| format!("failed to create dir {}: {e}", parent.display()))?;
            }
            fs::copy(&blob_path, &dest)
                .map_err(|e| format!("failed to restore output {}: {e}", dest.display()))?;
            if art.executable {
                set_executable(&dest);
            }
        }
        Ok(true)
    }

    fn entry_path(&self, digest: &str) -> PathBuf {
        self.dir.join(format!("{digest}.json"))
    }

    pub fn get(&self, digest: &str) -> Option<CachedOutcome> {
        let raw = fs::read_to_string(self.entry_path(digest)).ok()?;
        serde_json::from_str(&raw).ok()
    }

    pub fn put(&self, outcome: &CachedOutcome) -> Result<(), String> {
        let json = serde_json::to_string(outcome)
            .map_err(|e| format!("failed to serialize cache outcome: {e}"))?;
        fs::write(self.entry_path(&outcome.digest), json)
            .map_err(|e| format!("failed to write cache entry: {e}"))
    }

    pub fn stats(&self) -> CacheStats {
        let mut stats = CacheStats::default();
        if let Ok(entries) = fs::read_dir(&self.dir) {
            for entry in entries.flatten() {
                if let Ok(meta) = entry.metadata()
                    && meta.is_file()
                {
                    stats.entries += 1;
                    stats.total_bytes += meta.len();
                }
            }
        }
        if let Ok(blobs) = fs::read_dir(&self.blobs_dir) {
            for entry in blobs.flatten() {
                if let Ok(meta) = entry.metadata()
                    && meta.is_file()
                {
                    stats.blobs += 1;
                    stats.total_bytes += meta.len();
                }
            }
        }
        stats
    }

    /// Evict oldest action entries (and unreferenced blobs) until total cache size <= `max_bytes`.
    pub fn prune_lru(&self, max_bytes: u64) -> Result<usize, String> {
        let mut total = self.stats().total_bytes;
        if total <= max_bytes {
            return Ok(0);
        }
        let mut entries: Vec<(u64, u64, PathBuf)> = Vec::new();
        if let Ok(dir) = fs::read_dir(&self.dir) {
            for entry in dir.flatten() {
                let path = entry.path();
                if !path.is_file() {
                    continue;
                }
                let Ok(meta) = entry.metadata() else {
                    continue;
                };
                let mtime = meta
                    .modified()
                    .ok()
                    .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                    .map(|d| d.as_secs())
                    .unwrap_or(0);
                entries.push((mtime, meta.len(), path));
            }
        }
        entries.sort_by_key(|(mtime, _, _)| *mtime);

        let mut removed = 0usize;
        for (_, len, path) in entries {
            if total <= max_bytes {
                break;
            }
            if fs::remove_file(&path).is_ok() {
                total = total.saturating_sub(len);
                removed += 1;
            }
        }
        removed += self.gc_unreferenced_blobs();
        Ok(removed)
    }

    fn gc_unreferenced_blobs(&self) -> usize {
        let mut referenced = HashSet::new();
        if let Ok(dir) = fs::read_dir(&self.dir) {
            for entry in dir.flatten() {
                let path = entry.path();
                if path.is_file()
                    && let Ok(raw) = fs::read_to_string(&path)
                    && let Ok(outcome) = serde_json::from_str::<CachedOutcome>(&raw)
                {
                    for art in outcome.artifacts {
                        referenced.insert(art.blob);
                    }
                }
            }
        }
        let mut removed = 0usize;
        if let Ok(blobs) = fs::read_dir(&self.blobs_dir) {
            for entry in blobs.flatten() {
                let path = entry.path();
                if let Some(name) = path.file_name().and_then(|s| s.to_str())
                    && !referenced.contains(name)
                    && fs::remove_file(&path).is_ok()
                {
                    removed += 1;
                }
            }
        }
        removed
    }

    pub fn clean(&self) -> Result<usize, String> {
        let mut removed = 0usize;
        for dir in [&self.dir, &self.blobs_dir] {
            let Ok(entries) = fs::read_dir(dir) else {
                continue;
            };
            for entry in entries.flatten() {
                if entry.path().is_file() && fs::remove_file(entry.path()).is_ok() {
                    removed += 1;
                }
            }
        }
        Ok(removed)
    }
}

fn compile_globs(patterns: &[String], task_name: &str) -> Result<GlobSet, String> {
    let mut builder = GlobSetBuilder::new();
    for pattern in patterns {
        let glob = Glob::new(pattern)
            .map_err(|e| format!("invalid glob '{pattern}' in task '{task_name}': {e}"))?;
        builder.add(glob);
    }
    builder
        .build()
        .map_err(|e| format!("failed to compile globs for '{task_name}': {e}"))
}

fn walk_matching_files(root: &Path, globset: &GlobSet, respect_gitignore: bool) -> Vec<PathBuf> {
    let mut builder = WalkBuilder::new(root);
    builder
        .hidden(false)
        .git_ignore(respect_gitignore)
        .git_global(respect_gitignore)
        .git_exclude(respect_gitignore)
        .filter_entry(|e| {
            let name = e.file_name().to_str().unwrap_or("");
            !matches!(name, ".git" | ".celerus" | "node_modules" | "target")
        });

    let mut matched = Vec::new();
    for entry in builder.build().flatten() {
        if !entry.file_type().is_some_and(|ft| ft.is_file()) {
            continue;
        }
        let Ok(rel) = entry.path().strip_prefix(root) else {
            continue;
        };
        let norm = normalize_rel_path(rel);
        if globset.is_match(norm.as_str()) {
            matched.push(rel.to_path_buf());
        }
    }
    matched.sort();
    matched
}

fn normalize_rel_path(rel: &Path) -> String {
    rel.to_string_lossy().replace('\\', "/")
}

#[cfg(unix)]
fn is_executable(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    fs::metadata(path)
        .map(|m| m.permissions().mode() & 0o111 != 0)
        .unwrap_or(false)
}

#[cfg(not(unix))]
fn is_executable(_path: &Path) -> bool {
    false
}

#[cfg(unix)]
fn set_executable(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    if let Ok(meta) = fs::metadata(path) {
        let mut perms = meta.permissions();
        perms.set_mode(perms.mode() | 0o755);
        let _ = fs::set_permissions(path, perms);
    }
}

#[cfg(not(unix))]
fn set_executable(_path: &Path) {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn digest_changes_when_input_file_changes_and_respects_gitignore() {
        let tmp = tempfile::tempdir().unwrap();
        // Initialize a minimal git dir so `ignore` honors .gitignore
        fs::create_dir_all(tmp.path().join(".git")).unwrap();
        fs::write(tmp.path().join(".gitignore"), "ignored.txt\n").unwrap();
        fs::write(tmp.path().join("hello.txt"), "v1").unwrap();
        fs::write(tmp.path().join("ignored.txt"), "a").unwrap();

        let task = TaskConfig::simple("cat hello.txt", vec!["*.txt".into()]);
        let d1 = ActionCache::compute_digest(tmp.path(), "t", &task, &[], false).unwrap();

        // Changing a gitignored file must NOT invalidate the digest
        fs::write(tmp.path().join("ignored.txt"), "b").unwrap();
        let d_same = ActionCache::compute_digest(tmp.path(), "t", &task, &[], false).unwrap();
        assert_eq!(d1, d_same);

        // Changing a tracked input file MUST invalidate the digest
        fs::write(tmp.path().join("hello.txt"), "v2").unwrap();
        let d2 = ActionCache::compute_digest(tmp.path(), "t", &task, &[], false).unwrap();
        assert_ne!(d1, d2);
    }

    #[test]
    fn captures_and_restores_output_artifacts() {
        let tmp = tempfile::tempdir().unwrap();
        let cache = ActionCache::open(tmp.path()).unwrap();
        let dist = tmp.path().join("dist");
        fs::create_dir_all(&dist).unwrap();
        fs::write(dist.join("bundle.js"), "console.log(42)").unwrap();

        let artifacts = cache
            .capture_outputs(tmp.path(), "build", &["dist/**".into()])
            .unwrap();
        assert_eq!(artifacts.len(), 1);

        // Delete dist/ and verify restore brings it back identically
        fs::remove_dir_all(&dist).unwrap();
        assert!(!dist.join("bundle.js").exists());
        assert!(cache.restore_outputs(tmp.path(), &artifacts).unwrap());
        assert_eq!(
            fs::read_to_string(dist.join("bundle.js")).unwrap(),
            "console.log(42)"
        );
    }
}
