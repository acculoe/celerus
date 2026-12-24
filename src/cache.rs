// Copyright 2026 Acculoe Futureworks
// Licensed under the Apache License, Version 2.0

use crate::config::TaskConfig;
use globset::{Glob, GlobSet, GlobSetBuilder};
use ignore::WalkBuilder;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

const STAT_CACHE_MAGIC: &[u8; 6] = b"CLSC02";
const ACTION_CACHE_MAGIC: &[u8; 6] = b"CLAC01";

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Write bytes atomically via sibling temp file + rename so concurrent runs or
/// abrupt signals (SIGTERM/SIGKILL) never leave truncated cache entries on disk.
fn atomic_write(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = path.with_extension(format!("tmp.{}.{seq}", std::process::id()));
    if let Err(err) = fs::write(&tmp, bytes) {
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }
    if let Err(err) = fs::rename(&tmp, path) {
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }
    Ok(())
}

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct StatEntry {
    size: u64,
    mtime_sec: i64,
    mtime_nsec: u32,
    inode: u64,
    hash: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct DirStamp {
    rel: String,
    mtime_sec: i64,
    mtime_nsec: u32,
}

/// Compact binary mtime+size+inode -> BLAKE3 hash cache + directory-mtime tree snapshot
/// stored at `.celerus/stat_cache.bin`.
///
/// Uses racy-git protection: entries and directory stamps with `mtime_sec >= saved_at_sec`
/// are re-verified so same-second edits or file creations are never missed.
pub struct StatCache {
    path: PathBuf,
    saved_at_sec: i64,
    entries: HashMap<String, StatEntry>,
    dir_stamps: Vec<DirStamp>,
    cached_tree: Vec<String>,
    dirty: bool,
}

impl StatCache {
    pub fn load(root: &Path) -> Self {
        let path = root.join(".celerus/stat_cache.bin");
        let mut cache = Self {
            path: path.clone(),
            saved_at_sec: 0,
            entries: HashMap::new(),
            dir_stamps: Vec::new(),
            cached_tree: Vec::new(),
            dirty: false,
        };
        let Ok(bytes) = fs::read(&path) else {
            return cache;
        };
        if bytes.len() < 18 || &bytes[0..6] != STAT_CACHE_MAGIC {
            return cache;
        }
        let mut pos = 6usize;
        let Some(saved_at) = read_i64(&bytes, &mut pos) else {
            return cache;
        };
        let Some(count) = read_u32(&bytes, &mut pos) else {
            return cache;
        };
        cache.saved_at_sec = saved_at;
        cache.entries.reserve(count as usize);

        for _ in 0..count {
            let Some(rel) = read_str(&bytes, &mut pos) else {
                return cache;
            };
            let Some(size) = read_u64(&bytes, &mut pos) else {
                return cache;
            };
            let Some(mtime_sec) = read_i64(&bytes, &mut pos) else {
                return cache;
            };
            let Some(mtime_nsec) = read_u32(&bytes, &mut pos) else {
                return cache;
            };
            let Some(inode) = read_u64(&bytes, &mut pos) else {
                return cache;
            };
            if pos + 32 > bytes.len() {
                return cache;
            }
            let mut hash = [0u8; 32];
            hash.copy_from_slice(&bytes[pos..pos + 32]);
            pos += 32;
            cache.entries.insert(
                rel,
                StatEntry {
                    size,
                    mtime_sec,
                    mtime_nsec,
                    inode,
                    hash,
                },
            );
        }

        if let Some(dir_count) = read_u32(&bytes, &mut pos) {
            cache.dir_stamps.reserve(dir_count as usize);
            for _ in 0..dir_count {
                let Some(rel) = read_str(&bytes, &mut pos) else {
                    cache.dir_stamps.clear();
                    return cache;
                };
                let Some(mtime_sec) = read_i64(&bytes, &mut pos) else {
                    cache.dir_stamps.clear();
                    return cache;
                };
                let Some(mtime_nsec) = read_u32(&bytes, &mut pos) else {
                    cache.dir_stamps.clear();
                    return cache;
                };
                cache.dir_stamps.push(DirStamp {
                    rel,
                    mtime_sec,
                    mtime_nsec,
                });
            }
        }

        if let Some(tree_count) = read_u32(&bytes, &mut pos) {
            cache.cached_tree.reserve(tree_count as usize);
            for _ in 0..tree_count {
                let Some(rel) = read_str(&bytes, &mut pos) else {
                    cache.cached_tree.clear();
                    return cache;
                };
                cache.cached_tree.push(rel);
            }
        }

        cache
    }

    pub fn save_if_dirty(&mut self) {
        if !self.dirty {
            return;
        }
        if let Some(parent) = self.path.parent() {
            let _ = fs::create_dir_all(parent);
        }
        let now_sec = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);
        let mut buf = Vec::with_capacity(
            32 + self.entries.len() * 88 + self.dir_stamps.len() * 32 + self.cached_tree.len() * 32,
        );
        buf.extend_from_slice(STAT_CACHE_MAGIC);
        buf.extend_from_slice(&now_sec.to_le_bytes());
        buf.extend_from_slice(&(self.entries.len() as u32).to_le_bytes());
        for (rel, e) in &self.entries {
            write_str(&mut buf, rel);
            buf.extend_from_slice(&e.size.to_le_bytes());
            buf.extend_from_slice(&e.mtime_sec.to_le_bytes());
            buf.extend_from_slice(&e.mtime_nsec.to_le_bytes());
            buf.extend_from_slice(&e.inode.to_le_bytes());
            buf.extend_from_slice(&e.hash);
        }
        buf.extend_from_slice(&(self.dir_stamps.len() as u32).to_le_bytes());
        for d in &self.dir_stamps {
            write_str(&mut buf, &d.rel);
            buf.extend_from_slice(&d.mtime_sec.to_le_bytes());
            buf.extend_from_slice(&d.mtime_nsec.to_le_bytes());
        }
        buf.extend_from_slice(&(self.cached_tree.len() as u32).to_le_bytes());
        for f in &self.cached_tree {
            write_str(&mut buf, f);
        }

        if atomic_write(&self.path, &buf).is_ok() {
            self.saved_at_sec = now_sec;
            self.dirty = false;
        }
    }

    /// Validate that every watched directory (and `.gitignore`, if present) has an unchanged
    /// mtime strictly older than `saved_at_sec`. If valid, the cached file list can be reused
    /// with zero directory walks or `.gitignore` parsing.
    fn tree_is_fresh(&self, root: &Path) -> bool {
        if self.dir_stamps.is_empty() || self.saved_at_sec <= 0 {
            return false;
        }
        for stamp in &self.dir_stamps {
            let full = if stamp.rel.is_empty() {
                root.to_path_buf()
            } else {
                root.join(&stamp.rel)
            };
            let Ok(meta) = fs::metadata(&full) else {
                return false;
            };
            let (_, mtime_sec, mtime_nsec, _) = extract_stat(&meta);
            if mtime_sec != stamp.mtime_sec
                || mtime_nsec != stamp.mtime_nsec
                || mtime_sec >= self.saved_at_sec
            {
                return false;
            }
        }
        true
    }

    fn update_tree(&mut self, dir_stamps: Vec<DirStamp>, cached_tree: Vec<String>) {
        let racy = dir_stamps.iter().any(|d| d.mtime_sec >= self.saved_at_sec);
        if self.dir_stamps != dir_stamps || self.cached_tree != cached_tree || racy {
            self.dir_stamps = dir_stamps;
            self.cached_tree = cached_tree;
            self.dirty = true;
        }
    }

    fn lookup(
        &self,
        norm: &str,
        size: u64,
        mtime_sec: i64,
        mtime_nsec: u32,
        inode: u64,
    ) -> Option<[u8; 32]> {
        let entry = self.entries.get(norm)?;
        if entry.size == size
            && entry.mtime_sec == mtime_sec
            && entry.mtime_nsec == mtime_nsec
            && entry.inode == inode
            && mtime_sec < self.saved_at_sec
        {
            Some(entry.hash)
        } else {
            None
        }
    }

    fn record(
        &mut self,
        norm: String,
        size: u64,
        mtime_sec: i64,
        mtime_nsec: u32,
        inode: u64,
        hash: [u8; 32],
    ) {
        let next = StatEntry {
            size,
            mtime_sec,
            mtime_nsec,
            inode,
            hash,
        };
        if self.entries.get(&norm).copied() != Some(next) || mtime_sec >= self.saved_at_sec {
            self.entries.insert(norm, next);
            self.dirty = true;
        }
    }
}

/// Fast pattern matcher that handles common literal, `prefix/**/*.ext`, `prefix/**/*`,
/// and `*.ext` patterns in nanoseconds without compiling a `GlobSet` regex automaton,
/// falling back to `GlobSet` for arbitrary glob syntax.
enum FastMatcher {
    Fast(Vec<SimpleRule>),
    Glob(GlobSet),
}

enum SimpleRule {
    Exact(String),
    PrefixSuffix { prefix: String, suffix: String },
    PrefixAny(String),
    Suffix(String),
}

impl FastMatcher {
    fn compile(patterns: &[String], task_name: &str) -> Result<Self, String> {
        let mut rules = Vec::with_capacity(patterns.len());
        for pat in patterns {
            if let Some(rule) = try_parse_simple_rule(pat) {
                rules.push(rule);
            } else {
                return Ok(Self::Glob(compile_globs(patterns, task_name)?));
            }
        }
        Ok(Self::Fast(rules))
    }

    /// Return sorted, deduplicated literal paths when every input pattern is an exact path
    /// (zero glob wildcards), enabling O(k) hashing without walking the full repository tree.
    fn exact_paths(&self) -> Option<Vec<String>> {
        let Self::Fast(rules) = self else {
            return None;
        };
        let mut paths = Vec::with_capacity(rules.len());
        for rule in rules {
            match rule {
                SimpleRule::Exact(p) => paths.push(p.replace('\\', "/")),
                _ => return None,
            }
        }
        paths.sort();
        paths.dedup();
        Some(paths)
    }

    #[inline]
    fn is_match(&self, norm: &str) -> bool {
        match self {
            Self::Fast(rules) => rules.iter().any(|r| match r {
                SimpleRule::Exact(s) => norm == s,
                SimpleRule::PrefixSuffix { prefix, suffix } => {
                    norm.starts_with(prefix.as_str()) && norm.ends_with(suffix.as_str())
                }
                SimpleRule::PrefixAny(prefix) => norm.starts_with(prefix.as_str()),
                SimpleRule::Suffix(suffix) => {
                    !norm.contains('/') && norm.ends_with(suffix.as_str())
                }
            }),
            Self::Glob(gs) => gs.is_match(norm),
        }
    }
}

fn has_glob_meta(s: &str) -> bool {
    s.contains('*') || s.contains('?') || s.contains('[') || s.contains('{') || s.contains('\\')
}

fn try_parse_simple_rule(pat: &str) -> Option<SimpleRule> {
    if !has_glob_meta(pat) {
        return Some(SimpleRule::Exact(pat.to_string()));
    }
    if let Some(rest) = pat.strip_prefix("*.")
        && !has_glob_meta(rest)
        && !rest.contains('/')
    {
        return Some(SimpleRule::Suffix(format!(".{rest}")));
    }
    if let Some((prefix, tail)) = pat.split_once("/**/")
        && !has_glob_meta(prefix)
    {
        if tail == "*" {
            return Some(SimpleRule::PrefixAny(format!("{prefix}/")));
        }
        if let Some(ext) = tail.strip_prefix("*.")
            && !has_glob_meta(ext)
            && !ext.contains('/')
        {
            return Some(SimpleRule::PrefixSuffix {
                prefix: format!("{prefix}/"),
                suffix: format!(".{ext}"),
            });
        }
    }
    if let Some(prefix) = pat.strip_suffix("/**")
        && !has_glob_meta(prefix)
    {
        return Some(SimpleRule::PrefixAny(format!("{prefix}/")));
    }
    None
}

/// Single-walk workspace file index + directory-mtime tree cache + in-memory session hash cache
/// backed by `StatCache`, with parallel BLAKE3 hashing when multiple files miss the stat cache.
pub struct WorkspaceIndex {
    root: PathBuf,
    files: Option<Vec<String>>,
    session_hashes: HashMap<String, [u8; 32]>,
    stat_cache: StatCache,
}

impl WorkspaceIndex {
    pub fn open(root: &Path) -> Self {
        Self {
            root: root.to_path_buf(),
            files: None,
            session_hashes: HashMap::new(),
            stat_cache: StatCache::load(root),
        }
    }

    fn ensure_walked(&mut self) {
        if self.files.is_some() {
            return;
        }
        // Fast path: if every directory mtime (and .gitignore) is unchanged since last walk,
        // reuse the cached file list with zero directory traversal or .gitignore parsing.
        if self.stat_cache.tree_is_fresh(&self.root) {
            self.files = Some(self.stat_cache.cached_tree.clone());
            return;
        }

        let mut builder = WalkBuilder::new(&self.root);
        builder
            .hidden(false)
            .git_ignore(true)
            .git_global(true)
            .git_exclude(true)
            .filter_entry(|e| {
                let name = e.file_name().to_str().unwrap_or("");
                !matches!(name, ".git" | ".celerus" | "node_modules" | "target")
            });

        let mut list = Vec::new();
        let mut dir_stamps = Vec::new();
        for entry in builder.build().flatten() {
            let Some(ft) = entry.file_type() else {
                continue;
            };
            if ft.is_dir() {
                if let Ok(rel) = entry.path().strip_prefix(&self.root)
                    && let Ok(meta) = entry.metadata()
                {
                    let (_, mtime_sec, mtime_nsec, _) = extract_stat(&meta);
                    dir_stamps.push(DirStamp {
                        rel: normalize_rel_path(rel),
                        mtime_sec,
                        mtime_nsec,
                    });
                }
            } else if ft.is_file()
                && let Ok(rel) = entry.path().strip_prefix(&self.root)
            {
                let norm = normalize_rel_path(rel);
                if (norm == ".gitignore" || norm.ends_with("/.gitignore"))
                    && let Ok(meta) = entry.metadata()
                {
                    let (_, mtime_sec, mtime_nsec, _) = extract_stat(&meta);
                    dir_stamps.push(DirStamp {
                        rel: norm.clone(),
                        mtime_sec,
                        mtime_nsec,
                    });
                }
                list.push(norm);
            }
        }
        list.sort();
        dir_stamps.sort_by(|a, b| a.rel.cmp(&b.rel));
        self.stat_cache.update_tree(dir_stamps, list.clone());
        self.files = Some(list);
    }

    /// Resolve BLAKE3 hashes for a slice of normalized relative paths.
    /// Hits session cache -> stat cache; hashes any uncached misses in parallel across CPU cores.
    fn resolve_hashes(&mut self, paths: &[String]) -> Vec<Option<[u8; 32]>> {
        let mut out = vec![None; paths.len()];
        let mut misses: Vec<(usize, String, PathBuf, u64, i64, u32, u64)> = Vec::new();

        for (i, norm) in paths.iter().enumerate() {
            if let Some(&h) = self.session_hashes.get(norm) {
                out[i] = Some(h);
                continue;
            }
            let full = self.root.join(norm);
            let Ok(meta) = fs::metadata(&full) else {
                continue;
            };
            let (size, mtime_sec, mtime_nsec, inode) = extract_stat(&meta);
            if let Some(cached) = self
                .stat_cache
                .lookup(norm, size, mtime_sec, mtime_nsec, inode)
            {
                self.session_hashes.insert(norm.clone(), cached);
                out[i] = Some(cached);
                continue;
            }
            misses.push((i, norm.clone(), full, size, mtime_sec, mtime_nsec, inode));
        }

        if misses.is_empty() {
            return out;
        }

        if misses.len() >= 8 {
            // Parallel BLAKE3 hashing across available cores using std::thread::scope (zero deps).
            let threads = thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(2)
                .min(misses.len());
            let chunk_size = misses.len().div_ceil(threads);
            let computed = thread::scope(|s| {
                let mut handles = Vec::with_capacity(threads);
                for chunk in misses.chunks(chunk_size) {
                    handles.push(s.spawn(move || {
                        chunk
                            .iter()
                            .map(|(idx, norm, full, size, ms, mns, ino)| {
                                let h = fs::read(full).ok().map(|b| *blake3::hash(&b).as_bytes());
                                (*idx, norm.clone(), *size, *ms, *mns, *ino, h)
                            })
                            .collect::<Vec<_>>()
                    }));
                }
                handles
                    .into_iter()
                    .flat_map(|h| h.join().unwrap_or_default())
                    .collect::<Vec<_>>()
            });

            for (idx, norm, size, mtime_sec, mtime_nsec, inode, hash_opt) in computed {
                if let Some(hash) = hash_opt {
                    self.stat_cache
                        .record(norm.clone(), size, mtime_sec, mtime_nsec, inode, hash);
                    self.session_hashes.insert(norm, hash);
                    out[idx] = Some(hash);
                }
            }
        } else {
            for (idx, norm, full, size, mtime_sec, mtime_nsec, inode) in misses {
                if let Ok(bytes) = fs::read(&full) {
                    let hash = *blake3::hash(&bytes).as_bytes();
                    self.stat_cache
                        .record(norm.clone(), size, mtime_sec, mtime_nsec, inode, hash);
                    self.session_hashes.insert(norm, hash);
                    out[idx] = Some(hash);
                }
            }
        }

        out
    }

    /// Return the BLAKE3 hash of a single workspace-relative file.
    pub fn file_hash(&mut self, rel: &Path, norm: &str) -> Option<[u8; 32]> {
        if let Some(&h) = self.session_hashes.get(norm) {
            return Some(h);
        }
        let full = self.root.join(rel);
        let meta = fs::metadata(&full).ok()?;
        let (size, mtime_sec, mtime_nsec, inode) = extract_stat(&meta);

        if let Some(cached) = self
            .stat_cache
            .lookup(norm, size, mtime_sec, mtime_nsec, inode)
        {
            self.session_hashes.insert(norm.to_string(), cached);
            return Some(cached);
        }

        let bytes = fs::read(&full).ok()?;
        let hash = *blake3::hash(&bytes).as_bytes();
        self.stat_cache
            .record(norm.to_string(), size, mtime_sec, mtime_nsec, inode, hash);
        self.session_hashes.insert(norm.to_string(), hash);
        Some(hash)
    }

    /// Record a known hash for a file (e.g. right after capturing an output artifact).
    pub fn record_known_hash(&mut self, full: &Path, norm: &str, hash: [u8; 32]) {
        if let Ok(meta) = fs::metadata(full) {
            let (size, mtime_sec, mtime_nsec, inode) = extract_stat(&meta);
            self.stat_cache
                .record(norm.to_string(), size, mtime_sec, mtime_nsec, inode, hash);
            self.session_hashes.insert(norm.to_string(), hash);
        }
    }

    /// Check if `dest` already exists on disk with the exact BLAKE3 hex digest `expected_hex`.
    pub fn file_matches_hex(&mut self, rel: &str, expected_hex: &str) -> bool {
        let Some(hash) = self.file_hash(Path::new(rel), rel) else {
            return false;
        };
        blake3::Hash::from_bytes(hash).to_hex().as_str() == expected_hex
    }

    pub fn flush(&mut self) {
        self.stat_cache.save_if_dirty();
    }
}

pub struct ActionCache {
    dir: PathBuf,
    blobs_dir: PathBuf,
}

impl ActionCache {
    pub fn open(root: &Path) -> Result<Self, String> {
        let dir = root.join(".celerus/cache");
        let blobs_dir = dir.join("blobs");
        if !blobs_dir.is_dir() {
            fs::create_dir_all(&blobs_dir)
                .map_err(|e| format!("failed to create cache dir {}: {e}", blobs_dir.display()))?;
        }
        Ok(Self { dir, blobs_dir })
    }

    #[cfg(test)]
    pub fn compute_digest(
        root: &Path,
        task_name: &str,
        task: &TaskConfig,
        dep_digests: &[(String, String)],
        sandboxed: bool,
    ) -> Result<String, String> {
        let mut index = WorkspaceIndex::open(root);
        let digest =
            Self::compute_digest_indexed(&mut index, task_name, task, dep_digests, sandboxed)?;
        index.flush();
        Ok(digest)
    }

    pub fn compute_digest_indexed(
        index: &mut WorkspaceIndex,
        task_name: &str,
        task: &TaskConfig,
        dep_digests: &[(String, String)],
        sandboxed: bool,
    ) -> Result<String, String> {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"celerus-ac-v3\0");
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
            let matcher = FastMatcher::compile(&task.inputs, task_name)?;
            let matched: Vec<String> = if let Some(exact) = matcher.exact_paths() {
                exact
            } else {
                index.ensure_walked();
                index
                    .files
                    .as_ref()
                    .map(|files| {
                        files
                            .iter()
                            .filter(|norm| matcher.is_match(norm.as_str()))
                            .cloned()
                            .collect()
                    })
                    .unwrap_or_default()
            };

            let hashes = index.resolve_hashes(&matched);
            for (norm, hash_opt) in matched.into_iter().zip(hashes) {
                if let Some(file_hash) = hash_opt {
                    hasher.update(b"\0file:");
                    hasher.update(norm.as_bytes());
                    hasher.update(b"\0");
                    hasher.update(&file_hash);
                }
            }
        }

        Ok(hasher.finalize().to_hex().to_string())
    }

    /// Snapshot output files matching `patterns` into content-addressed blobs.
    #[cfg(test)]
    pub fn capture_outputs(
        &self,
        root: &Path,
        task_name: &str,
        patterns: &[String],
    ) -> Result<Vec<CachedArtifact>, String> {
        self.capture_outputs_indexed(root, task_name, patterns, None)
    }

    pub fn capture_outputs_indexed(
        &self,
        root: &Path,
        task_name: &str,
        patterns: &[String],
        mut index: Option<&mut WorkspaceIndex>,
    ) -> Result<Vec<CachedArtifact>, String> {
        if patterns.is_empty() {
            return Ok(vec![]);
        }
        let globset = compile_globs(patterns, task_name)?;
        // Outputs are often gitignored (e.g. dist/, build/, target/), so disable gitignore filtering here.
        let matched = walk_output_files(root, &globset, patterns);
        let mut artifacts = Vec::new();
        for rel in matched {
            let full = root.join(&rel);
            let Ok(bytes) = fs::read(&full) else {
                continue;
            };
            let hash_obj = blake3::hash(&bytes);
            let blob = hash_obj.to_hex().to_string();
            let blob_path = self.blobs_dir.join(&blob);
            if !blob_path.exists() {
                atomic_write(&blob_path, &bytes).map_err(|e| {
                    format!("failed to store output blob {}: {e}", blob_path.display())
                })?;
            }
            let norm = normalize_rel_path(&rel);
            if let Some(idx) = index.as_deref_mut() {
                idx.record_known_hash(&full, &norm, *hash_obj.as_bytes());
            }
            let executable = is_executable(&full);
            artifacts.push(CachedArtifact {
                path: norm,
                blob,
                executable,
            });
        }
        Ok(artifacts)
    }

    /// Restore cached output artifacts back into the workspace.
    /// Returns `false` if any referenced blob is missing (triggering a clean cache miss).
    #[cfg(test)]
    pub fn restore_outputs(
        &self,
        root: &Path,
        artifacts: &[CachedArtifact],
    ) -> Result<bool, String> {
        self.restore_outputs_indexed(root, artifacts, None)
    }

    /// Fast-path output restoration: skips copying any artifact whose on-disk destination
    /// already matches the cached BLAKE3 blob hash (verified via `WorkspaceIndex` stat cache).
    pub fn restore_outputs_indexed(
        &self,
        root: &Path,
        artifacts: &[CachedArtifact],
        mut index: Option<&mut WorkspaceIndex>,
    ) -> Result<bool, String> {
        for art in artifacts {
            let blob_path = self.blobs_dir.join(&art.blob);
            if !blob_path.exists() {
                return Ok(false);
            }
            let dest = root.join(&art.path);

            // Fast path: if destination already matches the cached blob hash, skip copying!
            let already_matches = if let Some(idx) = index.as_deref_mut() {
                idx.file_matches_hex(&art.path, &art.blob)
            } else {
                false
            };

            if already_matches {
                if art.executable && !is_executable(&dest) {
                    set_executable(&dest);
                }
                continue;
            }

            if let Some(parent) = dest.parent() {
                fs::create_dir_all(parent)
                    .map_err(|e| format!("failed to create dir {}: {e}", parent.display()))?;
            }
            fs::copy(&blob_path, &dest)
                .map_err(|e| format!("failed to restore output {}: {e}", dest.display()))?;
            if art.executable {
                set_executable(&dest);
            }
            if let Some(idx) = index.as_deref_mut()
                && let Ok(hash) = blake3::Hash::from_hex(&art.blob)
            {
                idx.record_known_hash(&dest, &art.path, *hash.as_bytes());
            }
        }
        Ok(true)
    }

    fn bin_entry_path(&self, digest: &str) -> PathBuf {
        self.dir.join(format!("{digest}.bin"))
    }

    fn json_entry_path(&self, digest: &str) -> PathBuf {
        self.dir.join(format!("{digest}.json"))
    }

    pub fn get(&self, digest: &str) -> Option<CachedOutcome> {
        if let Ok(bytes) = fs::read(self.bin_entry_path(digest))
            && let Some(outcome) = decode_outcome_bin(&bytes)
        {
            return Some(outcome);
        }
        let raw = fs::read_to_string(self.json_entry_path(digest)).ok()?;
        serde_json::from_str(&raw).ok()
    }

    pub fn put(&self, outcome: &CachedOutcome) -> Result<(), String> {
        let bytes = encode_outcome_bin(outcome);
        atomic_write(&self.bin_entry_path(&outcome.digest), &bytes)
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
                if !path.is_file() {
                    continue;
                }
                let outcome = if path.extension().and_then(|s| s.to_str()) == Some("bin") {
                    fs::read(&path).ok().and_then(|b| decode_outcome_bin(&b))
                } else {
                    fs::read_to_string(&path)
                        .ok()
                        .and_then(|raw| serde_json::from_str::<CachedOutcome>(&raw).ok())
                };
                if let Some(outcome) = outcome {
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

fn encode_outcome_bin(o: &CachedOutcome) -> Vec<u8> {
    let mut buf = Vec::with_capacity(
        64 + o.digest.len()
            + o.task.len()
            + o.stdout.len()
            + o.stderr.len()
            + o.artifacts.len() * 96,
    );
    buf.extend_from_slice(ACTION_CACHE_MAGIC);
    buf.extend_from_slice(&o.exit_code.to_le_bytes());
    buf.extend_from_slice(&o.duration_ms.to_le_bytes());
    buf.extend_from_slice(&o.timestamp.to_le_bytes());
    write_str(&mut buf, &o.digest);
    write_str(&mut buf, &o.task);
    write_str(&mut buf, &o.stdout);
    write_str(&mut buf, &o.stderr);
    buf.extend_from_slice(&(o.artifacts.len() as u32).to_le_bytes());
    for art in &o.artifacts {
        write_str(&mut buf, &art.path);
        write_str(&mut buf, &art.blob);
        buf.push(u8::from(art.executable));
    }
    buf
}

fn decode_outcome_bin(bytes: &[u8]) -> Option<CachedOutcome> {
    if bytes.len() < 26 || &bytes[0..6] != ACTION_CACHE_MAGIC {
        return None;
    }
    let mut pos = 6usize;
    let exit_code = read_i32(bytes, &mut pos)?;
    let duration_ms = read_u64(bytes, &mut pos)?;
    let timestamp = read_u64(bytes, &mut pos)?;
    let digest = read_str(bytes, &mut pos)?;
    let task = read_str(bytes, &mut pos)?;
    let stdout = read_str(bytes, &mut pos)?;
    let stderr = read_str(bytes, &mut pos)?;
    let art_count = read_u32(bytes, &mut pos)? as usize;
    let mut artifacts = Vec::with_capacity(art_count);
    for _ in 0..art_count {
        let path = read_str(bytes, &mut pos)?;
        let blob = read_str(bytes, &mut pos)?;
        if pos >= bytes.len() {
            return None;
        }
        let executable = bytes[pos] != 0;
        pos += 1;
        artifacts.push(CachedArtifact {
            path,
            blob,
            executable,
        });
    }
    Some(CachedOutcome {
        digest,
        task,
        exit_code,
        stdout,
        stderr,
        duration_ms,
        timestamp,
        artifacts,
    })
}

fn write_str(buf: &mut Vec<u8>, s: &str) {
    let bytes = s.as_bytes();
    buf.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    buf.extend_from_slice(bytes);
}

fn read_u32(bytes: &[u8], pos: &mut usize) -> Option<u32> {
    if *pos + 4 > bytes.len() {
        return None;
    }
    let val = u32::from_le_bytes(bytes[*pos..*pos + 4].try_into().ok()?);
    *pos += 4;
    Some(val)
}

fn read_i32(bytes: &[u8], pos: &mut usize) -> Option<i32> {
    if *pos + 4 > bytes.len() {
        return None;
    }
    let val = i32::from_le_bytes(bytes[*pos..*pos + 4].try_into().ok()?);
    *pos += 4;
    Some(val)
}

fn read_u64(bytes: &[u8], pos: &mut usize) -> Option<u64> {
    if *pos + 8 > bytes.len() {
        return None;
    }
    let val = u64::from_le_bytes(bytes[*pos..*pos + 8].try_into().ok()?);
    *pos += 8;
    Some(val)
}

fn read_i64(bytes: &[u8], pos: &mut usize) -> Option<i64> {
    if *pos + 8 > bytes.len() {
        return None;
    }
    let val = i64::from_le_bytes(bytes[*pos..*pos + 8].try_into().ok()?);
    *pos += 8;
    Some(val)
}

fn read_str(bytes: &[u8], pos: &mut usize) -> Option<String> {
    let len = read_u32(bytes, pos)? as usize;
    if *pos + len > bytes.len() {
        return None;
    }
    let s = std::str::from_utf8(&bytes[*pos..*pos + len]).ok()?;
    *pos += len;
    Some(s.to_string())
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

/// Walk output files matching `globset`. Handles literal file paths (like `target/release/celerus`)
/// directly in O(1) without walking `target/`, and walks only when glob wildcards are present.
fn walk_output_files(root: &Path, globset: &GlobSet, patterns: &[String]) -> Vec<PathBuf> {
    let mut matched = Vec::new();
    let mut has_wildcards = false;
    for pat in patterns {
        if has_glob_meta(pat) {
            has_wildcards = true;
        } else {
            let candidate = root.join(pat);
            if candidate.is_file() {
                matched.push(PathBuf::from(pat));
            }
        }
    }
    if has_wildcards {
        let mut builder = WalkBuilder::new(root);
        builder
            .hidden(false)
            .git_ignore(false)
            .git_global(false)
            .git_exclude(false)
            .filter_entry(|e| {
                let name = e.file_name().to_str().unwrap_or("");
                !matches!(name, ".git" | ".celerus" | "node_modules")
            });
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
    }
    matched.sort();
    matched.dedup();
    matched
}

fn normalize_rel_path(rel: &Path) -> String {
    rel.to_string_lossy().replace('\\', "/")
}

fn extract_stat(meta: &fs::Metadata) -> (u64, i64, u32, u64) {
    let size = meta.len();
    let (mtime_sec, mtime_nsec) = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| (d.as_secs() as i64, d.subsec_nanos()))
        .unwrap_or((0, 0));
    #[cfg(unix)]
    let inode = {
        use std::os::unix::fs::MetadataExt;
        meta.ino()
    };
    #[cfg(not(unix))]
    let inode = 0u64;
    (size, mtime_sec, mtime_nsec, inode)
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

    #[test]
    fn indexed_restore_skips_unchanged_outputs_and_replaces_modified_ones() {
        let tmp = tempfile::tempdir().unwrap();
        let cache = ActionCache::open(tmp.path()).unwrap();
        let mut index = WorkspaceIndex::open(tmp.path());
        let dist = tmp.path().join("dist");
        fs::create_dir_all(&dist).unwrap();
        fs::write(dist.join("out.bin"), "original-bytes").unwrap();

        let artifacts = cache
            .capture_outputs_indexed(
                tmp.path(),
                "build",
                &["dist/out.bin".into()],
                Some(&mut index),
            )
            .unwrap();
        assert_eq!(artifacts.len(), 1);

        // Unchanged output: fast path succeeds
        assert!(
            cache
                .restore_outputs_indexed(tmp.path(), &artifacts, Some(&mut index))
                .unwrap()
        );
        assert_eq!(
            fs::read_to_string(dist.join("out.bin")).unwrap(),
            "original-bytes"
        );

        // Tamper with output and use fresh index: must restore original bytes
        fs::write(dist.join("out.bin"), "corrupted").unwrap();
        let mut fresh_index = WorkspaceIndex::open(tmp.path());
        assert!(
            cache
                .restore_outputs_indexed(tmp.path(), &artifacts, Some(&mut fresh_index))
                .unwrap()
        );
        assert_eq!(
            fs::read_to_string(dist.join("out.bin")).unwrap(),
            "original-bytes"
        );
    }

    #[test]
    fn binary_action_cache_roundtrip() {
        let tmp = tempfile::tempdir().unwrap();
        let cache = ActionCache::open(tmp.path()).unwrap();
        let outcome = CachedOutcome {
            digest: "abcdef123456".into(),
            task: "test".into(),
            exit_code: 0,
            stdout: "all green\n".into(),
            stderr: String::new(),
            duration_ms: 42,
            timestamp: 1_700_000_000,
            artifacts: vec![CachedArtifact {
                path: "dist/app".into(),
                blob: "deadbeef".into(),
                executable: true,
            }],
        };
        cache.put(&outcome).unwrap();
        let loaded = cache.get("abcdef123456").unwrap();
        assert_eq!(loaded.digest, outcome.digest);
        assert_eq!(loaded.task, outcome.task);
        assert_eq!(loaded.stdout, outcome.stdout);
        assert_eq!(loaded.artifacts.len(), 1);
        assert!(loaded.artifacts[0].executable);
    }

    #[test]
    fn exact_inputs_hash_without_walking_workspace() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join("manifest.json"), r#"{"v":1}"#).unwrap();
        fs::create_dir_all(tmp.path().join("nested")).unwrap();
        fs::write(tmp.path().join("nested/other.txt"), "untouched").unwrap();

        let task = TaskConfig::simple("echo ok", vec!["manifest.json".into()]);
        let mut index = WorkspaceIndex::open(tmp.path());
        let d1 = ActionCache::compute_digest_indexed(&mut index, "t", &task, &[], false).unwrap();
        // Exact-path fast path must NOT walk the repository tree.
        assert!(index.files.is_none());

        fs::write(tmp.path().join("manifest.json"), r#"{"v":2}"#).unwrap();
        let mut fresh_index = WorkspaceIndex::open(tmp.path());
        let d2 =
            ActionCache::compute_digest_indexed(&mut fresh_index, "t", &task, &[], false).unwrap();
        assert!(fresh_index.files.is_none());
        assert_ne!(d1, d2);
    }
}
