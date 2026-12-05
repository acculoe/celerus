// Copyright 2026 Acculoe Futureworks
// Licensed under the Apache License, Version 2.0

use rusqlite::{Connection, params};
use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::process::Command;

#[derive(Debug, Clone)]
pub struct RunRecord {
    pub task: String,
    pub digest: String,
    pub exit_code: i32,
    pub duration_ms: u64,
    pub cached: bool,
    pub timestamp: u64,
}

#[derive(Debug, Clone)]
pub struct TaskSummary {
    pub task: String,
    pub runs: u64,
    pub failures: u64,
    pub avg_ms: f64,
    pub flake_count: u64,
}

pub struct HistoryStore {
    conn: Connection,
}

impl HistoryStore {
    pub fn open(root: &Path) -> Result<Self, String> {
        let dir = root.join(".celerus");
        fs::create_dir_all(&dir).map_err(|e| format!("failed to create {}: {e}", dir.display()))?;
        let db_path = dir.join("history.db");
        let conn = Connection::open(&db_path)
            .map_err(|e| format!("failed to open {}: {e}", db_path.display()))?;
        let _ = conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA temp_store = MEMORY;
             PRAGMA busy_timeout = 5000;",
        );
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap_or(0);
        if version < 1 {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS runs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    task TEXT NOT NULL,
                    digest TEXT NOT NULL,
                    exit_code INTEGER NOT NULL,
                    duration_ms INTEGER NOT NULL,
                    cached INTEGER NOT NULL,
                    changed_files TEXT NOT NULL,
                    ts INTEGER NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_runs_task_ts ON runs(task, ts DESC);
                CREATE INDEX IF NOT EXISTS idx_runs_digest ON runs(task, digest);
                PRAGMA user_version = 1;",
            )
            .map_err(|e| format!("failed to initialize history schema: {e}"))?;
        }
        Ok(Self { conn })
    }

    #[allow(dead_code)]
    pub fn record(&self, rec: &RunRecord, changed_files: &[String]) -> Result<(), String> {
        let files_json = serde_json::to_string(changed_files).unwrap_or_else(|_| "[]".into());
        self.conn
            .execute(
                "INSERT INTO runs (task, digest, exit_code, duration_ms, cached, changed_files, ts)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    rec.task,
                    rec.digest,
                    rec.exit_code,
                    rec.duration_ms as i64,
                    if rec.cached { 1 } else { 0 },
                    files_json,
                    rec.timestamp as i64,
                ],
            )
            .map_err(|e| format!("failed to record run: {e}"))?;
        Ok(())
    }

    /// Persist all task run records for an execution in a single SQLite transaction.
    pub fn record_batch(
        &mut self,
        records: &[RunRecord],
        changed_files: &[String],
    ) -> Result<(), String> {
        if records.is_empty() {
            return Ok(());
        }
        let files_json = serde_json::to_string(changed_files).unwrap_or_else(|_| "[]".into());
        let tx = self
            .conn
            .transaction()
            .map_err(|e| format!("failed to begin history transaction: {e}"))?;
        {
            let mut stmt = tx
                .prepare_cached(
                    "INSERT INTO runs (task, digest, exit_code, duration_ms, cached, changed_files, ts)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                )
                .map_err(|e| format!("failed to prepare history insert: {e}"))?;
            for rec in records {
                stmt.execute(params![
                    rec.task,
                    rec.digest,
                    rec.exit_code,
                    rec.duration_ms as i64,
                    if rec.cached { 1 } else { 0 },
                    if rec.cached {
                        "[]"
                    } else {
                        files_json.as_str()
                    },
                    rec.timestamp as i64,
                ])
                .map_err(|e| format!("failed to record run: {e}"))?;
            }
        }
        tx.commit()
            .map_err(|e| format!("failed to commit history transaction: {e}"))?;
        Ok(())
    }

    /// Detect whether a task is flaky on this exact digest (previously failed, now passed).
    pub fn is_flake_transition(&self, task: &str, digest: &str, exit_code: i32) -> bool {
        if exit_code != 0 {
            return false;
        }
        let count: i64 = self
            .conn
            .query_row(
                "SELECT COUNT(*) FROM runs WHERE task = ?1 AND digest = ?2 AND exit_code != 0",
                params![task, digest],
                |row| row.get(0),
            )
            .unwrap_or(0);
        count > 0
    }

    /// Predictive Test Selection (PTS) priority score: higher score = run earlier.
    /// Combines file-change failure correlation, recent failure rate, and inverse log-duration.
    pub fn score_tasks(&self, tasks: &[String], changed_files: &[String]) -> HashMap<String, f64> {
        let mut scores = HashMap::new();
        for task in tasks {
            let score = self.score_one(task, changed_files);
            scores.insert(task.clone(), score);
        }
        scores
    }

    fn score_one(&self, task: &str, changed_files: &[String]) -> f64 {
        let Ok(mut stmt) = self.conn.prepare(
            "SELECT exit_code, duration_ms, changed_files FROM runs
             WHERE task = ?1 ORDER BY ts DESC LIMIT 50",
        ) else {
            return 1.0;
        };
        let Ok(rows) = stmt.query_map(params![task], |row| {
            Ok((
                row.get::<_, i32>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, String>(2)?,
            ))
        }) else {
            return 1.0;
        };

        let mut total = 0.0f64;
        let mut failures = 0.0f64;
        let mut dur_sum_ms = 0.0f64;
        let mut correlated_hits = 0.0f64;
        let mut correlated_fails = 0.0f64;

        for row in rows.flatten() {
            let (exit_code, dur_ms, files_json) = row;
            total += 1.0;
            dur_sum_ms += dur_ms.max(1) as f64;
            let failed = exit_code != 0;
            if failed {
                failures += 1.0;
            }
            if !changed_files.is_empty()
                && let Ok(prev_files) = serde_json::from_str::<Vec<String>>(&files_json)
            {
                let overlap = changed_files.iter().any(|f| prev_files.contains(f));
                if overlap {
                    correlated_hits += 1.0;
                    if failed {
                        correlated_fails += 1.0;
                    }
                }
            }
        }

        if total == 0.0 {
            return 1.0;
        }
        let recent_fail_rate = failures / total;
        let corr_fail_prob = if correlated_hits > 0.0 {
            correlated_fails / correlated_hits
        } else {
            0.0
        };
        let avg_secs = (dur_sum_ms / total) / 1000.0;
        let speed_denom = (avg_secs + 1.5).log2().max(0.2);
        (1.0 + 4.0 * corr_fail_prob + 2.0 * recent_fail_rate) / speed_denom
    }

    pub fn summaries(&self) -> Vec<TaskSummary> {
        let Ok(mut stmt) = self.conn.prepare(
            "SELECT
                task,
                COUNT(*) AS runs,
                SUM(CASE WHEN exit_code != 0 THEN 1 ELSE 0 END) AS failures,
                AVG(duration_ms) AS avg_ms,
                (SELECT COUNT(DISTINCT r2.digest) FROM runs r2
                 WHERE r2.task = runs.task AND r2.exit_code = 0
                 AND EXISTS (SELECT 1 FROM runs r3 WHERE r3.task = r2.task AND r3.digest = r2.digest AND r3.exit_code != 0)
                ) AS flakes
             FROM runs
             GROUP BY task
             ORDER BY runs DESC",
        ) else {
            return vec![];
        };
        let Ok(rows) = stmt.query_map([], |row| {
            Ok(TaskSummary {
                task: row.get(0)?,
                runs: row.get::<_, i64>(1)? as u64,
                failures: row.get::<_, i64>(2)? as u64,
                avg_ms: row.get(3)?,
                flake_count: row.get::<_, i64>(4)? as u64,
            })
        }) else {
            return vec![];
        };
        rows.flatten().collect()
    }
}

/// Collect modified/untracked files from git to feed the PTS ranker.
pub fn git_changed_files(root: &Path) -> Vec<String> {
    let Ok(out) = Command::new("git")
        .args(["status", "--porcelain"])
        .current_dir(root)
        .output()
    else {
        return vec![];
    };
    if !out.status.success() {
        return vec![];
    }
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter_map(|line| {
            if line.len() > 3 {
                Some(line[3..].trim().to_string())
            } else {
                None
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pts_prioritizes_correlated_fast_failing_tasks_and_detects_flakes() {
        let tmp = tempfile::tempdir().unwrap();
        let store = HistoryStore::open(tmp.path()).unwrap();
        let changed = vec!["src/auth.rs".to_string()];

        // Fast task that failed when src/auth.rs changed
        store
            .record(
                &RunRecord {
                    task: "auth-unit".into(),
                    digest: "d1".into(),
                    exit_code: 1,
                    duration_ms: 200,
                    cached: false,
                    timestamp: 10,
                },
                &changed,
            )
            .unwrap();

        // Slow task that always passes
        store
            .record(
                &RunRecord {
                    task: "slow-e2e".into(),
                    digest: "d2".into(),
                    exit_code: 0,
                    duration_ms: 30_000,
                    cached: false,
                    timestamp: 11,
                },
                &changed,
            )
            .unwrap();

        let scores = store.score_tasks(&["auth-unit".into(), "slow-e2e".into()], &changed);
        assert!(scores["auth-unit"] > scores["slow-e2e"]);

        // Flake detection: same digest passes after failing
        assert!(store.is_flake_transition("auth-unit", "d1", 0));
        assert!(!store.is_flake_transition("auth-unit", "d1", 1));
    }
}
