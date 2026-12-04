// Copyright 2026 Acculoe Futureworks
// Licensed under the Apache License, Version 2.0

use serde_json::Value;
use std::fs;
use std::process::Command;

fn celerus_bin() -> &'static str {
    env!("CARGO_BIN_EXE_celerus")
}

#[test]
fn cli_init_doctor_status_json_and_cache_clean() {
    let tmp = tempfile::tempdir().unwrap();
    fs::write(
        tmp.path().join("package.json"),
        r#"{"name":"demo","scripts":{"lint":"echo lint-ok","test":"echo test-ok"}}"#,
    )
    .unwrap();

    let init = Command::new(celerus_bin())
        .args(["-C", tmp.path().to_str().unwrap(), "init"])
        .output()
        .unwrap();
    assert!(init.status.success(), "{:?}", init);
    assert!(tmp.path().join("celerus.toml").exists());

    let doctor = Command::new(celerus_bin())
        .args(["-C", tmp.path().to_str().unwrap(), "doctor"])
        .output()
        .unwrap();
    assert!(doctor.status.success());

    let status = Command::new(celerus_bin())
        .args(["-C", tmp.path().to_str().unwrap(), "status", "--json"])
        .output()
        .unwrap();
    assert!(status.status.success());
    let parsed: Value = serde_json::from_slice(&status.stdout).unwrap();
    assert!(parsed["pressure"]["cpu_cores"].as_u64().unwrap() >= 1);
    assert!(parsed["pressure"]["mem_total_mb"].as_u64().unwrap() > 0);
    assert!(parsed["pressure"]["mem_available_mb"].as_u64().unwrap() > 0);

    let clean = Command::new(celerus_bin())
        .args(["-C", tmp.path().to_str().unwrap(), "cache", "clean"])
        .output()
        .unwrap();
    assert!(clean.status.success());
}

#[test]
fn cli_restores_output_artifacts_and_invalidates_on_pass_env() {
    let tmp = tempfile::tempdir().unwrap();
    fs::write(tmp.path().join("src.txt"), "hello").unwrap();
    let build_cmd = if cfg!(windows) {
        r#"powershell -NoProfile -Command "$null = New-Item -ItemType Directory -Force dist; Set-Content -NoNewline -Path dist\out.txt -Value ((Get-Content -Raw src.txt).Trim() + ':' + $env:BUILD_MODE)""#
    } else {
        r#"mkdir -p dist && printf '%s:%s' "$(cat src.txt)" "${BUILD_MODE:-dev}" > dist/out.txt"#
    };
    let build_cmd_toml = serde_json::to_string(build_cmd).unwrap();
    fs::write(
        tmp.path().join("celerus.toml"),
        format!(
            r#"
[tasks.build]
cmd = {build_cmd_toml}
inputs = ["src.txt"]
outputs = ["dist/**"]
pass_env = ["BUILD_MODE"]
"#
        ),
    )
    .unwrap();

    // Cold run with BUILD_MODE=prod
    let r1 = Command::new(celerus_bin())
        .args(["-C", tmp.path().to_str().unwrap(), "run", "--json"])
        .env("BUILD_MODE", "prod")
        .output()
        .unwrap();
    assert!(r1.status.success());
    let j1: Value = serde_json::from_slice(&r1.stdout).unwrap();
    assert_eq!(j1["cache_hits"], 0);
    assert_eq!(
        fs::read_to_string(tmp.path().join("dist/out.txt")).unwrap(),
        "hello:prod"
    );

    // Delete dist/ and re-run: must hit cache AND restore dist/out.txt
    fs::remove_dir_all(tmp.path().join("dist")).unwrap();
    let r2 = Command::new(celerus_bin())
        .args(["-C", tmp.path().to_str().unwrap(), "run", "--json"])
        .env("BUILD_MODE", "prod")
        .output()
        .unwrap();
    assert!(r2.status.success());
    let j2: Value = serde_json::from_slice(&r2.stdout).unwrap();
    assert_eq!(j2["cache_hits"], 1);
    assert_eq!(
        fs::read_to_string(tmp.path().join("dist/out.txt")).unwrap(),
        "hello:prod"
    );

    // Changing pass_env value must invalidate cache and rebuild
    let r3 = Command::new(celerus_bin())
        .args(["-C", tmp.path().to_str().unwrap(), "run", "--json"])
        .env("BUILD_MODE", "staging")
        .output()
        .unwrap();
    assert!(r3.status.success());
    let j3: Value = serde_json::from_slice(&r3.stdout).unwrap();
    assert_eq!(j3["cache_hits"], 0);
    assert_eq!(
        fs::read_to_string(tmp.path().join("dist/out.txt")).unwrap(),
        "hello:staging"
    );
}

#[test]
fn cli_handles_retries_flake_recovery_and_timeouts() {
    let tmp = tempfile::tempdir().unwrap();
    let (flaky_cmd, hang_cmd) = if cfg!(windows) {
        (
            "if exist .attempt1 (echo ok) else (type nul > .attempt1 && exit /b 1)",
            "ping -n 11 127.0.0.1 > nul",
        )
    } else {
        (
            "if [ -f .attempt1 ]; then echo ok; else touch .attempt1; exit 1; fi",
            "sleep 10",
        )
    };
    fs::write(
        tmp.path().join("celerus.toml"),
        format!(
            r#"
[tasks.flaky]
cmd = "{flaky_cmd}"
retries = 1
cache = false

[tasks.hang]
cmd = "{hang_cmd}"
timeout_secs = 1
cache = false
"#
        ),
    )
    .unwrap();

    // Flaky task should pass on retry and be marked flaked = true
    let flaky = Command::new(celerus_bin())
        .args(["-C", tmp.path().to_str().unwrap(), "run", "--json", "flaky"])
        .output()
        .unwrap();
    assert!(flaky.status.success());
    let jf: Value = serde_json::from_slice(&flaky.stdout).unwrap();
    assert_eq!(jf["failed"], 0);
    assert_eq!(jf["results"][0]["flaked"], true);

    // Hanging task should be terminated after 1s with exit code 124 and timed_out = true
    let hang = Command::new(celerus_bin())
        .args(["-C", tmp.path().to_str().unwrap(), "run", "--json", "hang"])
        .output()
        .unwrap();
    assert!(!hang.status.success());
    let jh: Value = serde_json::from_slice(&hang.stdout).unwrap();
    assert_eq!(jh["failed"], 1);
    assert_eq!(jh["results"][0]["timed_out"], true);
    assert_eq!(jh["results"][0]["exit_code"], 124);
}

#[test]
fn cli_imports_github_actions_workflows() {
    let tmp = tempfile::tempdir().unwrap();
    let wf = tmp.path().join(".github/workflows");
    fs::create_dir_all(&wf).unwrap();
    fs::write(
        wf.join("ci.yml"),
        r#"
name: CI
on: [push]
jobs:
  verify:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - name: Lint
        run: echo lint-step
      - name: Unit Tests
        run: echo unit-step
"#,
    )
    .unwrap();

    let import = Command::new(celerus_bin())
        .args(["-C", tmp.path().to_str().unwrap(), "import-gha"])
        .output()
        .unwrap();
    assert!(import.status.success());

    let run = Command::new(celerus_bin())
        .args(["-C", tmp.path().to_str().unwrap(), "run", "--json"])
        .output()
        .unwrap();
    assert!(run.status.success());
    let jr: Value = serde_json::from_slice(&run.stdout).unwrap();
    assert_eq!(jr["failed"], 0);
    assert_eq!(jr["results"].as_array().unwrap().len(), 2);
}
