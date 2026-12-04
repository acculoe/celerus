// Copyright 2026 Acculoe Futureworks
// Licensed under the Apache License, Version 2.0

use std::path::Path;
use std::process::Command;

/// Check whether Bubblewrap (`bwrap`) is available on this Linux host.
pub fn bwrap_available() -> bool {
    #[cfg(target_os = "linux")]
    {
        Command::new("bwrap")
            .arg("--version")
            .output()
            .is_ok_and(|o| o.status.success())
    }
    #[cfg(not(target_os = "linux"))]
    {
        false
    }
}

/// Configure a command to run in its own POSIX session/process group so
/// timeouts and Ctrl+C cleanly terminate the entire descendant process tree.
#[cfg(unix)]
pub fn attach_process_group(cmd: &mut Command) {
    use std::os::unix::process::CommandExt;
    // SAFETY: `setsid()` is async-signal-safe per POSIX.1-2008.
    unsafe {
        cmd.pre_exec(|| {
            if libc::setsid() == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
}

#[cfg(not(unix))]
pub fn attach_process_group(_cmd: &mut Command) {}

/// Terminate a child process and every process in its process group/tree.
#[cfg(unix)]
pub fn terminate_process_group(pid: u32) {
    let pgid = -(pid as libc::pid_t);
    // SAFETY: Sending SIGTERM/SIGKILL to our own child's session pgid.
    unsafe {
        let _ = libc::kill(pgid, libc::SIGTERM);
        std::thread::sleep(std::time::Duration::from_millis(50));
        let _ = libc::kill(pgid, libc::SIGKILL);
    }
}

#[cfg(windows)]
pub fn terminate_process_group(pid: u32) {
    // `/T` terminates the entire descendant process tree; `/F` forces termination.
    let _ = Command::new("taskkill")
        .args(["/PID", &pid.to_string(), "/T", "/F"])
        .output();
}

#[cfg(all(not(unix), not(windows)))]
pub fn terminate_process_group(_pid: u32) {}

/// Build a command wrapped in an unprivileged Linux micro-sandbox (`bwrap`).
/// System paths are mounted read-only, `/tmp` is an isolated tmpfs, the repo
/// root is bound read-write, and `--die-with-parent` ensures zero orphan procs.
pub fn build_sandboxed_command(
    repo_root: &Path,
    work_dir: &Path,
    shell_cmd: &str,
    offline: bool,
) -> Command {
    let mut cmd = Command::new("bwrap");
    cmd.args([
        "--unshare-pid",
        "--unshare-ipc",
        "--unshare-uts",
        "--die-with-parent",
    ]);
    if offline {
        cmd.arg("--unshare-net");
    }
    cmd.args(["--proc", "/proc", "--dev", "/dev", "--tmpfs", "/tmp"]);

    for ro_dir in ["/usr", "/bin", "/sbin", "/lib", "/lib64", "/etc"] {
        if Path::new(ro_dir).exists() {
            cmd.args(["--ro-bind", ro_dir, ro_dir]);
        }
    }

    if let Ok(home) = std::env::var("HOME") {
        let home_path = Path::new(&home);
        if home_path.exists() {
            cmd.args(["--ro-bind", &home, &home]);
        }
    }

    let root_str = repo_root.to_string_lossy().to_string();
    let work_str = work_dir.to_string_lossy().to_string();
    cmd.args(["--bind", &root_str, &root_str]);
    cmd.args(["--chdir", &work_str]);
    cmd.args(["--", "/bin/sh", "-c", shell_cmd]);
    attach_process_group(&mut cmd);
    cmd
}

/// Build a standard unsandboxed shell command inside its own process group.
pub fn build_direct_command(work_dir: &Path, shell_cmd: &str) -> Command {
    #[cfg(windows)]
    let mut cmd = {
        use std::os::windows::process::CommandExt;
        let mut c = Command::new("cmd");
        c.arg("/C").raw_arg(shell_cmd);
        c
    };
    #[cfg(not(windows))]
    let mut cmd = {
        let mut c = Command::new("/bin/sh");
        c.arg("-c").arg(shell_cmd);
        c
    };
    cmd.current_dir(work_dir);
    attach_process_group(&mut cmd);
    cmd
}
