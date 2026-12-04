// Copyright 2026 Acculoe Futureworks
// Licensed under the Apache License, Version 2.0

use serde::Serialize;
#[cfg(target_os = "linux")]
use std::fs;

#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct PsiMetric {
    pub some_avg10: f64,
    pub some_avg60: f64,
    pub full_avg10: f64,
    pub full_avg60: f64,
}

#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct SystemPressure {
    pub memory: Option<PsiMetric>,
    pub io: Option<PsiMetric>,
    pub cpu: Option<PsiMetric>,
    pub mem_available_mb: Option<u64>,
    pub mem_total_mb: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mem_pressure_pct: Option<f64>,
    pub cpu_cores: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThrottleState {
    Healthy,
    Throttle,
    Critical,
}

#[cfg(any(target_os = "linux", test))]
pub fn parse_psi(content: &str) -> Option<PsiMetric> {
    let mut metric = PsiMetric::default();
    let mut found = false;
    for line in content.lines() {
        let mut parts = line.split_whitespace();
        let kind = parts.next()?;
        let mut avg10 = 0.0;
        let mut avg60 = 0.0;
        for token in parts {
            if let Some(v) = token.strip_prefix("avg10=") {
                avg10 = v.parse().unwrap_or(0.0);
            } else if let Some(v) = token.strip_prefix("avg60=") {
                avg60 = v.parse().unwrap_or(0.0);
            }
        }
        match kind {
            "some" => {
                metric.some_avg10 = avg10;
                metric.some_avg60 = avg60;
                found = true;
            }
            "full" => {
                metric.full_avg10 = avg10;
                metric.full_avg60 = avg60;
                found = true;
            }
            _ => {}
        }
    }
    found.then_some(metric)
}

#[cfg(target_os = "linux")]
fn read_psi_file(path: &str) -> Option<PsiMetric> {
    let raw = fs::read_to_string(path).ok()?;
    parse_psi(&raw)
}

#[cfg(target_os = "linux")]
fn read_meminfo_mb() -> (Option<u64>, Option<u64>) {
    let Ok(raw) = fs::read_to_string("/proc/meminfo") else {
        return (None, None);
    };
    let mut total = None;
    let mut avail = None;
    for line in raw.lines() {
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            total = rest
                .split_whitespace()
                .next()
                .and_then(|v| v.parse::<u64>().ok())
                .map(|kb| kb / 1024);
        } else if let Some(rest) = line.strip_prefix("MemAvailable:") {
            avail = rest
                .split_whitespace()
                .next()
                .and_then(|v| v.parse::<u64>().ok())
                .map(|kb| kb / 1024);
        }
    }
    (total, avail)
}

#[cfg(target_os = "macos")]
fn sample_macos_memory() -> (Option<u64>, Option<u64>, Option<f64>) {
    unsafe extern "C" {
        fn mach_host_self() -> u32;
        fn host_statistics64(
            host_priv: u32,
            flavor: i32,
            host_info64_out: *mut i32,
            host_info64_out_cnt: *mut u32,
        ) -> i32;
    }

    const HOST_VM_INFO64: i32 = 4;
    const HOST_VM_INFO64_COUNT: u32 = 38;

    let total_mb = unsafe {
        let mut bytes: u64 = 0;
        let mut size = std::mem::size_of::<u64>();
        let rc = libc::sysctlbyname(
            c"hw.memsize".as_ptr(),
            (&raw mut bytes).cast(),
            &raw mut size,
            std::ptr::null_mut(),
            0,
        );
        (rc == 0 && bytes > 0).then_some(bytes / (1024 * 1024))
    };

    let avail_mb = unsafe {
        let page_size = libc::sysconf(libc::_SC_PAGESIZE);
        if page_size > 0 {
            let mut buf = [0i32; 64];
            let mut count = HOST_VM_INFO64_COUNT;
            let kr = host_statistics64(
                mach_host_self(),
                HOST_VM_INFO64,
                buf.as_mut_ptr(),
                &raw mut count,
            );
            if kr == 0 {
                // First four fields of XNU vm_statistics64 are u32 counts:
                // [0] free_count, [1] active_count, [2] inactive_count, [3] wire_count.
                let free_pages = u64::from(buf[0] as u32);
                let inactive_pages = u64::from(buf[2] as u32);
                Some(((free_pages + inactive_pages) * (page_size as u64)) / (1024 * 1024))
            } else {
                None
            }
        } else {
            None
        }
    };

    // macOS memory pressure level: 1 = normal, 2 = warn, 4 = critical.
    let pressure_pct = unsafe {
        let mut level: i32 = 0;
        let mut size = std::mem::size_of::<i32>();
        let rc = libc::sysctlbyname(
            c"kern.memorystatus_vm_pressure_level".as_ptr(),
            (&raw mut level).cast(),
            &raw mut size,
            std::ptr::null_mut(),
            0,
        );
        if rc == 0 {
            Some(match level {
                4 => 95.0,
                2 => 80.0,
                _ => 0.0,
            })
        } else {
            None
        }
    };

    (total_mb, avail_mb, pressure_pct)
}

#[cfg(target_os = "windows")]
fn sample_windows_memory() -> (Option<u64>, Option<u64>, Option<f64>) {
    #[repr(C)]
    struct MemoryStatusEx {
        dw_length: u32,
        dw_memory_load: u32,
        ull_total_phys: u64,
        ull_avail_phys: u64,
        ull_total_page_file: u64,
        ull_avail_page_file: u64,
        ull_total_virtual: u64,
        ull_avail_virtual: u64,
        ull_avail_extended_virtual: u64,
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GlobalMemoryStatusEx(lp_buffer: *mut MemoryStatusEx) -> i32;
    }

    let mut status = MemoryStatusEx {
        dw_length: std::mem::size_of::<MemoryStatusEx>() as u32,
        dw_memory_load: 0,
        ull_total_phys: 0,
        ull_avail_phys: 0,
        ull_total_page_file: 0,
        ull_avail_page_file: 0,
        ull_total_virtual: 0,
        ull_avail_virtual: 0,
        ull_avail_extended_virtual: 0,
    };

    // SAFETY: `status.dw_length` is initialized to the exact struct size per Win32 docs.
    let ok = unsafe { GlobalMemoryStatusEx(&raw mut status) };
    if ok != 0 {
        (
            Some(status.ull_total_phys / (1024 * 1024)),
            Some(status.ull_avail_phys / (1024 * 1024)),
            Some(f64::from(status.dw_memory_load)),
        )
    } else {
        (None, None, None)
    }
}

pub fn sample_system_pressure() -> SystemPressure {
    let cpu_cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(2);

    #[cfg(target_os = "linux")]
    {
        let (mem_total_mb, mem_available_mb) = read_meminfo_mb();
        SystemPressure {
            memory: read_psi_file("/proc/pressure/memory"),
            io: read_psi_file("/proc/pressure/io"),
            cpu: read_psi_file("/proc/pressure/cpu"),
            mem_available_mb,
            mem_total_mb,
            mem_pressure_pct: None,
            cpu_cores,
        }
    }

    #[cfg(target_os = "macos")]
    {
        let (mem_total_mb, mem_available_mb, mem_pressure_pct) = sample_macos_memory();
        SystemPressure {
            memory: None,
            io: None,
            cpu: None,
            mem_available_mb,
            mem_total_mb,
            mem_pressure_pct,
            cpu_cores,
        }
    }

    #[cfg(target_os = "windows")]
    {
        let (mem_total_mb, mem_available_mb, mem_pressure_pct) = sample_windows_memory();
        SystemPressure {
            memory: None,
            io: None,
            cpu: None,
            mem_available_mb,
            mem_total_mb,
            mem_pressure_pct,
            cpu_cores,
        }
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
    {
        SystemPressure {
            memory: None,
            io: None,
            cpu: None,
            mem_available_mb: None,
            mem_total_mb: None,
            mem_pressure_pct: None,
            cpu_cores,
        }
    }
}

/// PSI-aware dynamic concurrency controller designed to prevent laptop swap
/// thrashing and OOM kills while maximizing throughput when headroom exists.
#[derive(Debug, Clone)]
pub struct PsiScheduler {
    pub max_jobs: usize,
    pub current_limit: usize,
    pub min_free_mem_mb: u64,
}

impl PsiScheduler {
    pub fn new(configured_max: usize, min_free_mem_mb: u64) -> Self {
        let cores = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(2);
        let max_jobs = if configured_max > 0 {
            configured_max
        } else {
            // Default to ~75% of logical cores (at least 1) to keep the laptop responsive.
            ((cores * 3) / 4).max(1)
        };
        let initial = (max_jobs / 2).max(1);
        Self {
            max_jobs,
            current_limit: initial,
            min_free_mem_mb,
        }
    }

    pub fn evaluate(&mut self, sample: SystemPressure) -> ThrottleState {
        let low_mem = sample
            .mem_available_mb
            .is_some_and(|avail| avail < self.min_free_mem_mb);
        let mem_some = sample.memory.map(|m| m.some_avg10).unwrap_or(0.0);
        let mem_full = sample.memory.map(|m| m.full_avg10).unwrap_or(0.0);
        let io_full = sample.io.map(|i| i.full_avg10).unwrap_or(0.0);
        let mem_pct = sample.mem_pressure_pct.unwrap_or(0.0);

        if low_mem || mem_full > 1.0 || mem_some > 15.0 || mem_pct >= 92.0 {
            self.current_limit = 1;
            ThrottleState::Critical
        } else if mem_some > 5.0 || io_full > 10.0 || mem_pct >= 80.0 {
            self.current_limit = (self.current_limit.saturating_sub(1)).max(1);
            ThrottleState::Throttle
        } else {
            if self.current_limit < self.max_jobs {
                self.current_limit += 1;
            }
            ThrottleState::Healthy
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_linux_psi_format() {
        let raw = "some avg10=2.58 avg60=0.57 avg300=0.12 total=28229665\nfull avg10=2.22 avg60=0.50 avg300=0.10 total=22291879\n";
        let m = parse_psi(raw).unwrap();
        assert!((m.some_avg10 - 2.58).abs() < 1e-6);
        assert!((m.full_avg10 - 2.22).abs() < 1e-6);
    }

    #[test]
    fn throttles_on_memory_pressure_and_recovers() {
        let mut sched = PsiScheduler::new(8, 1024);
        assert_eq!(sched.current_limit, 4);

        let critical = SystemPressure {
            memory: Some(PsiMetric {
                some_avg10: 18.0,
                full_avg10: 2.5,
                ..Default::default()
            }),
            mem_available_mb: Some(4096),
            ..Default::default()
        };
        assert_eq!(sched.evaluate(critical), ThrottleState::Critical);
        assert_eq!(sched.current_limit, 1);

        let healthy = SystemPressure {
            memory: Some(PsiMetric {
                some_avg10: 0.2,
                full_avg10: 0.0,
                ..Default::default()
            }),
            mem_available_mb: Some(8192),
            ..Default::default()
        };
        assert_eq!(sched.evaluate(healthy), ThrottleState::Healthy);
        assert_eq!(sched.current_limit, 2);
    }

    #[test]
    fn throttles_on_os_memory_pressure_pct_and_samples_host_memory() {
        let mut sched = PsiScheduler::new(8, 512);
        let warn = SystemPressure {
            mem_available_mb: Some(4096),
            mem_pressure_pct: Some(82.0),
            ..Default::default()
        };
        assert_eq!(sched.evaluate(warn), ThrottleState::Throttle);

        let crit = SystemPressure {
            mem_available_mb: Some(4096),
            mem_pressure_pct: Some(95.0),
            ..Default::default()
        };
        assert_eq!(sched.evaluate(crit), ThrottleState::Critical);
        assert_eq!(sched.current_limit, 1);

        let sample = sample_system_pressure();
        assert!(sample.cpu_cores >= 1);
        assert!(sample.mem_total_mb.is_some_and(|m| m > 0));
        assert!(sample.mem_available_mb.is_some_and(|m| m > 0));
    }
}
