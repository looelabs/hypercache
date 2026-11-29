//! Drive health and wear from the NVMe SMART / health information log (log page 02h), read with
//! the kernel's NVMe admin passthrough ioctl. Read-only: Get Log Page changes nothing on the drive.
//! Needs CAP_SYS_ADMIN (the daemon runs as root to use raw drives); a drive that can't be read is
//! reported as down in the metrics, and the daemon keeps running.

use crate::telemetry::{DriveHealth, DriveHealthReading, MetricsState};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tracing::{info, warn};

/// Size of the SMART / health information log
pub const HEALTH_LOG_LEN: usize = 512;
/// One "data unit" in the health log is 1000 units of 512 bytes
const DATA_UNIT_BYTES: u128 = 512_000;

fn le_u128(b: &[u8]) -> u128 {
    let mut v = [0u8; 16];
    v.copy_from_slice(&b[..16]);
    u128::from_le_bytes(v)
}

/// Decodes the SMART / health information log (NVMe base specification, log page 02h).
pub fn parse_health_log(log: &[u8; HEALTH_LOG_LEN]) -> DriveHealth {
    let kelvin = u16::from_le_bytes([log[1], log[2]]) as i32;
    DriveHealth {
        critical_warning: log[0],
        temperature_celsius: if kelvin > 0 { kelvin - 273 } else { 0 },
        available_spare_percent: log[3],
        available_spare_threshold_percent: log[4],
        percentage_used: log[5],
        data_read_bytes: le_u128(&log[32..48]).saturating_mul(DATA_UNIT_BYTES),
        data_written_bytes: le_u128(&log[48..64]).saturating_mul(DATA_UNIT_BYTES),
        power_on_hours: le_u128(&log[128..144]),
        unsafe_shutdowns: le_u128(&log[144..160]),
        media_errors: le_u128(&log[160..176]),
        ..Default::default()
    }
}

/// Reads the health log of an NVMe drive (`/dev/nvmeXnY` or `/dev/nvmeX`).
#[cfg(target_os = "linux")]
pub fn read_health_log(dev: &str) -> std::io::Result<[u8; HEALTH_LOG_LEN]> {
    use std::os::unix::io::AsRawFd;

    /// `struct nvme_passthru_cmd` from <linux/nvme_ioctl.h> (72 bytes)
    #[repr(C)]
    #[derive(Default)]
    struct NvmePassthruCmd {
        opcode: u8,
        flags: u8,
        rsvd1: u16,
        nsid: u32,
        cdw2: u32,
        cdw3: u32,
        metadata: u64,
        addr: u64,
        metadata_len: u32,
        data_len: u32,
        cdw10: u32,
        cdw11: u32,
        cdw12: u32,
        cdw13: u32,
        cdw14: u32,
        cdw15: u32,
        timeout_ms: u32,
        result: u32,
    }
    const _: () = assert!(std::mem::size_of::<NvmePassthruCmd>() == 72);
    /// _IOWR('N', 0x41, struct nvme_admin_cmd)
    const NVME_IOCTL_ADMIN_CMD: libc::c_ulong = 0xC048_4E41;
    const GET_LOG_PAGE: u8 = 0x02;
    const LID_HEALTH: u32 = 0x02;

    let file = std::fs::File::open(dev)?;
    let mut log = [0u8; HEALTH_LOG_LEN];
    let dwords = (HEALTH_LOG_LEN / 4) as u32;
    let mut cmd = NvmePassthruCmd {
        opcode: GET_LOG_PAGE,
        // The controller-wide log, not one namespace's
        nsid: 0xFFFF_FFFF,
        addr: log.as_mut_ptr() as u64,
        data_len: HEALTH_LOG_LEN as u32,
        // Number of dwords minus one (lower 16 bits) in bits 31:16, log page id in bits 7:0
        cdw10: ((dwords - 1) << 16) | LID_HEALTH,
        timeout_ms: 5_000,
        ..Default::default()
    };
    // SAFETY: cmd and log outlive the call; the kernel writes at most data_len bytes to addr.
    let rc = unsafe { libc::ioctl(file.as_raw_fd(), NVME_IOCTL_ADMIN_CMD as _, &mut cmd) };
    if rc < 0 {
        return Err(std::io::Error::last_os_error());
    }
    if rc > 0 {
        return Err(std::io::Error::other(format!(
            "the drive returned NVMe status {:#x}",
            rc
        )));
    }
    Ok(log)
}

#[cfg(not(target_os = "linux"))]
pub fn read_health_log(_dev: &str) -> std::io::Result<[u8; HEALTH_LOG_LEN]> {
    Err(std::io::Error::other("SMART reads are only supported on Linux"))
}

/// The NVMe drives a cache device sits on: the drive itself, a partition's drive, or for an arena
/// file the drive under its filesystem, through device-mapper (LVM, dm-crypt) and md layers.
/// Empty when none is NVMe (a loop device, a SATA drive, tmpfs).
#[cfg(target_os = "linux")]
pub fn nvme_disks_under(path: &str) -> Vec<String> {
    use std::os::unix::fs::{FileTypeExt, MetadataExt};
    let Ok(meta) = std::fs::metadata(path) else {
        return Vec::new();
    };
    let dev = if meta.file_type().is_block_device() {
        meta.rdev()
    } else {
        meta.dev()
    };
    let (major, minor) = (libc::major(dev), libc::minor(dev));
    let Ok(sys) = std::fs::canonicalize(format!("/sys/dev/block/{}:{}", major, minor)) else {
        return Vec::new();
    };
    let mut out = BTreeSet::new();
    collect_nvme_disks(&sys, &mut out, 0);
    out.into_iter().collect()
}

#[cfg(target_os = "linux")]
fn collect_nvme_disks(sys: &Path, out: &mut BTreeSet<String>, depth: usize) {
    if depth > 8 {
        return;
    }
    // A partition's sysfs directory sits inside its disk's
    let disk = if sys.join("partition").exists() {
        sys.parent().map(Path::to_path_buf).unwrap_or_else(|| sys.to_path_buf())
    } else {
        sys.to_path_buf()
    };
    let Some(name) = disk.file_name().map(|n| n.to_string_lossy().to_string()) else {
        return;
    };
    if name.starts_with("nvme") {
        out.insert(format!("/dev/{}", name));
        return;
    }
    // Device-mapper and md devices list the devices under them in slaves/
    if let Ok(entries) = std::fs::read_dir(sys.join("slaves")) {
        for entry in entries.flatten() {
            if let Ok(next) = std::fs::canonicalize(entry.path()) {
                collect_nvme_disks(&next, out, depth + 1);
            }
        }
    }
}

#[cfg(not(target_os = "linux"))]
pub fn nvme_disks_under(_path: &str) -> Vec<String> {
    Vec::new()
}

fn sysfs_block(disk: &str) -> PathBuf {
    Path::new("/sys/block").join(disk.trim_start_matches("/dev/"))
}

/// The drive's model and capacity, from sysfs.
fn identify(disk: &str) -> (String, u64) {
    let sys = sysfs_block(disk);
    let model = std::fs::read_to_string(sys.join("device/model"))
        .map(|m| m.trim().to_string())
        .unwrap_or_default();
    let sectors: u64 = std::fs::read_to_string(sys.join("size"))
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0);
    (model, sectors * 512)
}

/// Reads one drive's health: model and capacity from sysfs, the rest from its health log.
pub fn read_drive_health(disk: &str) -> std::io::Result<DriveHealth> {
    let log = read_health_log(disk)?;
    let mut health = parse_health_log(&log);
    let (model, capacity) = identify(disk);
    health.model = model;
    health.capacity_bytes = capacity;
    Ok(health)
}

/// Finds the NVMe drives under the cache devices for the drive metrics: their kernel I/O counters
/// are read at every scrape, and with `smart_interval` their SMART health is polled that often.
/// Logs once when a drive's SMART can't be read (for example without CAP_SYS_ADMIN).
pub fn start_drive_metrics(state: Arc<MetricsState>, cache_devices: Vec<String>, smart_interval: Option<Duration>) {
    let mut disks = BTreeSet::new();
    let mut device_disks = BTreeMap::new();
    for dev in &cache_devices {
        let under = nvme_disks_under(dev);
        // Only a device on exactly one drive can be compared with that drive's counters
        if let [only] = under.as_slice() {
            device_disks.insert(dev.clone(), only.clone());
        }
        disks.extend(under);
    }
    *state.device_disks.lock().unwrap() = device_disks;
    *state.nvme_disks.lock().unwrap() = disks.iter().cloned().collect();
    if disks.is_empty() {
        info!("Drive metrics: no NVMe drive under the cache devices");
        return;
    }
    let Some(interval) = smart_interval else {
        info!(
            "Drive metrics: kernel I/O counters of {:?}; SMART polling is off",
            disks
        );
        return;
    };
    info!(
        "Drive metrics: kernel I/O counters of {:?}, SMART polled every {} s",
        disks,
        interval.as_secs()
    );
    tokio::spawn(async move {
        let mut warned = BTreeSet::new();
        loop {
            for disk in &disks {
                let d = disk.clone();
                let reading = match tokio::task::spawn_blocking(move || read_drive_health(&d)).await {
                    Ok(Ok(health)) => DriveHealthReading::Ok(health),
                    Ok(Err(e)) => DriveHealthReading::Failed(e.to_string()),
                    Err(e) => DriveHealthReading::Failed(e.to_string()),
                };
                if let DriveHealthReading::Failed(ref e) = reading {
                    if warned.insert(disk.clone()) {
                        warn!(
                            "Could not read SMART of {}: {} (reading it needs root or CAP_SYS_ADMIN); \
                             its health metrics show it as down",
                            disk, e
                        );
                    }
                } else {
                    warned.remove(disk);
                }
                state.drive_health.lock().unwrap().insert(disk.clone(), reading);
            }
            tokio::time::sleep(interval).await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn log_with(f: impl FnOnce(&mut [u8; HEALTH_LOG_LEN])) -> [u8; HEALTH_LOG_LEN] {
        let mut log = [0u8; HEALTH_LOG_LEN];
        f(&mut log);
        log
    }

    #[test]
    fn test_health_log_fields_are_decoded_at_their_spec_offsets() {
        let log = log_with(|l| {
            l[0] = 0x04; // reliability degraded
            l[1..3].copy_from_slice(&318u16.to_le_bytes()); // 318 K = 45 C
            l[3] = 100;
            l[4] = 10;
            l[5] = 3;
            l[32..48].copy_from_slice(&1_000u128.to_le_bytes());
            l[48..64].copy_from_slice(&2_000u128.to_le_bytes());
            l[128..144].copy_from_slice(&1234u128.to_le_bytes());
            l[144..160].copy_from_slice(&7u128.to_le_bytes());
            l[160..176].copy_from_slice(&2u128.to_le_bytes());
        });
        let h = parse_health_log(&log);
        assert_eq!(h.critical_warning, 0x04);
        assert_eq!(h.temperature_celsius, 45);
        assert_eq!(h.available_spare_percent, 100);
        assert_eq!(h.available_spare_threshold_percent, 10);
        assert_eq!(h.percentage_used, 3);
        assert_eq!(h.data_read_bytes, 1_000 * 512_000);
        assert_eq!(h.data_written_bytes, 2_000 * 512_000);
        assert_eq!(h.power_on_hours, 1234);
        assert_eq!(h.unsafe_shutdowns, 7);
        assert_eq!(h.media_errors, 2);
    }

    #[test]
    fn test_unreported_temperature_is_zero_not_negative() {
        let h = parse_health_log(&[0u8; HEALTH_LOG_LEN]);
        assert_eq!(h.temperature_celsius, 0);
    }

    #[test]
    fn test_huge_counters_do_not_overflow() {
        let log = log_with(|l| l[48..64].copy_from_slice(&u128::MAX.to_le_bytes()));
        assert_eq!(parse_health_log(&log).data_written_bytes, u128::MAX);
    }

    #[test]
    fn test_a_regular_file_on_a_non_nvme_filesystem_has_no_nvme_disk() {
        // /proc is not on a block device at all
        assert!(nvme_disks_under("/proc/self/status").is_empty());
        assert!(nvme_disks_under("/nonexistent/path").is_empty());
    }
}
