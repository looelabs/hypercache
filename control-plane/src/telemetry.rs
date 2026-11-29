use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tracing::info;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TelemetryEvent {
    pub timestamp: String,
    pub event_type: String,
    pub uri: String,
    pub object_size_bytes: u64,
    pub duration_us: u64,
    pub bandwidth_mbps: f64,
    pub client_id: String,
    pub chunk_count: u32,
    #[serde(default)]
    pub device_targets: Vec<String>,
    #[serde(default)]
    pub local_meta_us: u64,
    #[serde(default)]
    pub remote_meta_us: u64,
    #[serde(default)]
    pub local_ttfb_us: u64,
    #[serde(default)]
    pub remote_ttfb_us: u64,
    #[serde(default)]
    pub time_saved_ms: u64,
    #[serde(default)]
    pub cpu_pct: f64,
    #[serde(default)]
    pub status: String,
}

/// Who wrote bytes to the cache: the daemon fetching an object (ingest, including P2P preload), a
/// client checkpoint (staged write with write-back), an LMCache KV block (`local_only` commit) or a
/// peer's replica. Used to see which workload wears the drives.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum WriteSource {
    Ingest,
    Checkpoint,
    KvCache,
    Replica,
}

impl WriteSource {
    pub fn as_str(&self) -> &'static str {
        match self {
            WriteSource::Ingest => "ingest",
            WriteSource::Checkpoint => "checkpoint",
            WriteSource::KvCache => "kv_cache",
            WriteSource::Replica => "replica",
        }
    }
}

/// A Prometheus histogram with fixed buckets, in seconds.
pub struct Histogram {
    bounds: &'static [f64],
    buckets: Vec<AtomicU64>,
    sum_ns: AtomicU64,
    count: AtomicU64,
}

/// Backend upload buckets: from a small NFS write to a large checkpoint over a slow link.
pub const UPLOAD_BUCKETS: &[f64] = &[
    0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0, 600.0, 1800.0, 3600.0,
];

/// Space on one cache device, or on the RAM tier
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeviceSpace {
    pub tier: &'static str,
    pub capacity_bytes: u64,
    /// Allocatable now
    pub free_bytes: u64,
    /// Freed, but still in the reclaim grace period (readers may hold the old layout)
    pub reclaiming_bytes: u64,
    /// Kept free ahead of need (`reclaim_reserve_percent`)
    pub reserve_bytes: u64,
}

/// What is in the cache, computed by the metadata store when the metrics are scraped
#[derive(Debug, Clone, Default)]
pub struct CacheContents {
    /// (objects, bytes) by state: clean (ingested), staged, committed, syncing_backend,
    /// synced_backend, sync_failed, replica_committed, local_only
    pub by_state: BTreeMap<&'static str, (u64, u64)>,
    /// (objects, bytes) pinned
    pub pinned: (u64, u64),
    /// When the oldest object not yet in the backend was written (Unix seconds)
    pub oldest_pending_upload: Option<i64>,
    pub devices: BTreeMap<String, DeviceSpace>,
}

/// (backend, result) of uploads to the authoritative backend
pub type UploadKey = (&'static str, &'static str);

/// The states whose objects hold data that has not reached the backend yet
pub const PENDING_UPLOAD_STATES: [&str; 3] = ["committed", "syncing_backend", "sync_failed"];

pub type ContentsSource = Box<dyn Fn() -> CacheContents + Send + Sync>;

/// The kernel's I/O counters of a block device (/sys/block/<disk>/stat)
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DiskIoStats {
    pub reads: u64,
    pub read_bytes: u64,
    pub read_ms: u64,
    pub writes: u64,
    pub write_bytes: u64,
    pub write_ms: u64,
    pub discard_bytes: u64,
    pub in_flight: u64,
    pub busy_ms: u64,
    pub queue_ms: u64,
}

/// Parses /sys/block/<disk>/stat (Documentation/block/stat.rst). Sectors are 512 bytes whatever
/// the drive's block size. Kernels before 4.18 have no discard fields; they read as 0.
pub fn parse_disk_stat(text: &str) -> Option<DiskIoStats> {
    let f: Vec<u64> = text.split_whitespace().map(|v| v.parse().unwrap_or(0)).collect();
    if f.len() < 11 {
        return None;
    }
    Some(DiskIoStats {
        reads: f[0],
        read_bytes: f[2].saturating_mul(512),
        read_ms: f[3],
        writes: f[4],
        write_bytes: f[6].saturating_mul(512),
        write_ms: f[7],
        in_flight: f[8],
        busy_ms: f[9],
        queue_ms: f[10],
        discard_bytes: f.get(13).copied().unwrap_or(0).saturating_mul(512),
    })
}

/// Locate latency buckets: from tens of microseconds (a metadata hit) to minutes (an ingest).
pub const LOCATE_BUCKETS: &[f64] = &[
    0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
    30.0, 60.0, 120.0, 300.0,
];

impl Histogram {
    pub fn new(bounds: &'static [f64]) -> Self {
        Self {
            bounds,
            buckets: bounds.iter().map(|_| AtomicU64::new(0)).collect(),
            sum_ns: AtomicU64::new(0),
            count: AtomicU64::new(0),
        }
    }

    pub fn observe(&self, d: std::time::Duration) {
        let secs = d.as_secs_f64();
        if let Some(i) = self.bounds.iter().position(|&b| secs <= b) {
            self.buckets[i].fetch_add(1, Ordering::Relaxed);
        }
        self.sum_ns
            .fetch_add(d.as_nanos().min(u64::MAX as u128) as u64, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
    }

    /// How many observations there have been.
    pub fn count(&self) -> u64 {
        self.count.load(Ordering::Relaxed)
    }

    /// Appends the `_bucket`, `_sum` and `_count` lines (buckets cumulative, as Prometheus expects).
    fn render(&self, out: &mut String, name: &str, labels: &str) {
        let mut cumulative = 0u64;
        for (bound, bucket) in self.bounds.iter().zip(&self.buckets) {
            cumulative += bucket.load(Ordering::Relaxed);
            let _ = writeln!(out, "{name}_bucket{{{labels},le=\"{bound}\"}} {cumulative}");
        }
        let count = self.count.load(Ordering::Relaxed);
        let _ = writeln!(out, "{name}_bucket{{{labels},le=\"+Inf\"}} {count}");
        let sum = self.sum_ns.load(Ordering::Relaxed) as f64 / 1e9;
        let _ = writeln!(out, "{name}_sum{{{labels}}} {sum:.9}");
        let _ = writeln!(out, "{name}_count{{{labels}}} {count}");
    }
}

/// Health and wear counters a drive reports itself (NVMe SMART / health log). Read with
/// `crate::smart`; `None` fields were not reported.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct DriveHealth {
    pub model: String,
    pub capacity_bytes: u64,
    pub critical_warning: u8,
    pub temperature_celsius: i32,
    pub available_spare_percent: u8,
    pub available_spare_threshold_percent: u8,
    pub percentage_used: u8,
    pub data_read_bytes: u128,
    pub data_written_bytes: u128,
    pub power_on_hours: u128,
    pub unsafe_shutdowns: u128,
    pub media_errors: u128,
}

/// The last SMART read of one drive: its health, or the error if the read failed.
#[derive(Clone, Debug)]
pub enum DriveHealthReading {
    Ok(DriveHealth),
    Failed(String),
}

/// Bytes removed from the cache, and how many objects: why (`capacity`, `space`, `explicit`,
/// `replaced`, `expired`), who wrote them, and whether they were read after being written (`yes`, `no`, or
/// `unknown` for objects restored from the manifest, whose history is not kept).
type RemovalKey = (&'static str, &'static str, &'static str);
/// Bytes written: tier, device path, the disk under it (if known), and the source.
type WriteKey = (&'static str, String, &'static str);

fn escape_label(v: &str) -> String {
    v.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n")
}

pub struct MetricsState {
    pub cache_hits: AtomicU64,
    pub cache_misses: AtomicU64,
    pub ingestions: AtomicU64,
    pub bytes_served: AtomicU64,
    pub last_bandwidth_x100: AtomicU64, // Stored as scaled integer (MB/s * 100)
    pub last_local_meta_us: AtomicU64,
    pub last_remote_meta_us: AtomicU64,
    pub last_local_ttfb_us: AtomicU64,
    pub last_remote_ttfb_us: AtomicU64,
    pub storage_capacity_bytes: AtomicU64,
    pub storage_used_bytes: AtomicU64,
    pub active_devices_count: AtomicU64,
    pub cached_objects_count: AtomicU64,
    pub evictions_total: AtomicU64,
    pub evicted_bytes_total: AtomicU64,
    pub s3_egress_bytes_saved: AtomicU64,
    pub gpu_idle_time_saved_ms: AtomicU64,
    /// Bytes written to the cache by tier, device and source
    pub bytes_written: Mutex<BTreeMap<WriteKey, u64>>,
    /// (objects, bytes) removed from the cache, by reason, source and whether they were read
    pub removed: Mutex<BTreeMap<RemovalKey, (u64, u64)>>,
    /// Hits whose layout is entirely in RAM, entirely on NVMe, or split across both
    pub hits_ram: AtomicU64,
    pub hits_nvme: AtomicU64,
    pub hits_mixed: AtomicU64,
    /// Daemon-measured locate time: answered from the cache, a miss, and a miss that was ingested
    pub locate_hit: Histogram,
    pub locate_miss: Histogram,
    pub locate_ingest: Histogram,
    /// The disk under each cache device (a partition's disk, an arena file's NVMe drive), so
    /// HyperCache's writes can be compared with what the drive reports
    pub device_disks: Mutex<BTreeMap<String, String>>,
    /// The last SMART reading of each drive under the cache, by disk path
    pub drive_health: Mutex<BTreeMap<String, DriveHealthReading>>,
    /// The NVMe drives under the cache devices, whose kernel I/O counters are exported
    pub nvme_disks: Mutex<Vec<String>>,
    /// Computes the cache contents and device space at scrape time (set by the metadata store)
    pub contents_source: Mutex<Option<ContentsSource>>,
    /// (uploads, bytes) to the authoritative backend, by backend and result (ok, failed)
    pub uploads: Mutex<BTreeMap<UploadKey, (u64, u64)>>,
    pub upload_s3: Histogram,
    pub upload_nfs: Histogram,
    /// Allocations that had to wait for freed space to finish its grace period: (waits, seconds)
    pub allocation_waits: Mutex<BTreeMap<String, (u64, f64)>>,
    /// Allocations that failed for lack of space, by device
    pub allocation_failures: Mutex<BTreeMap<String, u64>>,
    /// When the daemon started (Unix seconds)
    pub started_at: f64,
}

impl Default for MetricsState {
    fn default() -> Self {
        Self {
            cache_hits: AtomicU64::new(0),
            cache_misses: AtomicU64::new(0),
            ingestions: AtomicU64::new(0),
            bytes_served: AtomicU64::new(0),
            last_bandwidth_x100: AtomicU64::new(0),
            last_local_meta_us: AtomicU64::new(0),
            last_remote_meta_us: AtomicU64::new(0),
            last_local_ttfb_us: AtomicU64::new(0),
            last_remote_ttfb_us: AtomicU64::new(0),
            storage_capacity_bytes: AtomicU64::new(0),
            storage_used_bytes: AtomicU64::new(0),
            active_devices_count: AtomicU64::new(0),
            cached_objects_count: AtomicU64::new(0),
            evictions_total: AtomicU64::new(0),
            evicted_bytes_total: AtomicU64::new(0),
            s3_egress_bytes_saved: AtomicU64::new(0),
            gpu_idle_time_saved_ms: AtomicU64::new(0),
            bytes_written: Mutex::new(BTreeMap::new()),
            removed: Mutex::new(BTreeMap::new()),
            hits_ram: AtomicU64::new(0),
            hits_nvme: AtomicU64::new(0),
            hits_mixed: AtomicU64::new(0),
            locate_hit: Histogram::new(LOCATE_BUCKETS),
            locate_miss: Histogram::new(LOCATE_BUCKETS),
            locate_ingest: Histogram::new(LOCATE_BUCKETS),
            device_disks: Mutex::new(BTreeMap::new()),
            drive_health: Mutex::new(BTreeMap::new()),
            nvme_disks: Mutex::new(Vec::new()),
            contents_source: Mutex::new(None),
            uploads: Mutex::new(BTreeMap::new()),
            upload_s3: Histogram::new(UPLOAD_BUCKETS),
            upload_nfs: Histogram::new(UPLOAD_BUCKETS),
            allocation_waits: Mutex::new(BTreeMap::new()),
            allocation_failures: Mutex::new(BTreeMap::new()),
            started_at: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs_f64())
                .unwrap_or(0.0),
        }
    }
}

impl MetricsState {
    /// Counts bytes written to the cache. RAM chunks are counted under one device, `shm`, so the
    /// label set stays small (each RAM chunk is its own file).
    pub fn record_write(&self, tier: crate::protocol::StorageTier, device: &str, source: WriteSource, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let (tier, device) = match tier {
            crate::protocol::StorageTier::Ram => ("ram", "shm".to_string()),
            crate::protocol::StorageTier::Nvme => ("nvme", device.to_string()),
        };
        *self
            .bytes_written
            .lock()
            .unwrap()
            .entry((tier, device, source.as_str()))
            .or_insert(0) += bytes;
    }

    /// Counts one upload to the authoritative backend (`backend` is "s3" or "nfs").
    pub fn record_upload(&self, backend: &'static str, ok: bool, bytes: u64, took: Duration) {
        let result = if ok { "ok" } else { "failed" };
        let mut uploads = self.uploads.lock().unwrap();
        let e = uploads.entry((backend, result)).or_insert((0, 0));
        e.0 += 1;
        e.1 += bytes;
        drop(uploads);
        if ok {
            match backend {
                "s3" => self.upload_s3.observe(took),
                _ => self.upload_nfs.observe(took),
            }
        }
    }

    /// Counts an allocation that waited for freed space to finish its grace period.
    pub fn record_allocation_wait(&self, device: &str, waited: Duration) {
        let mut waits = self.allocation_waits.lock().unwrap();
        let e = waits.entry(device.to_string()).or_insert((0, 0.0));
        e.0 += 1;
        e.1 += waited.as_secs_f64();
    }

    /// Counts an allocation that failed: the device had no space, even after evicting and waiting.
    pub fn record_allocation_failure(&self, device: &str) {
        *self
            .allocation_failures
            .lock()
            .unwrap()
            .entry(device.to_string())
            .or_insert(0) += 1;
    }

    pub fn set_contents_source(&self, source: ContentsSource) {
        *self.contents_source.lock().unwrap() = Some(source);
    }

    /// Exports the wear series at 0 before anything happens. Prometheus does not count a counter's
    /// first value as an increase, so a series that first appears already at its total (one burst
    /// of writes, a single eviction) would be missing from `rate()` and `increase()`.
    pub fn init_series(&self, nvme_devices: &[String], ram_enabled: bool) {
        const SOURCES: [WriteSource; 4] = [
            WriteSource::Ingest,
            WriteSource::Checkpoint,
            WriteSource::KvCache,
            WriteSource::Replica,
        ];
        {
            let mut written = self.bytes_written.lock().unwrap();
            for source in SOURCES {
                for dev in nvme_devices {
                    written.entry(("nvme", dev.clone(), source.as_str())).or_insert(0);
                }
                if ram_enabled {
                    written.entry(("ram", "shm".to_string(), source.as_str())).or_insert(0);
                }
            }
        }
        {
            let mut uploads = self.uploads.lock().unwrap();
            for backend in ["s3", "nfs"] {
                for result in ["ok", "failed"] {
                    uploads.entry((backend, result)).or_insert((0, 0));
                }
            }
        }
        for dev in nvme_devices {
            self.allocation_waits
                .lock()
                .unwrap()
                .entry(dev.clone())
                .or_insert((0, 0.0));
            self.allocation_failures.lock().unwrap().entry(dev.clone()).or_insert(0);
        }
        // Evictions for space are what the read-once share is computed from
        let mut removed = self.removed.lock().unwrap();
        for reason in ["capacity", "space"] {
            for source in ["ingest", "checkpoint", "kv_cache", "replica"] {
                for read in ["yes", "no", "unknown"] {
                    removed.entry((reason, source, read)).or_insert((0, 0));
                }
            }
        }
    }

    /// Counts an object removed from the cache.
    pub fn record_removal(&self, reason: &'static str, source: &'static str, read: Option<bool>, bytes: u64) {
        let read = match read {
            Some(true) => "yes",
            Some(false) => "no",
            None => "unknown",
        };
        let mut removed = self.removed.lock().unwrap();
        let e = removed.entry((reason, source, read)).or_insert((0, 0));
        e.0 += 1;
        e.1 += bytes;
    }

    /// Counts a hit by the tiers its layout is on.
    pub fn record_hit_tier(&self, layout: &[crate::protocol::ChunkDescriptor]) {
        use crate::protocol::StorageTier;
        let ram = layout.iter().any(|c| c.tier == StorageTier::Ram);
        let nvme = layout.iter().any(|c| c.tier != StorageTier::Ram);
        let counter = match (ram, nvme) {
            (true, true) => &self.hits_mixed,
            (true, false) => &self.hits_ram,
            _ => &self.hits_nvme,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// The wear, health and latency series, appended to the classic ones.
    fn render_detail(&self, out: &mut String) {
        let disks = self.device_disks.lock().unwrap().clone();

        out.push_str(
            "\n# HELP hypercache_bytes_written_total Bytes HyperCache wrote to the cache, by tier, device, the disk under it, and who wrote them (ingest, checkpoint, kv_cache, replica)\n\
             # TYPE hypercache_bytes_written_total counter\n",
        );
        for ((tier, device, source), bytes) in self.bytes_written.lock().unwrap().iter() {
            let disk = disks.get(device).map(String::as_str).unwrap_or("");
            let _ = writeln!(
                out,
                "hypercache_bytes_written_total{{tier=\"{tier}\",device=\"{}\",disk=\"{}\",source=\"{source}\"}} {bytes}",
                escape_label(device),
                escape_label(disk)
            );
        }

        out.push_str(
            "\n# HELP hypercache_removed_objects_total Objects removed from the cache, by reason (capacity, space, explicit, replaced, expired), who wrote them, and whether they were read after being written\n\
             # TYPE hypercache_removed_objects_total counter\n",
        );
        let removed = self.removed.lock().unwrap().clone();
        for ((reason, source, read), (count, _)) in &removed {
            let _ = writeln!(
                out,
                "hypercache_removed_objects_total{{reason=\"{reason}\",source=\"{source}\",read_after_write=\"{read}\"}} {count}"
            );
        }
        out.push_str(
            "\n# HELP hypercache_removed_bytes_total Bytes removed from the cache, by reason, who wrote them, and whether they were read after being written. Evicted bytes with read_after_write=\"no\" were written to the drive and never used\n\
             # TYPE hypercache_removed_bytes_total counter\n",
        );
        for ((reason, source, read), (_, bytes)) in &removed {
            let _ = writeln!(
                out,
                "hypercache_removed_bytes_total{{reason=\"{reason}\",source=\"{source}\",read_after_write=\"{read}\"}} {bytes}"
            );
        }

        out.push_str(
            "\n# HELP hypercache_cache_hits_by_tier_total Cache hits by the tier the object is on (ram, nvme, or mixed)\n\
             # TYPE hypercache_cache_hits_by_tier_total counter\n",
        );
        for (tier, c) in [
            ("ram", &self.hits_ram),
            ("nvme", &self.hits_nvme),
            ("mixed", &self.hits_mixed),
        ] {
            let _ = writeln!(
                out,
                "hypercache_cache_hits_by_tier_total{{tier=\"{tier}\"}} {}",
                c.load(Ordering::Relaxed)
            );
        }

        out.push_str(
            "\n# HELP hypercache_locate_duration_seconds Time the daemon took to answer a locate: a hit, a miss, or a miss it ingested\n\
             # TYPE hypercache_locate_duration_seconds histogram\n",
        );
        for (result, h) in [
            ("hit", &self.locate_hit),
            ("miss", &self.locate_miss),
            ("ingest", &self.locate_ingest),
        ] {
            h.render(
                out,
                "hypercache_locate_duration_seconds",
                &format!("result=\"{result}\""),
            );
        }

        let health = self.drive_health.lock().unwrap().clone();
        if health.is_empty() {
            return;
        }
        out.push_str(
            "\n# HELP hypercache_drive_health_up 1 if the last SMART read of the drive worked, 0 if it failed\n\
             # TYPE hypercache_drive_health_up gauge\n",
        );
        for (disk, reading) in &health {
            let up = matches!(reading, DriveHealthReading::Ok(_)) as u8;
            let _ = writeln!(
                out,
                "hypercache_drive_health_up{{disk=\"{}\"}} {up}",
                escape_label(disk)
            );
        }
        type Field = (&'static str, &'static str, &'static str, fn(&DriveHealth) -> String);
        let fields: [Field; 11] = [
            (
                "hypercache_drive_capacity_bytes",
                "gauge",
                "Drive capacity in bytes",
                |h| h.capacity_bytes.to_string(),
            ),
            (
                "hypercache_drive_data_written_bytes_total",
                "counter",
                "Bytes the host wrote to the drive, as the drive reports it (all writers, not only HyperCache)",
                |h| h.data_written_bytes.to_string(),
            ),
            (
                "hypercache_drive_data_read_bytes_total",
                "counter",
                "Bytes the host read from the drive, as the drive reports it",
                |h| h.data_read_bytes.to_string(),
            ),
            (
                "hypercache_drive_percentage_used",
                "gauge",
                "The drive's estimate of its rated life used, in percent (can exceed 100)",
                |h| h.percentage_used.to_string(),
            ),
            (
                "hypercache_drive_available_spare_percent",
                "gauge",
                "Spare capacity left, in percent",
                |h| h.available_spare_percent.to_string(),
            ),
            (
                "hypercache_drive_available_spare_threshold_percent",
                "gauge",
                "Spare level below which the drive warns, in percent",
                |h| h.available_spare_threshold_percent.to_string(),
            ),
            (
                "hypercache_drive_critical_warning",
                "gauge",
                "NVMe critical warning bits (0 = none)",
                |h| h.critical_warning.to_string(),
            ),
            (
                "hypercache_drive_temperature_celsius",
                "gauge",
                "Drive composite temperature in degrees Celsius",
                |h| h.temperature_celsius.to_string(),
            ),
            (
                "hypercache_drive_media_errors_total",
                "counter",
                "Unrecovered data integrity errors the drive reports",
                |h| h.media_errors.to_string(),
            ),
            (
                "hypercache_drive_unsafe_shutdowns_total",
                "counter",
                "Power losses without a clean shutdown the drive reports",
                |h| h.unsafe_shutdowns.to_string(),
            ),
            (
                "hypercache_drive_power_on_hours",
                "counter",
                "Hours the drive has been powered on",
                |h| h.power_on_hours.to_string(),
            ),
        ];
        for (name, kind, help, value) in fields {
            let _ = write!(out, "\n# HELP {name} {help}\n# TYPE {name} {kind}\n");
            for (disk, reading) in &health {
                if let DriveHealthReading::Ok(h) = reading {
                    let _ = writeln!(
                        out,
                        "{name}{{disk=\"{}\",model=\"{}\"}} {}",
                        escape_label(disk),
                        escape_label(&h.model),
                        value(h)
                    );
                }
            }
        }
    }

    pub fn render_prometheus(&self) -> String {
        let hits = self.cache_hits.load(Ordering::Relaxed);
        let misses = self.cache_misses.load(Ordering::Relaxed);
        let ingestions = self.ingestions.load(Ordering::Relaxed);
        let bytes = self.bytes_served.load(Ordering::Relaxed);
        let bw = self.last_bandwidth_x100.load(Ordering::Relaxed) as f64 / 100.0;
        let local_meta = self.last_local_meta_us.load(Ordering::Relaxed);
        let remote_meta = self.last_remote_meta_us.load(Ordering::Relaxed);
        let local_ttfb = self.last_local_ttfb_us.load(Ordering::Relaxed);
        let remote_ttfb = self.last_remote_ttfb_us.load(Ordering::Relaxed);

        let capacity = self.storage_capacity_bytes.load(Ordering::Relaxed);
        let used = self.storage_used_bytes.load(Ordering::Relaxed);
        let active_devices = self.active_devices_count.load(Ordering::Relaxed);
        let cached_objects = self.cached_objects_count.load(Ordering::Relaxed);
        let evictions = self.evictions_total.load(Ordering::Relaxed);
        let evicted_bytes = self.evicted_bytes_total.load(Ordering::Relaxed);
        let egress_saved = self.s3_egress_bytes_saved.load(Ordering::Relaxed);
        let time_saved_s = self.gpu_idle_time_saved_ms.load(Ordering::Relaxed) as f64 / 1000.0;

        let util_pct = if capacity > 0 {
            (used as f64 / capacity as f64) * 100.0
        } else {
            0.0
        };

        let cost_saved_dollars = (egress_saved as f64 / (1024.0 * 1024.0 * 1024.0)) * 0.09;
        let total_requests = hits + misses;
        let hit_ratio = if total_requests > 0 {
            (hits as f64 / total_requests as f64) * 100.0
        } else {
            100.0
        };

        let mut out = format!(
            "# HELP hypercache_cache_hits_total Total count of cache hits\n\
             # TYPE hypercache_cache_hits_total counter\n\
             hypercache_cache_hits_total {}\n\n\
             # HELP hypercache_cache_misses_total Total count of cache misses\n\
             # TYPE hypercache_cache_misses_total counter\n\
             hypercache_cache_misses_total {}\n\n\
             # HELP hypercache_ingestions_total Total count of S3 ingestions\n\
             # TYPE hypercache_ingestions_total counter\n\
             hypercache_ingestions_total {}\n\n\
             # HELP hypercache_bytes_served_total Total bytes served from local SSD/NVMe\n\
             # TYPE hypercache_bytes_served_total counter\n\
             hypercache_bytes_served_total {}\n\n\
             # HELP hypercache_hit_ratio_percent Live cache hit ratio percentage\n\
             # TYPE hypercache_hit_ratio_percent gauge\n\
             hypercache_hit_ratio_percent {:.2}\n\n\
             # HELP hypercache_bandwidth_mbps Most recent read throughput in MB/s\n\
             # TYPE hypercache_bandwidth_mbps gauge\n\
             hypercache_bandwidth_mbps {:.2}\n\n\
             # HELP hypercache_local_metadata_latency_us Local UDS metadata handshake latency in microseconds\n\
             # TYPE hypercache_local_metadata_latency_us gauge\n\
             hypercache_local_metadata_latency_us {}\n\n\
             # HELP hypercache_remote_metadata_latency_us Remote S3 metadata latency in microseconds\n\
             # TYPE hypercache_remote_metadata_latency_us gauge\n\
             hypercache_remote_metadata_latency_us {}\n\n\
             # HELP hypercache_local_ttfb_us Local SSD Time-To-First-Byte in microseconds\n\
             # TYPE hypercache_local_ttfb_us gauge\n\
             hypercache_local_ttfb_us {}\n\n\
             # HELP hypercache_remote_ttfb_us Remote S3 Time-To-First-Byte in microseconds\n\
             # TYPE hypercache_remote_ttfb_us gauge\n\
             hypercache_remote_ttfb_us {}\n\n\
             # HELP hypercache_storage_capacity_bytes Total capacity of local striped SSD pool in bytes\n\
             # TYPE hypercache_storage_capacity_bytes gauge\n\
             hypercache_storage_capacity_bytes {}\n\n\
             # HELP hypercache_storage_used_bytes Total cached storage currently used on SSD in bytes\n\
             # TYPE hypercache_storage_used_bytes gauge\n\
             hypercache_storage_used_bytes {}\n\n\
             # HELP hypercache_storage_utilization_percent Storage pool capacity utilization percentage\n\
             # TYPE hypercache_storage_utilization_percent gauge\n\
             hypercache_storage_utilization_percent {:.2}\n\n\
             # HELP hypercache_active_devices_count Number of active striped block devices in the pool\n\
             # TYPE hypercache_active_devices_count gauge\n\
             hypercache_active_devices_count {}\n\n\
             # HELP hypercache_cached_objects_count Number of active model objects cached in Moka\n\
             # TYPE hypercache_cached_objects_count gauge\n\
             hypercache_cached_objects_count {}\n\n\
             # HELP hypercache_evictions_total Total count of evicted models by W-TinyLFU\n\
             # TYPE hypercache_evictions_total counter\n\
             hypercache_evictions_total {}\n\n\
             # HELP hypercache_evicted_bytes_total Total bytes reclaimed by W-TinyLFU eviction\n\
             # TYPE hypercache_evicted_bytes_total counter\n\
             hypercache_evicted_bytes_total {}\n\n\
             # HELP hypercache_s3_egress_bytes_saved_total Total bytes saved from S3 egress by local cache hits\n\
             # TYPE hypercache_s3_egress_bytes_saved_total counter\n\
             hypercache_s3_egress_bytes_saved_total {}\n\n\
             # HELP hypercache_estimated_cost_savings_dollars Estimated dollar savings from S3 egress avoidance\n\
             # TYPE hypercache_estimated_cost_savings_dollars gauge\n\
             hypercache_estimated_cost_savings_dollars {:.4}\n\n\
             # HELP hypercache_gpu_idle_time_saved_seconds Cumulative GPU idle time saved waiting for network downloads\n\
             # TYPE hypercache_gpu_idle_time_saved_seconds counter\n\
             hypercache_gpu_idle_time_saved_seconds {:.3}\n",
            hits, misses, ingestions, bytes, hit_ratio, bw, local_meta, remote_meta,
            local_ttfb, remote_ttfb, capacity, used, util_pct, active_devices,
            cached_objects, evictions, evicted_bytes, egress_saved, cost_saved_dollars, time_saved_s
        );
        self.render_detail(&mut out);
        self.render_operations(&mut out);
        out
    }

    /// Build info, cache contents, write-back, space and kernel I/O series.
    fn render_operations(&self, out: &mut String) {
        let _ = write!(
            out,
            "\n# HELP hypercache_build_info The daemon's version (always 1)\n\
             # TYPE hypercache_build_info gauge\n\
             hypercache_build_info{{version=\"{}\"}} 1\n\
             # HELP hypercache_start_time_seconds When the daemon started, in Unix seconds\n\
             # TYPE hypercache_start_time_seconds gauge\n\
             hypercache_start_time_seconds {:.3}\n",
            env!("CARGO_PKG_VERSION"),
            self.started_at
        );

        let contents = self.contents_source.lock().unwrap().as_ref().map(|f| f());
        if let Some(c) = contents {
            type Pick = fn(&(u64, u64)) -> u64;
            let series: [(&str, &str, Pick); 2] = [
                (
                    "hypercache_cached_objects_by_state",
                    "Cached objects by state: clean (ingested), staged, committed (upload queued), syncing_backend, synced_backend, sync_failed, replica_committed, local_only",
                    |v| v.0,
                ),
                ("hypercache_cached_bytes_by_state", "Cached bytes by state (see hypercache_cached_objects_by_state)", |v| v.1),
            ];
            for (name, help, pick) in series {
                let _ = write!(out, "\n# HELP {name} {help}\n# TYPE {name} gauge\n");
                for (state, v) in &c.by_state {
                    let _ = writeln!(out, "{name}{{state=\"{state}\"}} {}", pick(v));
                }
            }
            let pending: (u64, u64) = PENDING_UPLOAD_STATES
                .iter()
                .filter_map(|s| c.by_state.get(s))
                .fold((0, 0), |a, v| (a.0 + v.0, a.1 + v.1));
            let now = chrono::Utc::now().timestamp();
            let oldest = c.oldest_pending_upload.map_or(0, |t| (now - t).max(0));
            let _ = write!(
                out,
                "\n# HELP hypercache_pinned_objects Pinned objects (never evicted)\n\
                 # TYPE hypercache_pinned_objects gauge\n\
                 hypercache_pinned_objects {}\n\
                 # HELP hypercache_pinned_bytes Bytes of pinned objects\n\
                 # TYPE hypercache_pinned_bytes gauge\n\
                 hypercache_pinned_bytes {}\n\
                 # HELP hypercache_pending_upload_objects Objects written to the cache and not yet in the backend (committed, syncing or failed). They cannot be evicted\n\
                 # TYPE hypercache_pending_upload_objects gauge\n\
                 hypercache_pending_upload_objects {}\n\
                 # HELP hypercache_pending_upload_bytes Bytes not yet in the backend\n\
                 # TYPE hypercache_pending_upload_bytes gauge\n\
                 hypercache_pending_upload_bytes {}\n\
                 # HELP hypercache_pending_upload_oldest_seconds How long ago the oldest object not yet in the backend was written (0 when none)\n\
                 # TYPE hypercache_pending_upload_oldest_seconds gauge\n\
                 hypercache_pending_upload_oldest_seconds {}\n",
                c.pinned.0, c.pinned.1, pending.0, pending.1, oldest
            );
            type Space = fn(&DeviceSpace) -> u64;
            let space: [(&str, &str, Space); 4] = [
                (
                    "hypercache_device_capacity_bytes",
                    "Capacity of each cache device (shm for the RAM tier)",
                    |d| d.capacity_bytes,
                ),
                (
                    "hypercache_device_free_bytes",
                    "Space that can be allocated now on each cache device",
                    |d| d.free_bytes,
                ),
                (
                    "hypercache_device_reclaiming_bytes",
                    "Freed space still in the reclaim grace period, reusable once it ends",
                    |d| d.reclaiming_bytes,
                ),
                (
                    "hypercache_device_reserve_bytes",
                    "Space kept free ahead of need (reclaim_reserve_percent)",
                    |d| d.reserve_bytes,
                ),
            ];
            for (name, help, pick) in space {
                let _ = write!(out, "\n# HELP {name} {help}\n# TYPE {name} gauge\n");
                for (dev, d) in &c.devices {
                    let _ = writeln!(
                        out,
                        "{name}{{tier=\"{}\",device=\"{}\"}} {}",
                        d.tier,
                        escape_label(dev),
                        pick(d)
                    );
                }
            }
        }

        let uploads = self.uploads.lock().unwrap().clone();
        out.push_str(
            "\n# HELP hypercache_backend_uploads_total Uploads to the authoritative backend (write-back and write-through), by backend and result\n\
             # TYPE hypercache_backend_uploads_total counter\n",
        );
        for ((backend, result), (n, _)) in &uploads {
            let _ = writeln!(
                out,
                "hypercache_backend_uploads_total{{backend=\"{backend}\",result=\"{result}\"}} {n}"
            );
        }
        out.push_str(
            "\n# HELP hypercache_backend_upload_bytes_total Bytes of uploads to the backend, by backend and result\n\
             # TYPE hypercache_backend_upload_bytes_total counter\n",
        );
        for ((backend, result), (_, b)) in &uploads {
            let _ = writeln!(
                out,
                "hypercache_backend_upload_bytes_total{{backend=\"{backend}\",result=\"{result}\"}} {b}"
            );
        }
        out.push_str(
            "\n# HELP hypercache_backend_upload_duration_seconds Time to upload an object to the backend (successful uploads)\n\
             # TYPE hypercache_backend_upload_duration_seconds histogram\n",
        );
        self.upload_s3
            .render(out, "hypercache_backend_upload_duration_seconds", "backend=\"s3\"");
        self.upload_nfs
            .render(out, "hypercache_backend_upload_duration_seconds", "backend=\"nfs\"");

        let waits = self.allocation_waits.lock().unwrap().clone();
        let failures = self.allocation_failures.lock().unwrap().clone();
        out.push_str(
            "\n# HELP hypercache_allocation_waits_total Writes that waited for freed space to finish its reclaim grace period\n\
             # TYPE hypercache_allocation_waits_total counter\n",
        );
        for (dev, (n, _)) in &waits {
            let _ = writeln!(
                out,
                "hypercache_allocation_waits_total{{device=\"{}\"}} {n}",
                escape_label(dev)
            );
        }
        out.push_str(
            "\n# HELP hypercache_allocation_wait_seconds_total Time writes spent waiting for freed space\n\
             # TYPE hypercache_allocation_wait_seconds_total counter\n",
        );
        for (dev, (_, secs)) in &waits {
            let _ = writeln!(
                out,
                "hypercache_allocation_wait_seconds_total{{device=\"{}\"}} {secs:.6}",
                escape_label(dev)
            );
        }
        out.push_str(
            "\n# HELP hypercache_allocation_failures_total Writes that failed because the device had no space, even after evicting and waiting\n\
             # TYPE hypercache_allocation_failures_total counter\n",
        );
        for (dev, n) in &failures {
            let _ = writeln!(
                out,
                "hypercache_allocation_failures_total{{device=\"{}\"}} {n}",
                escape_label(dev)
            );
        }

        let disks = self.nvme_disks.lock().unwrap().clone();
        let stats: Vec<(String, DiskIoStats)> = disks
            .iter()
            .filter_map(|d| {
                let name = d.trim_start_matches("/dev/");
                let text = std::fs::read_to_string(format!("/sys/block/{name}/stat")).ok()?;
                Some((d.clone(), parse_disk_stat(&text)?))
            })
            .collect();
        if stats.is_empty() {
            return;
        }
        type Io = (&'static str, &'static str, &'static str, fn(&DiskIoStats) -> String);
        let fields: [Io; 10] = [
            (
                "hypercache_drive_io_reads_total",
                "counter",
                "Reads the kernel completed on the drive (all processes)",
                |s| s.reads.to_string(),
            ),
            (
                "hypercache_drive_io_read_bytes_total",
                "counter",
                "Bytes read from the drive (all processes)",
                |s| s.read_bytes.to_string(),
            ),
            (
                "hypercache_drive_io_read_time_seconds_total",
                "counter",
                "Time reads spent in the drive's queue and on the drive",
                |s| format!("{:.3}", s.read_ms as f64 / 1000.0),
            ),
            (
                "hypercache_drive_io_writes_total",
                "counter",
                "Writes the kernel completed on the drive (all processes)",
                |s| s.writes.to_string(),
            ),
            (
                "hypercache_drive_io_write_bytes_total",
                "counter",
                "Bytes written to the drive (all processes)",
                |s| s.write_bytes.to_string(),
            ),
            (
                "hypercache_drive_io_write_time_seconds_total",
                "counter",
                "Time writes spent in the drive's queue and on the drive",
                |s| format!("{:.3}", s.write_ms as f64 / 1000.0),
            ),
            (
                "hypercache_drive_io_discard_bytes_total",
                "counter",
                "Bytes discarded (trimmed) on the drive",
                |s| s.discard_bytes.to_string(),
            ),
            (
                "hypercache_drive_io_in_flight",
                "gauge",
                "I/Os in flight on the drive now",
                |s| s.in_flight.to_string(),
            ),
            (
                "hypercache_drive_io_busy_seconds_total",
                "counter",
                "Time the drive had at least one I/O in flight (rate = utilization)",
                |s| format!("{:.3}", s.busy_ms as f64 / 1000.0),
            ),
            (
                "hypercache_drive_io_queue_seconds_total",
                "counter",
                "Sum of the time every I/O spent in flight (rate = average queue depth)",
                |s| format!("{:.3}", s.queue_ms as f64 / 1000.0),
            ),
        ];
        for (name, kind, help, value) in fields {
            let _ = write!(out, "\n# HELP {name} {help}\n# TYPE {name} {kind}\n");
            for (disk, s) in &stats {
                let _ = writeln!(out, "{name}{{disk=\"{}\"}} {}", escape_label(disk), value(s));
            }
        }
    }
}

#[derive(Clone)]
pub struct TelemetryCollector {
    pub state: Arc<MetricsState>,
}

impl TelemetryCollector {
    pub fn new(bind_addr: &str, metrics_port: u16, enabled: bool) -> Self {
        let state = Arc::new(MetricsState::default());
        let state_for_metrics = Arc::clone(&state);
        let bind_str = format!("{}:{}", bind_addr, metrics_port);

        if enabled {
            // Spawn high-performance Prometheus HTTP metrics exporter
            tokio::spawn(async move {
                match TcpListener::bind(&bind_str).await {
                    Ok(listener) => {
                        info!(
                            "HyperCache Prometheus metrics exporter listening on http://{}/metrics",
                            bind_str
                        );
                        loop {
                            if let Ok((mut stream, _)) = listener.accept().await {
                                let state = Arc::clone(&state_for_metrics);
                                tokio::spawn(async move {
                                    let mut buf = [0u8; 1024];
                                    let _ = stream.read(&mut buf).await;
                                    let body = state.render_prometheus();
                                    let response = format!(
                                        "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: {}\r\nAccess-Control-Allow-Origin: *\r\nConnection: close\r\n\r\n{}",
                                        body.len(),
                                        body
                                    );
                                    let _ = stream.write_all(response.as_bytes()).await;
                                    let _ = stream.flush().await;
                                });
                            }
                        }
                    }
                    Err(e) => {
                        tracing::warn!("Could not bind Prometheus metrics on {}: {}", bind_str, e);
                    }
                }
            });
        }

        Self { state }
    }

    pub fn record(&self, event: TelemetryEvent) {
        match event.event_type.as_str() {
            "CACHE_HIT" => {
                self.state.cache_hits.fetch_add(1, Ordering::Relaxed);
                self.state
                    .bytes_served
                    .fetch_add(event.object_size_bytes, Ordering::Relaxed);
                self.state
                    .s3_egress_bytes_saved
                    .fetch_add(event.object_size_bytes, Ordering::Relaxed);
                if event.bandwidth_mbps > 0.0 {
                    self.state
                        .last_bandwidth_x100
                        .store((event.bandwidth_mbps * 100.0) as u64, Ordering::Relaxed);
                }
                if event.local_meta_us > 0 {
                    self.state
                        .last_local_meta_us
                        .store(event.local_meta_us, Ordering::Relaxed);
                }
                if event.remote_meta_us > 0 {
                    self.state
                        .last_remote_meta_us
                        .store(event.remote_meta_us, Ordering::Relaxed);
                }
                if event.local_ttfb_us > 0 {
                    self.state
                        .last_local_ttfb_us
                        .store(event.local_ttfb_us, Ordering::Relaxed);
                }
                if event.remote_ttfb_us > 0 {
                    self.state
                        .last_remote_ttfb_us
                        .store(event.remote_ttfb_us, Ordering::Relaxed);
                }
                if event.time_saved_ms > 0 {
                    self.state
                        .gpu_idle_time_saved_ms
                        .fetch_add(event.time_saved_ms, Ordering::Relaxed);
                }
            }
            "CACHE_MISS" => {
                self.state.cache_misses.fetch_add(1, Ordering::Relaxed);
            }
            "INGESTION" => {
                self.state.ingestions.fetch_add(1, Ordering::Relaxed);
                self.state
                    .storage_used_bytes
                    .fetch_add(event.object_size_bytes, Ordering::Relaxed);
                self.state.cached_objects_count.fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{ChunkDescriptor, StorageTier};
    use std::time::Duration;

    fn lines(text: &str, prefix: &str) -> Vec<String> {
        text.lines()
            .filter(|l| l.starts_with(prefix))
            .map(String::from)
            .collect()
    }

    #[test]
    fn test_bytes_written_by_tier_device_and_source() {
        let m = MetricsState::default();
        m.device_disks
            .lock()
            .unwrap()
            .insert("/dev/nvme0n1p2".into(), "/dev/nvme0n1".into());
        m.record_write(StorageTier::Nvme, "/dev/nvme0n1p2", WriteSource::Ingest, 100);
        m.record_write(StorageTier::Nvme, "/dev/nvme0n1p2", WriteSource::Ingest, 50);
        m.record_write(StorageTier::Nvme, "/dev/nvme0n1p2", WriteSource::KvCache, 7);
        // Every RAM chunk is its own file: they all count under one device
        m.record_write(
            StorageTier::Ram,
            "/dev/shm/hypercache/a_chunk_0",
            WriteSource::Checkpoint,
            10,
        );
        m.record_write(
            StorageTier::Ram,
            "/dev/shm/hypercache/b_chunk_3",
            WriteSource::Checkpoint,
            5,
        );
        m.record_write(StorageTier::Nvme, "/dev/nvme1n1", WriteSource::Replica, 0); // nothing written
        let out = m.render_prometheus();
        assert_eq!(
            lines(&out, "hypercache_bytes_written_total{"),
            vec![
                r#"hypercache_bytes_written_total{tier="nvme",device="/dev/nvme0n1p2",disk="/dev/nvme0n1",source="ingest"} 150"#,
                r#"hypercache_bytes_written_total{tier="nvme",device="/dev/nvme0n1p2",disk="/dev/nvme0n1",source="kv_cache"} 7"#,
                r#"hypercache_bytes_written_total{tier="ram",device="shm",disk="",source="checkpoint"} 15"#,
            ]
        );
    }

    #[test]
    fn test_wear_series_start_at_zero() {
        let m = MetricsState::default();
        m.init_series(&["/dev/nvme0n1".to_string()], true);
        let out = m.render_prometheus();
        assert!(out.contains(
            r#"hypercache_bytes_written_total{tier="nvme",device="/dev/nvme0n1",disk="",source="kv_cache"} 0"#
        ));
        assert!(out.contains(r#"hypercache_bytes_written_total{tier="ram",device="shm",disk="",source="ingest"} 0"#));
        assert!(out
            .contains(r#"hypercache_removed_bytes_total{reason="capacity",source="ingest",read_after_write="yes"} 0"#));
        // A later write adds to the series rather than creating it
        m.record_write(StorageTier::Nvme, "/dev/nvme0n1", WriteSource::KvCache, 9);
        assert!(m.render_prometheus().contains(
            r#"hypercache_bytes_written_total{tier="nvme",device="/dev/nvme0n1",disk="",source="kv_cache"} 9"#
        ));
    }

    #[test]
    fn test_disk_stat_is_parsed_in_bytes_and_seconds() {
        // A real /sys/block/nvme0n1/stat line (kernel 6.8: 17 fields)
        let line = "  194302     4310 21739330    52113   812211   223004 99812336  1423990        3   612340  1476221    10234        0 88472320     2310    40011    11301\n";
        let s = parse_disk_stat(line).unwrap();
        assert_eq!(s.reads, 194302);
        assert_eq!(s.read_bytes, 21739330 * 512);
        assert_eq!(s.read_ms, 52113);
        assert_eq!(s.writes, 812211);
        assert_eq!(s.write_bytes, 99812336 * 512);
        assert_eq!(s.write_ms, 1423990);
        assert_eq!(s.in_flight, 3);
        assert_eq!(s.busy_ms, 612340);
        assert_eq!(s.queue_ms, 1476221);
        assert_eq!(s.discard_bytes, 88472320 * 512);
        // An old kernel without discard fields, and garbage
        let old = parse_disk_stat("1 0 8 1 2 0 16 2 0 3 3").unwrap();
        assert_eq!((old.read_bytes, old.discard_bytes), (4096, 0));
        assert!(parse_disk_stat("").is_none());
    }

    #[test]
    fn test_build_info_uploads_and_allocations_are_exported() {
        let m = MetricsState::default();
        m.init_series(&["/dev/nvme0n1".to_string()], false);
        m.record_upload("s3", true, 1000, Duration::from_millis(30));
        m.record_upload("s3", false, 500, Duration::from_secs(9));
        m.record_allocation_wait("/dev/nvme0n1", Duration::from_millis(1500));
        m.record_allocation_failure("/dev/nvme0n1");
        let out = m.render_prometheus();
        assert!(out.contains(&format!(
            "hypercache_build_info{{version=\"{}\"}} 1",
            env!("CARGO_PKG_VERSION")
        )));
        assert!(out.contains("hypercache_start_time_seconds "));
        assert!(out.contains(r#"hypercache_backend_uploads_total{backend="s3",result="ok"} 1"#));
        assert!(out.contains(r#"hypercache_backend_uploads_total{backend="s3",result="failed"} 1"#));
        assert!(out.contains(r#"hypercache_backend_uploads_total{backend="nfs",result="ok"} 0"#));
        assert!(out.contains(r#"hypercache_backend_upload_bytes_total{backend="s3",result="failed"} 500"#));
        // Only successful uploads are timed
        assert!(out.contains(r#"hypercache_backend_upload_duration_seconds_count{backend="s3"} 1"#));
        assert!(out.contains(r#"hypercache_allocation_waits_total{device="/dev/nvme0n1"} 1"#));
        assert!(out.contains(r#"hypercache_allocation_wait_seconds_total{device="/dev/nvme0n1"} 1.500000"#));
        assert!(out.contains(r#"hypercache_allocation_failures_total{device="/dev/nvme0n1"} 1"#));
        // No contents source registered: no contents series
        assert!(!out.contains("hypercache_pending_upload_bytes"));
    }

    #[test]
    fn test_label_values_are_escaped() {
        let m = MetricsState::default();
        m.record_write(StorageTier::Nvme, "/mnt/a \"b\"\\c", WriteSource::Ingest, 1);
        let out = m.render_prometheus();
        assert!(out.contains(r#"device="/mnt/a \"b\"\\c""#), "{}", out);
    }

    #[test]
    fn test_removals_by_reason_source_and_read_state() {
        let m = MetricsState::default();
        m.record_removal("capacity", "ingest", Some(false), 100);
        m.record_removal("capacity", "ingest", Some(false), 20);
        m.record_removal("capacity", "kv_cache", Some(true), 5);
        m.record_removal("explicit", "checkpoint", None, 9);
        let out = m.render_prometheus();
        assert_eq!(
            lines(&out, "hypercache_removed_bytes_total{"),
            vec![
                r#"hypercache_removed_bytes_total{reason="capacity",source="ingest",read_after_write="no"} 120"#,
                r#"hypercache_removed_bytes_total{reason="capacity",source="kv_cache",read_after_write="yes"} 5"#,
                r#"hypercache_removed_bytes_total{reason="explicit",source="checkpoint",read_after_write="unknown"} 9"#,
            ]
        );
        assert!(out.contains(
            r#"hypercache_removed_objects_total{reason="capacity",source="ingest",read_after_write="no"} 2"#
        ));
    }

    #[test]
    fn test_hits_are_counted_by_the_tiers_of_their_layout() {
        let m = MetricsState::default();
        let ram = ChunkDescriptor::new(StorageTier::Ram, "/dev/shm/x", 0, 1);
        let nvme = ChunkDescriptor::new(StorageTier::Nvme, "/dev/nvme0n1", 4096, 1);
        m.record_hit_tier(std::slice::from_ref(&ram));
        m.record_hit_tier(&[nvme.clone(), nvme.clone()]);
        m.record_hit_tier(&[ram, nvme]);
        m.record_hit_tier(&[nvme_only()]);
        let out = m.render_prometheus();
        assert!(out.contains(r#"hypercache_cache_hits_by_tier_total{tier="ram"} 1"#));
        assert!(out.contains(r#"hypercache_cache_hits_by_tier_total{tier="nvme"} 2"#));
        assert!(out.contains(r#"hypercache_cache_hits_by_tier_total{tier="mixed"} 1"#));
    }

    fn nvme_only() -> ChunkDescriptor {
        ChunkDescriptor::new(StorageTier::Nvme, "/dev/nvme1n1", 4096, 1)
    }

    #[test]
    fn test_histogram_buckets_are_cumulative() {
        let h = Histogram::new(&[0.001, 0.01, 1.0]);
        h.observe(Duration::from_micros(500)); // <= 1 ms
        h.observe(Duration::from_millis(5)); // <= 10 ms
        h.observe(Duration::from_millis(5));
        h.observe(Duration::from_secs(3)); // only +Inf
        let mut out = String::new();
        h.render(&mut out, "x", "result=\"hit\"");
        assert_eq!(
            out.lines().collect::<Vec<_>>(),
            vec![
                r#"x_bucket{result="hit",le="0.001"} 1"#,
                r#"x_bucket{result="hit",le="0.01"} 3"#,
                r#"x_bucket{result="hit",le="1"} 3"#,
                r#"x_bucket{result="hit",le="+Inf"} 4"#,
                r#"x_sum{result="hit"} 3.010500000"#,
                r#"x_count{result="hit"} 4"#,
            ]
        );
    }

    #[test]
    fn test_drive_health_lists_failed_reads_as_down_only() {
        let m = MetricsState::default();
        assert!(
            !m.render_prometheus().contains("hypercache_drive_"),
            "no drive series without readings"
        );
        let health = DriveHealth {
            model: "Test Drive".into(),
            capacity_bytes: 960_000_000_000,
            temperature_celsius: 41,
            percentage_used: 3,
            data_written_bytes: 512_000,
            ..Default::default()
        };
        m.drive_health
            .lock()
            .unwrap()
            .insert("/dev/nvme0n1".into(), DriveHealthReading::Ok(health));
        m.drive_health.lock().unwrap().insert(
            "/dev/nvme1n1".into(),
            DriveHealthReading::Failed("Operation not permitted".into()),
        );
        let out = m.render_prometheus();
        assert!(out.contains(r#"hypercache_drive_health_up{disk="/dev/nvme0n1"} 1"#));
        assert!(out.contains(r#"hypercache_drive_health_up{disk="/dev/nvme1n1"} 0"#));
        assert!(out.contains(r#"hypercache_drive_temperature_celsius{disk="/dev/nvme0n1",model="Test Drive"} 41"#));
        assert!(
            out.contains(r#"hypercache_drive_data_written_bytes_total{disk="/dev/nvme0n1",model="Test Drive"} 512000"#)
        );
        assert!(!out.contains(r#"hypercache_drive_temperature_celsius{disk="/dev/nvme1n1""#));
    }

    #[test]
    fn test_every_series_has_help_and_type() {
        let m = MetricsState::default();
        m.record_write(StorageTier::Nvme, "/dev/nvme0n1", WriteSource::Ingest, 1);
        m.record_removal("capacity", "ingest", Some(false), 1);
        m.drive_health
            .lock()
            .unwrap()
            .insert("/dev/nvme0n1".into(), DriveHealthReading::Ok(DriveHealth::default()));
        let out = m.render_prometheus();
        let typed: std::collections::HashSet<&str> = out
            .lines()
            .filter_map(|l| l.strip_prefix("# TYPE "))
            .filter_map(|l| l.split(' ').next())
            .collect();
        for line in out.lines().filter(|l| !l.is_empty() && !l.starts_with('#')) {
            let name = line.split(['{', ' ']).next().unwrap();
            let base = name
                .strip_suffix("_bucket")
                .or_else(|| name.strip_suffix("_sum"))
                .or_else(|| name.strip_suffix("_count"))
                .filter(|b| typed.contains(b))
                .unwrap_or(name);
            assert!(typed.contains(base), "{} has no # TYPE line", name);
        }
    }
}
