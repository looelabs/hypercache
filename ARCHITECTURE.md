# HyperCache Architecture Whitepaper: High-Performance Host-Based AI Storage & Cache Acceleration

---

## 1. Executive Summary & Problem Statement

Modern Large Language Model (LLM) and foundation model training and inference workloads are fundamentally constrained by I/O bottlenecks. While GPU compute capabilities have grown exponentially—an NVIDIA H100 delivers up to 3,958 TFLOPS of FP8 compute—the data delivery pipeline remains tethered to remote object stores (Amazon S3, Cloudflare R2, Ceph, MinIO).

### The Three AI Storage Bottlenecks:
1. **Network Stack Latency & TTFB**: Remote S3 GET requests suffer from DNS resolution, TLS 1.3 handshake negotiation, TCP slow-start, and HTTP roundtrip overheads, resulting in Time-To-First-Byte (TTFB) latencies of **35 ms to 130 ms** per request.
2. **Shared Storage Contention & GPU Starvation**: Even on 200GbE and 400GbE+ cluster fabrics, central storage bandwidth is shared across all nodes and GPUs pulling checkpoints simultaneously—saturating shared storage links, contending with inter-node NCCL traffic, and stalling GPU execution units.
3. **Host CPU & Kernel Page Cache Pollution**: Traditional POSIX buffered I/O (`read()`, `fread()`) requires multiple memory copies (`kernel buffer -> page cache -> user buffer -> CUDA pinned host memory -> GPU VRAM`), consuming significant CPU cycles and displacing valuable system memory.

### The HyperCache Solution:
**HyperCache** is an autonomous, multi-tier host acceleration engine designed to eliminate network overhead and CPU memory copies. By combining an in-memory **W-TinyLFU metadata engine (Moka)** with **Tier 1: Host RAM / CXL-Ready Shared Memory (`/dev/shm`)** and **Tier 2: Parallel Direct Block DMA across Striped NVMe Arrays**, HyperCache achieves:
- **Tier 1 (Host RAM / Shared Memory)**: **50.0 GB/s to 100+ GB/s** at DDR5 / CXL memory bus line rate with **< 10 µs** metadata latency.
- **Tier 2 (Striped Local NVMe Pool)**: Up to **~7.0 GB/s per PCIe Gen 4 NVMe** and **~14.0 GB/s per PCIe Gen 5 NVMe** line-rate flash bandwidth with **< 1 ms** resolution.
- **CPU & GPU Agnostic**: Runs natively on both GPU compute clusters (with Direct Block DMA / GDS) and CPU-only inference/data-processing nodes with zero CUDA dependencies.

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                       AI APPLICATION LAYER (PyTorch / Safetensors)           │
│                            torch.load("hypercache://models/llama-3/weights") │
└──────────────────────────────────────┬──────────────────────────────────────┘
                                       │
            1. Metadata Locate Request │ 3. Zero-Copy DMA / Memory Mapping
               (Sub-ms Unix Domain Sock)│    (Zero-Copy Kernel Direct I/O / mmap)
                                       ▼                           ▼
┌──────────────────────────────────────────────┐        ┌─────────────────────┐
│          HYPERCACHE CONTROL PLANE (Rust)     │        │ TIER 1: HOST RAM    │
│  ┌────────────────────────────────────────┐  │        │ (POSIX /dev/shm)    │
│  │ Ephemeral Moka Metadata (W-TinyLFU)    │  │        │ 50 - 100+ GB/s      │
│  └────────────────────────────────────────┘  │        └──────────▲──────────┘
│  ┌────────────────────────────────────────┐  │                   │
│  │ Auto-Discovery & OS Root Protection    │  │                   │ 2. Route & Stripe
│  └────────────────────────────────────────┘  │        ┌──────────┴──────────┐
│  ┌────────────────────────────────────────┐  │        │ TIER 2: STRIPED NVMe│
│  │ Ingestion Engine (Multi-Tier Router)   │──┼───────►│ Drive 0: /dev/nvme0 │
│  └────────────────────────────────────────┘  │        │ Drive 1: /dev/nvme1 │
│  ┌────────────────────────────────────────┐  │        │ 7 - 14+ GB/s / drive│
│  │ Prometheus Exporter (:9110/metrics)   │  │        └─────────────────────┘
│  └────────────────────────────────────────┘  │
└──────────────────────┬───────────────────────┘
                       │
                       │ Cache Miss Fallback (HTTPS/REST or POSIX NFS)
                       ▼
┌──────────────────────────────────────────────┐
│  AUTHORITATIVE BACKENDS (S3 / Ceph / NFS)    │
└──────────────────────────────────────────────┘
```

---

## 2. High-Level Architecture & Core Principles

HyperCache enforces strict separation between the **Control Plane** (metadata resolution, drive safety, admission/eviction lifecycle, telemetry) and the **Data Plane** (high-throughput zero-copy DMA streaming).

### Core Design Principles:
- **Zero External Database Overhead**: No Redis, PostgreSQL, SQLite, or ClickHouse daemons required. The entire control plane operates as an ephemeral in-memory state engine.
- **Hardware Direct Block Access**: Bypasses local filesystem overhead (ext4/XFS journal locks, inode allocation, directory tree traversal) by addressing raw block devices at physical 4 MiB striped chunk boundaries.
- **Strict Sector & Memory Alignment**: Leverages Linux kernel `O_DIRECT` and page-aligned memory buffers (`mmap.mmap(-1, len)`) to initiate Direct Memory Access (DMA) transactions straight from NVMe flash controllers.
- **Zero-Docker Single Binary**: Compiles into a self-contained executable (`./hypercache`) with native Prometheus metrics export on port `9110`.

---

## 3. Subsystem Architecture & Implementation

### 3.1. Hardware Auto-Discovery & Safety Engine

HyperCache dynamically scans the host system on startup without requiring manual drive configurations.

```
/sys/class/block/
 ├── nvme0n1 ── (Excluded: Root Mountpoint "/")
 ├── nvme1n1 ── (Accepted: Raw NVMe Device -> Capacity: 3.84 TiB)
 └── nvme2n1 ── (Accepted: Raw NVMe Device -> Capacity: 3.84 TiB)
```

#### Discovery Algorithm (`discovery.rs`):
1. **Sysfs Traversal**: Iterates over all block devices in `/sys/class/block/` matching allowed drive prefixes (`nvme*`, `sd*`).
2. **Root Device & Mount Exclusion**:
   - Reads `/proc/mounts`, `/proc/self/mountinfo` (by device number, so links and aliases such as `/dev/disk/by-uuid/...` and `/dev/root` match), `/proc/swaps`, and `/sys/class/block/<dev>/holders`, and excludes each in-use device with its parent disk and the disks under it (`slaves`).
   - With `exclude_root_device` (default), the disk holding `/` is excluded even when `exclude_mounted_devices = false`.
   - With `include_partitions = false`, a whole disk that has partitions is excluded.
3. **Signature Detection** (`exclude_devices_with_existing_fs`, default on):
   - Reads the first 256 KiB and excludes devices holding a filesystem (ext2/3/4, XFS, Btrfs, FAT, NTFS, swap, ISO 9660), a partition table (GPT, MBR), or a volume manager, RAID or encryption header (LVM2, md RAID 1.1/1.2, LUKS, ZFS, Ceph BlueStore). A device that cannot be read is excluded too.
   - Short header signatures are only looked for below `device_start_offset_bytes`, where HyperCache never writes, so its own data can't make it refuse its own drive.
   - `force_use_devices` overrides the check for named devices. Manual mode (`block_devices`) skips discovery checks.
   - Not detected by signature: md RAID 0.90/1.0 (superblock at the end of the device). The ownership check below refuses such drives anyway, since they are not blank.
4. **Ownership** (`device_claim.rs`, needs `device_start_offset_bytes` >= 4096):
   - A claimed drive carries a 4 KiB marker at offset 0 (magic `HYPERCACHE-DEVICE-V1`, serial, model, claim time, CRC32). A marked drive is used as is.
   - An unmarked drive is used only if it reads as blank (first and last 1 MiB, and 64 samples between, all zeros) or the saved manifest lists it (drives claimed before markers existed); the daemon then writes the marker before storing anything.
   - Any other unmarked drive is refused with a warning naming it (model, serial, size) and how to erase it. `zero_devices_with_data` (by `/dev/disk/by-id/` name) and `hypercache prepare-drive` erase it (BLKDISCARD of the whole drive, BLKZEROOUT of the first and last 1 MiB, O_EXCL open) and mark it. `force_use_devices` uses it without erasing.
   - Claims happen in `start` only; `inspect` and `check` never write.
5. **Capacity Calculation**: Reads `/sys/class/block/<dev>/size` (sectors $\times$ 512 bytes) and builds the aggregate multi-drive storage pool.

---

### 3.2. Ephemeral In-Memory Metadata Engine (Moka W-TinyLFU)

Traditional caching architectures rely on external key-value stores (Redis) which incur socket serialization, TCP overhead, and memory duplication. HyperCache uses an embedded, thread-safe in-process cache built on **Moka** (`moka::future::Cache`).

#### W-TinyLFU Admission & Eviction Policy:
- **Window TinyLFU**: Tracks object access frequency using a compact Count-Min 4-bit sketch with dynamic aging (decay).
- **Size-Aware Weigher**: Evictions are computed directly on physical chunk payload bytes (`EntryWeight = ObjectSizeBytes`), ensuring strict adherence to the configured NVMe capacity limit.
- **Reclaim Grace Period**: Freed extents (evicted, replaced or deleted objects) wait `reclaim_grace_secs` (default 30) in a quarantine before reuse, because clients read raw offsets from a layout they resolved earlier. When a device is full, an allocation looks for one contiguous run of the device that fits the request, made of free space, quarantined extents that come back within one grace period, and clean, unpinned objects. It picks the coldest such run (the one whose most recently used object was used longest ago; a run with nothing to evict wins), evicts the objects in it into the quarantine, and waits for the run, at most one grace period. A block is allocated in one piece, so evicting by recency alone could free enough bytes in separate holes and still not fit. If no run fits, the allocation fails at once, without evicting anything. Since a wait costs a whole grace period, the same wait also makes room for the object's later chunks on that device (up to 256 chunks): ingest and staged writes pass the object's size, so a large write to a full device waits about one grace period, not one per chunk. Space is never reused early to make room. To keep that wait rare, `reclaim_reserve_percent` (default 5) evicts ahead of need. After each allocation, free plus quarantined space on the device is counted only in contiguous runs that hold a whole chunk (`chunk_size_bytes`); if that is below the reserve, the coldest chunk-sized runs are evicted, the same way as above. Holes smaller than a chunk don't count: they add up in bytes but serve no chunk.
- **Pinning**: Pinned objects are never evicted automatically (Moka, capacity pressure, reserve). A pin is set with `preload --pin`, `hypercache pin` or the client's `pin()`, sticks through re-ingest, overwrite and `refresh`, and is cleared only by `hypercache unpin`. `purge` keeps pinned objects unless `--include-pinned` is given.
- **Sub-Millisecond Routing**: Lookups return the full physical striping layout (chunk indices, physical device paths, exact byte offsets, and chunk lengths) in **$< 1\text{ ms}$** over Unix Domain Sockets (`/run/hypercache/hypercache.sock` or fallback `/tmp/hypercache/hypercache.sock`).

#### IPC Wire Protocol (`protocol.rs`):
Communication between the Python Data Plane and the Rust Control Plane uses newline-delimited JSON over local Unix Domain Sockets:

```json
// Locate Request (Python -> Rust)
{ "Locate": { "uri": "hypercache://models/llama-3/weights.safetensors", "auto_ingest": true } }

// Locate Response (Rust -> Python)
{
  "status": "Hit",
  "object_size": 5242880000,
  "chunk_size": 4194304,
  "chunk_layout": [
    { "chunk_index": 0, "device": "/dev/nvme1n1", "offset": 4096, "length": 4194304 },
    { "chunk_index": 1, "device": "/dev/nvme2n1", "offset": 4096, "length": 4194304 },
    { "chunk_index": 2, "device": "/dev/nvme1n1", "offset": 4198400, "length": 4194304 },
    { "chunk_index": 3, "device": "/dev/nvme2n1", "offset": 4198400, "length": 4194304 }
  ]
}
```

---

### 3.3. Ingestion & Multi-Drive Striping Engine

When an object is requested for the first time (`Cache MISS`), the Ingestion Engine coordinates background fetching and physical block striping.

```
Authoritative S3 Object (5.00 GB Payload)
  │
  ├── Chunk 0 (4 MiB) ──► Target: /dev/nvme1n1 @ Offset 4096       (this object's start drive)
  ├── Chunk 1 (4 MiB) ──► Target: /dev/nvme2n1 @ Offset 4096
  ├── Chunk 2 (4 MiB) ──► Target: /dev/nvme1n1 @ Offset 4198400
  ├── Chunk 3 (4 MiB) ──► Target: /dev/nvme2n1 @ Offset 4198400
  └── Chunk N (4 MiB) ──► Target: /dev/nvme((Start + N) % Count) @ Offset ...
```

#### Striping Strategy (`striper.rs`):
- **Fixed 4 MiB Chunk Sizing**: Aligns with NVMe internal erase block boundaries and flash page allocation units, minimizing write amplification.
- **Round-Robin Multi-Drive Striping**: Distributes sequential chunks across all discovered block devices ($D_0, D_1, \dots, D_{N-1}$).
- **Per-Object Start Drive**: Each object starts on a drive chosen from a CRC32 of its URI, so objects that don't fill a whole stripe still spread evenly, and objects smaller than one chunk use every drive across the pool. The choice is stable across restarts. Each chunk records its own drive in the layout, so objects stored before this rule stay readable and keep their placement.
- **Positional Direct Writes**: Writes blocks directly using `preadv`/`pwritev` or positional file handles with a 4096-byte hardware offset safety margin (`device_start_offset_bytes`).

---

### 3.4. Zero-Copy Data Plane & Dual-Handle Fallback

The Python Data Plane (`client-py/hypercache/datapath.py`) implements zero-copy DMA transfers while maintaining 100% standard POSIX compatibility.

#### Dual-Handle File Descriptor Architecture:
1. **Direct DMA Handle (`fd_direct` with `O_DIRECT`)**:
   - Opens block device or filesystem arena with `os.O_DIRECT`.
   - Requires page/sector alignment (512 or 4096 bytes) for both the physical disk offset and user memory address.
   - Reads chunks in parallel threads with `os.preadv`. Where the destination buffer and the device offset share the same alignment (reads of 1 MiB and more get a page-aligned `mmap` buffer), the block-aligned part of each chunk is read straight into the destination, with the GIL released. Only an unaligned head or tail, or a whole read whose alignments don't match, goes through a per-thread aligned bounce buffer and is then copied. `get_stats()` reports the split (`direct_bytes_in_place`, `direct_bytes_bounced`).
2. **Buffered Handle (`fd_buffered` with `O_RDONLY`)**:
   - Used when O_DIRECT isn't available (for example on tmpfs) or a direct read fails, so the caller never sees `EINVAL (Errno 22)`.

---

### 3.5. Asynchronous Write-Back Caching & Egress Engine

In distributed training workflows, waiting for multi-gigabyte checkpoints to upload synchronously over the network stalls GPU compute clusters. HyperCache implements a high-throughput **Asynchronous Write-Back Engine**:

```
+===================================================================================+
|                          PYTORCH TRAINING PROCESS (RANK 0)                        |
|                                                                                   |
|  torch.save(model.state_dict(), "hypercache://checkpoints/epoch_1.pt")             |
+─────────────────────────────────────────┬─────────────────────────────────────────+
                                          │
                               1. Stage & │ 2. Direct Block Write
                                  Layout  │    (Direct NVMe @ 712+ MB/s)
                                          ▼                ▼
┌──────────────────────────────────────────────┐        ┌─────────────────────┐
│          HYPERCACHE WORKER DAEMON            │        │ STRIPED NVMe POOL   │
│  - StageWrite / Allocate Layout              │───┬───►│ /dev/nvme1n1        │
│  - CommitWrite / Status: COMMITTED           │   │    │ /dev/nvme2n1        │
│  - Immediate Return (GPUs unblocked in 350ms)│   │    └──────────┬──────────┘
└──────────────────────┬───────────────────────┘   │               │
                       │                           │               │ 3. Background Flush
                       │ Tokio Async Task Spawns   │               │    (Direct Hardware Read)
                       ▼                           ▼               ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                     BACKGROUND EGRESS WORKER POOL                           │
│  - Reads striped chunks directly from /dev/nvme1n1, /dev/nvme2n1            │
│  - Streams payload to Authoritative S3 (PutObject) or NFS (/mnt/nfs)        │
│  - Updates metadata sync status to SYNCED_BACKEND                           │
└──────────────────────────────────────┬──────────────────────────────────────┘
                                       │
                                       ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                  AUTHORITATIVE STORAGE (S3 / NFS / POSIX)                   │
└─────────────────────────────────────────────────────────────────────────────┘
```

1. **Stage & Direct Write**: The PyTorch client queries the local daemon (`StageWrite`) to obtain striped NVMe chunk allocations. The `DirectBlockWriter` writes chunks directly to raw disk sectors using positional `os.pwrite`.
2. **Instant GPU Unblock (`CommitWrite`)**: Once local NVMe striping completes, the client issues `CommitWrite`. HyperCache updates the Moka metadata manifest and immediately unblocks the PyTorch training loop (~350 ms for 250 MB).
3. **Non-Blocking Background Egress**: The daemon spawns an asynchronous Tokio task that reads the chunks directly from physical disks and streams them to authoritative S3 or NFS storage without consuming GPU cycles.

---

### 3.6. Central Controller Modular Dataset Sharding

For multi-node distributed training (PyTorch DDP, DeepSpeed, Megatron), dataset tokens are pre-sharded into independent chunks ($S_0, S_1, \dots, S_{K-1}$). The Central Controller coordinates targeted shard distribution across active cluster nodes:

$$\text{Target Node Index} = i \pmod N \quad \text{where } N = |\text{Active Nodes}|$$

```
+===================================================================================+
|                              CENTRAL CONTROLLER                                   |
|   ./hypercache-admin preload-batch --prefix "s3://tokens/shard_" --sharded        |
+─────────────────────────────────────────┬─────────────────────────────────────────+
                                          │
               ┌──────────────────────────┴──────────────────────────┐
               │ Modulo 0: Shards 0, 2, 4...                         │ Modulo 1: Shards 1, 3, 5...
               ▼                                                     ▼
+=============================+                       +=============================+
|     GPU WORKER NODE 01      |                       |     GPU WORKER NODE 02      |
|                             |                       |                             |
|  - Preloads Shards 0, 2, 4  |                       |  - Preloads Shards 1, 3, 5  |
|  - Striped to Local NVMe    |                       |  - Striped to Local NVMe    |
|  - DataLoader: 2.76+ GB/s   |                       |  - DataLoader: 2.76+ GB/s   |
+=============================+                       +=============================+
```

- Each node exclusively preloads and caches its assigned dataset partition, maximizing aggregate cluster cache capacity.
- Node DataLoader workers stream tokens from local NVMe cache at **2.76+ GB/s** with zero inter-node network interference.

---

## 4. Flash Parallelism & NVMe Queue Depth Mechanics

A common misconception in storage systems is that attaching a PCIe Gen 4 or Gen 5 SSD will automatically yield 7 GB/s or 14 GB/s throughput for single-threaded applications.

### The Physics of NVMe SSDs:
An enterprise NVMe SSD is an internally distributed array of **8 to 16 parallel NAND flash channels**, each controlling multiple dies.

```
                           Host PCIe Gen 5 Bus (x4 Lanes: ~14.0 GB/s)
                                              │
                                  ┌───────────▼───────────┐
                                  │ NVMe Flash Controller │
                                  │  (64k Command Queues) │
                                  └──┬───┬───┬───┬───┬───┬┘
                                     │   │   │   │   │   │
        Flash Channel 0 ─────────────┘   │   │   │   │   └──────────── Flash Channel 15
                        ▼                ▼   ▼   ▼   ▼                ▼
                  [NAND Die 0]     [NAND Die 1] ... [NAND Die 15]
```

- **Queue Depth = 1 (Synchronous Read)**: The SSD controller waits for a single 4KB/64KB transaction to complete across 1 flash channel. The other 15 channels remain idle, capping read bandwidth at **~500–700 MB/s**.
- **Queue Depth $\ge 16\text{--}32$ (Parallel DMA)**: HyperCache dynamically spawns a worker thread pool sized to the host CPU cores:
  $$\text{Workers} = \min(64, \max(16, \text{CPU Cores} \times 4))$$
  By dispatching parallel chunk DMA requests simultaneously across all available flash channels and all striped drives, HyperCache fully saturates the PCIe bus width.

---

## 5. Theoretical Hardware Throughput & Linear Scaling Profile

By shifting I/O from remote network links to local PCIe NVMe lanes and DDR5/CXL host memory channels, HyperCache scales linearly with attached hardware:

### 5.1. Multi-Tier Hardware Bandwidth Comparison

| Storage Tier / Data Path | Per-Device / Per-Link Limit | Multi-Drive / Multi-Channel Node Throughput | Metadata / TTFB Latency |
| :--- | :--- | :--- | :--- |
| **Shared Storage over 200GbE / 400GbE+ (Concurrent Multi-Node Load)** | 25 – 50+ GB/s wire limit (shared across nodes) | **~1.5 – 4.0 GB/s per node** (under cluster load) | 35 – 130 ms |
| **Tier 2: PCIe Gen 4 NVMe Pool (`O_DIRECT` / GDS)** | **~7.0 GB/s per NVMe SSD** | **~28 GB/s** (4x NVMe) / **~56 GB/s** (8x NVMe) | **< 1 ms** |
| **Tier 2: PCIe Gen 5 NVMe Pool (`O_DIRECT` / GDS)** | **~14.0 GB/s per NVMe SSD** | **~56 GB/s** (4x NVMe) / **~112 GB/s** (8x NVMe) | **< 1 ms** |
| **Tier 1: Host RAM / POSIX SHM (DDR5 / CXL)** | **50 – 100+ GB/s per stream** | **300 – 460+ GB/s** (8–12 channel DDR5 bus) | **< 10 µs** |

### 5.2. Multi-Drive Linear Striping Scaling
Because HyperCache stripes 4 MiB chunks in round-robin fashion across all discovered NVMe drives ($D_0, D_1, \dots, D_{N-1}$) with zero filesystem journal locks or inode contention, aggregate node read throughput scales linearly ($N \times \text{Per-Drive Bandwidth}$) up to the host PCIe root complex limit.

### 5.3. Bit-Level Integrity & SHA-256 Parity
Every benchmark and verification run (`./hypercache bench`) computes end-to-end SHA-256 checksums across all reconstructed 4 MiB striped chunks to verify 100% bit-for-bit parity across drive boundaries.

---

## 6. Observability, Multi-Node Metrics & ROI Telemetry

HyperCache embeds an asynchronous Prometheus metrics exporter listening on port **`9110`** (`http://<node-ip>:9110/metrics`), explicitly selected to avoid port collisions with Linux `node_exporter` (`:9100`) and NVIDIA `dcgm-exporter` (`:9400`).

### 6.1. Prometheus Metrics Reference

```promql
# ----------------------------------------------------------------------
# 1. Real-Time Hardware Performance
# ----------------------------------------------------------------------
hypercache_bandwidth_mbps               # Instantaneous direct DMA read rate in MB/s
hypercache_local_metadata_latency_us    # In-memory Moka metadata latency in microseconds (< 100 µs)
hypercache_remote_metadata_latency_us   # Remote S3 TLS/HTTP metadata latency in microseconds (~37 ms)
hypercache_local_ttfb_us                # Time-to-first-byte from local SSD (~2.0 ms)
hypercache_hit_ratio_percent            # Percentage of requests served from local cache
# bandwidth, remote latency, TTFB and GPU idle time saved (below) are reported by `hypercache bench`,
# or by a client that calls record_telemetry(); normal reads do not update them. Use
# hypercache_locate_duration_seconds below.

# ----------------------------------------------------------------------
# 2. Cost Savings & Cloud ROI
# ----------------------------------------------------------------------
hypercache_s3_egress_bytes_saved_total  # Cumulative network egress bytes avoided
hypercache_estimated_cost_savings_dollars # Dollar ROI computed at standard cloud egress rates ($0.09/GB)
hypercache_gpu_idle_time_saved_seconds  # Total GPU compute seconds saved from waiting for network downloads

# ----------------------------------------------------------------------
# 3. Storage Pool & Moka Cache Lifecycle
# ----------------------------------------------------------------------
hypercache_storage_capacity_bytes       # Total discovered physical storage pool capacity
hypercache_storage_used_bytes           # Cached checkpoint footprint on disk
hypercache_storage_utilization_percent  # Storage capacity utilization gauge (0 - 100%)
hypercache_active_devices_count         # Number of active striped block devices in pool
hypercache_cached_objects_count         # Active models maintained in Moka metadata
hypercache_evictions_total              # Count of objects reclaimed by W-TinyLFU eviction

# ----------------------------------------------------------------------
# 4. Lookups and Hits by Tier
# ----------------------------------------------------------------------
hypercache_locate_duration_seconds      # Histogram of locate time, label result: hit, miss, ingest
                                        # (a miss the daemon fetched before answering)
hypercache_cache_hits_by_tier_total     # Hits by the tier the object is on, label tier: ram, nvme, mixed

# ----------------------------------------------------------------------
# 5. Drive Wear: What HyperCache Writes and Whether It Was Worth It
# ----------------------------------------------------------------------
hypercache_bytes_written_total          # Bytes written to the cache, labels tier (nvme, ram),
                                        # device (the drive, partition or arena file; "shm" for all
                                        # RAM chunks), disk (the NVMe drive under it, "" if unknown)
                                        # and source: ingest, checkpoint, kv_cache or replica.
                                        # Checkpoint and kv_cache writes count when they commit.
hypercache_removed_objects_total        # Objects that left the cache, and their bytes, by reason:
hypercache_removed_bytes_total          #   capacity (metadata cache full), space (drive space
                                        #   reclaimed), explicit (evict), replaced (overwritten),
                                        #   expired (staged write never committed); source as above
                                        #   (staged for an uncommitted write); and read_after_write:
                                        #   yes, no, or unknown (restored after a restart)

# ----------------------------------------------------------------------
# 6. Drive Health (NVMe SMART, polled every smart_poll_secs; labels disk and model)
# ----------------------------------------------------------------------
hypercache_drive_health_up              # 1 if the last SMART read worked (needs root or CAP_SYS_ADMIN)
hypercache_drive_capacity_bytes         # Drive size
hypercache_drive_data_written_bytes_total # Host writes the drive has counted over its life (all writers)
hypercache_drive_data_read_bytes_total  # Host reads the drive has counted over its life
hypercache_drive_percentage_used        # Rated endurance used, the drive's own estimate (can pass 100)
hypercache_drive_available_spare_percent / _threshold_percent
hypercache_drive_critical_warning       # NVMe critical warning bits, 0 when healthy
hypercache_drive_temperature_celsius
hypercache_drive_media_errors_total
hypercache_drive_unsafe_shutdowns_total
hypercache_drive_power_on_hours

# ----------------------------------------------------------------------
# 7. Drive I/O (the kernel's per-disk counters, read at each scrape; label disk)
# ----------------------------------------------------------------------
# Every process using the drive counts, including clients reading it directly, which the daemon
# never sees. rate() of the _seconds_total series gives latency (divide by the I/O rate),
# utilization (busy) and average queue depth (queue).
hypercache_drive_io_reads_total / _writes_total
hypercache_drive_io_read_bytes_total / _write_bytes_total / _discard_bytes_total
hypercache_drive_io_read_time_seconds_total / _write_time_seconds_total
hypercache_drive_io_busy_seconds_total
hypercache_drive_io_queue_seconds_total
hypercache_drive_io_in_flight

# ----------------------------------------------------------------------
# 8. Write-Back to the Backend
# ----------------------------------------------------------------------
hypercache_cached_objects_by_state      # Objects and bytes in the cache by state: clean (ingested),
hypercache_cached_bytes_by_state        #   staged, committed (upload queued), syncing_backend,
                                        #   synced_backend, sync_failed, replica_committed, local_only
hypercache_pending_upload_objects       # Written to the cache, not yet in the backend (committed,
hypercache_pending_upload_bytes         #   syncing or failed); these can't be evicted
hypercache_pending_upload_oldest_seconds # Age of the oldest of them (0 when none)
hypercache_backend_uploads_total        # Uploads by backend (s3, nfs) and result (ok, failed),
hypercache_backend_upload_bytes_total   #   retries included
hypercache_backend_upload_duration_seconds # Histogram of successful uploads, by backend

# ----------------------------------------------------------------------
# 9. Space and Reclaim (label device; tier nvme, or ram for device="shm")
# ----------------------------------------------------------------------
hypercache_device_capacity_bytes
hypercache_device_free_bytes            # Allocatable now
hypercache_device_reclaiming_bytes      # Freed, still in the reclaim grace period
hypercache_device_reserve_bytes         # Kept free ahead of need (reclaim_reserve_percent)
hypercache_pinned_objects / hypercache_pinned_bytes
hypercache_allocation_waits_total       # Writes that waited for freed space, and for how long
hypercache_allocation_wait_seconds_total
hypercache_allocation_failures_total    # Writes that failed for lack of space

# ----------------------------------------------------------------------
# 10. Build
# ----------------------------------------------------------------------
hypercache_build_info{version}          # Always 1
hypercache_start_time_seconds           # When the daemon started (Unix time)
```

**Alert rules.** `configs/grafana/provisioning/alerting/hypercache_alerts.yaml` ships ten Grafana
alert rules, loaded with the dashboard: daemon down, a failed checkpoint upload, writes waiting over
30 minutes for the backend, writes failing for lack of space, and, for each NVMe drive, a critical
warning, spare at its threshold, new media errors, over 70 C, past 90% of rated life, and SMART not
readable. They appear in Grafana under Alerting. To be notified, add a contact point and set it on
the default notification policy.

The wear series answer two questions. **Is caching wearing the drives for nothing?** The share of
bytes evicted for capacity or space with `read_after_write="no"` is data written to NAND and never
read back: a large share means RAM-first admission (write to RAM, promote to NVMe only on a second
access) would save those writes. **How fast are the drives wearing?** Drive writes per day is
`increase(hypercache_drive_data_written_bytes_total[1d]) / hypercache_drive_capacity_bytes`, to set
against the drive's rated DWPD. Dividing the drive's counted writes by HyperCache's
`bytes_written_total{tier="nvme"}` for the same disk shows how much else writes to it. Drive serial
numbers are not exported. The Grafana dashboard has a row for each of these.

### 6.2. Multi-Node GPU Cluster Scraping Architecture

In multi-node production clusters (Kubernetes, Slurm, or Ray), a single central Prometheus server scrapes all GPU nodes simultaneously:

```yaml
# Central Prometheus prometheus.yml
scrape_configs:
  - job_name: 'hypercache-cluster'
    scrape_interval: 1s
    static_configs:
      - targets:
          - '10.0.1.10:9110'   # GPU Node 01
          - '10.0.1.11:9110'   # GPU Node 02
          - '10.0.1.12:9110'   # GPU Node 03
          - '10.0.1.13:9110'   # GPU Node 04
        labels:
          cluster: 'h100-nvlink-pool'
```

---

## 7. Python AI Workload Integration Guide

HyperCache hooks directly into standard deep learning frameworks using the standard `fsspec` filesystem registry.

### 7.1. PyTorch Checkpoint Loading
```python
import torch
import hypercache  # Automatically registers hypercache:// protocol

# PyTorch loads weights directly from striped NVMe storage into VRAM/RAM
weights = torch.load("hypercache://models/llama-3-70b/weights.pt", map_location="cuda:0")
```

### 7.2. Hugging Face & Safetensors Loading
```python
import safetensors.torch
from hypercache.fsspec_fs import register_hypercache_fsspec

register_hypercache_fsspec()

# Open tensor checkpoint directly via Direct Block DMA
with open("hypercache://models/mistral-7b/model.safetensors", "rb") as f:
    tensors = safetensors.torch.load(f.read())
```

### 7.3. Asynchronous Write-Back Checkpointing (`torch.save`)
```python
import fsspec
import torch
import hypercache

# PyTorch saves state dict directly to striped NVMe tier with async S3 write-back
checkpoint_uri = "hypercache://s3/my-bucket/checkpoints/epoch_1.pt"

with fsspec.open(checkpoint_uri, "wb") as f:
    torch.save(model.state_dict(), f)

print("Checkpoint saved to NVMe cache. GPUs resume training immediately!")
```

### 7.4. Multi-Node Dataset Sharding & DataLoader
```python
import fsspec
import torch
from torch.utils.data import DataLoader, Dataset
import hypercache

class ShardedTokenDataset(Dataset):
    def __init__(self, shard_uris):
        self.shard_uris = shard_uris

    def __getitem__(self, idx):
        with fsspec.open(self.shard_uris[idx], "rb") as f:
            return f.read()

# Stream partitioned dataset shards at line rate
dataset = ShardedTokenDataset(["hypercache://datasets/tokens/shard_000.bin", ...])
loader = DataLoader(dataset, batch_size=16, num_workers=4)
```

### 7.5. LMCache KV-Cache Connector

`lmcache-connector/` is an L2 connector for LMCache's multiprocess mode, written in Rust and loaded through LMCache's `native_plugin` type. It's a separate package from the Python client.

- **Control path:** each worker thread keeps a connection to the daemon's socket for `locate`, `stage_write` and `commit_write`. Commits are `LOCAL_ONLY`, so KV data is never flushed to a backend and stays evictable. A commit names the `generation` its `stage_write` returned, and the daemon refuses it unless the object is still `STAGED` at that generation, so a writer can only publish its own layout. The reply must confirm `LOCAL_ONLY`, and local-only support is checked again on every new connection.
- **Manifest:** local-only entries are saved in a separate `local_only_entries` map, which older daemons ignore, so a rollback keeps every other object.
- **No flush for local-only commits:** while the daemon runs, a marker file next to the manifest (`*.local-only-unflushed`) says that local-only data may not have reached stable storage, and local-only commits skip the device flush. A clean shutdown stops skipping, flushes every device, writes the manifest and only then removes the marker. A daemon that finds the marker at startup did not stop cleanly and drops every local-only entry, returning its space. Other commits flush as before, and concurrent flushes on a device are shared (`ingestion/flush_gate.rs`).
- **Data path:** workers read and write chunks directly on the devices the layout names, with `O_DIRECT` into LMCache's page-aligned L1 buffers, and verify a CRC32 per chunk on load.
- **Failure rule:** any doubt is a miss. A block that fails its checksum is evicted. If the daemon restarts, workers reconnect, and a request the daemon may have received is never resent.
- **Concurrency:** a worker handles one object at a time and reads or writes its chunks in order, so `num_workers` sets how many objects are in flight. Enterprise drives are fastest with many (32); DRAM-less drives with about 4, because many concurrent objects make their writes interleave on flash and their reads random.

See [`lmcache-connector/README.md`](lmcache-connector/README.md).

---

## 8. CLI Command Reference & Operator Guide

| Command | Subcommand / Flags | Description |
| :--- | :--- | :--- |
| `hypercache start` | `-c <path> [--metrics]` | Starts the daemon, Moka cache, UDS listener, and optional Prometheus exporter. |
| `hypercache bench` | `--size-mb 5000 --iterations 3` | Runs local 32-worker parallel DMA benchmark and verifies SHA-256 parity. |
| `hypercache bench` | `--s3-endpoint <url> --bucket <name>` | Executes live over-the-wire S3 download and prints side-by-side comparison. |
| `hypercache inspect` | `-c <path>` | Scans host block devices, safety exclusions, and aggregate pool size. |
| `hypercache status` | | Queries running daemon for active drives, memory hit ratio, and health. |

---

## 9. Conclusion & Future Roadmap

HyperCache eliminates the primary I/O bottleneck in modern GPU computing by transforming host-attached NVMe arrays into a high-speed, zero-copy, transparent cache tier for authoritative object stores.

### Planned Enhancements:
1. **Direct Kernel `io_uring` Ingestion Engine**: Replacing standard async network fetchers with fixed registered buffer `io_uring` SQEs for multi-threaded NVMe writes.
2. **Distributed Peer-to-Peer NVMe-oF (NVMe over Fabrics)**: Enabling cross-node RDMA chunk sharing over 400 Gbps InfiniBand/RoCE without querying remote S3.
3. **Dynamic NUMA Node Pinning**: Automatically binding DMA worker threads and Direct I/O buffers to the exact NUMA node and PCIe root complex controlling the target NVMe drive.
