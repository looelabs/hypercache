# HyperCache Python Client & Data Plane (`client-py`)

The `hypercache` Python package integrates transparently into AI training and inference pipelines (PyTorch, Hugging Face, Safetensors) to provide **zero-copy Direct Block DMA / GPUDirect Storage (GDS)** checkpoint loading.

---

## Key Features

- **Transparent `hypercache://` Protocol**: Seamless `fsspec` filesystem implementation.
- **Dual Direct / Buffered Handles**: Uses `O_DIRECT` with sector/page-aligned DMA buffers for maximum hardware read throughput (up to **~7 GB/s** per PCIe Gen 4 NVMe and **~14 GB/s** per PCIe Gen 5 NVMe), with automatic transparent fallback for arbitrary unaligned byte slices.
- **Sub-Millisecond Metadata**: Resolves physical drive offsets from the local HyperCache control plane daemon in **< 1 ms** over Unix Domain Sockets.
- **Zero-Copy GPU Direct**: Direct DMA transfers bypassing host CPU and Linux page cache.

---

## Installation

```bash
# Install from PyPI (imports as `import hypercache`)
pip install hypercache-io

# Or install in editable mode from the repository
cd client-py
pip install -e .

# Optional GPU Direct Storage acceleration dependencies
pip install "hypercache-io[gpu]" --extra-index-url https://pypi.nvidia.com
```

---

## Usage Examples

### 1. Reading with fsspec (PyTorch, Safetensors)

Importing `hypercache.fsspec_fs` registers the `hypercache://` protocol with fsspec (installing the package also registers it, through an entry point).

```python
import fsspec
import safetensors.torch
import hypercache.fsspec_fs  # noqa: F401  registers hypercache://

# The first read fetches the object from the backend into the cache; later reads come from NVMe or RAM
with fsspec.open("hypercache://models/llama-3/weights.safetensors", "rb") as f:
    tensors = safetensors.torch.load(f.read())
```

### 2. Writing checkpoints

Opening a `hypercache://` path for writing stages the data on NVMe in 4 MiB chunks, so host memory use stays small for large checkpoints. Closing the file commits it, and the daemon then copies it to the backend in the background (write-back).

```python
import fsspec
import torch
import hypercache.fsspec_fs  # noqa: F401

with fsspec.open("hypercache://checkpoints/run-7/step-1000.pt", "wb") as f:
    torch.save(model.state_dict(), f)

# Options go through fs.open: stage in RAM, and wait until the backend has the copy before close() returns
fs = fsspec.filesystem("hypercache")
with fs.open("hypercache://checkpoints/run-7/step-1000.pt", "wb", tier="ram", write_through=True) as f:
    torch.save(model.state_dict(), f)
```

A write that doesn't finish is never committed, so the backend keeps the previous copy:
- If the `with` block exits with an exception (for example `torch.save` fails part way), the staged data is discarded. This works with `fsspec.open()` and `fs.open()`, and for `close()` in a `finally` block. A file opened inside an `except` block (an emergency save after a failed step) still commits, unless a new exception is raised while it is open.
- A file that is garbage-collected without `close()` is discarded the same way, with a warning in the log.
- `f.abort()` discards a write explicitly.
- If the commit fails, `close()` raises `IOError`: the object was not saved.

The daemon also removes a staged write that is never committed, after `staged_write_timeout_secs` (default 30 minutes) or when it restarts. Until it is committed, `locate` reports the object as a miss with `sync_status` `"STAGED"`, so a reader never sees a half-written checkpoint.

### 3. Direct Python Client API
```python
from hypercache.client import HyperCacheClient
from hypercache.datapath import get_data_reader

# Connect to local Control Plane Daemon (auto-resolves /run/hypercache/hypercache.sock)
client = HyperCacheClient()

# Check daemon health & discovered drives
devices = client.get_devices()
print(f"Discovered {len(devices)} active striped devices.")

# Locate an object, fetching it into the cache if it isn't there yet
layout = client.locate("hypercache://models/llama-3/weights.safetensors", auto_ingest=True)
if layout.is_hit:
    reader = get_data_reader()
    data = reader.read_range(layout.chunk_layout, 0, layout.object_size)
    print(f"Read {len(data) / (1024 * 1024):.2f} MiB")
```

---

## LMCache

The LMCache integration isn't part of this package. It's a separate Rust connector, covered in [`lmcache-connector/README.md`](../lmcache-connector/README.md). For code that manages its own KV blocks, use `HyperCacheKVStore` from this package.

---

## Running Unit Tests

```bash
pytest tests/
```
