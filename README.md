<div align="center">

<img src="https://labs.anaskhan.me/ipmapper/icon.svg" alt="IPMapper logo" width="84" height="84" />

# IPMapper

**Sub-microsecond offline IPv4 and IPv6 geolocation built directly from the five Regional Internet Registries.**

[![License: MIT](https://img.shields.io/badge/License-MIT-0f172a.svg)](https://opensource.org/licenses/MIT)
[![Python 3.11+](https://img.shields.io/badge/python-3.11+-3b82f6.svg)](https://www.python.org/downloads/)
[![PyPI](https://img.shields.io/pypi/v/ipmapper?color=10b981)](https://pypi.org/project/ipmapper/)
[![Downloads](https://img.shields.io/pepy/dt/ipmapper?label=Downloads&color=f59e0b)](https://pepy.tech/project/ipmapper)
[![Rust Port](https://img.shields.io/badge/Rust%20port-ipmapper--rs-ef4444.svg)](https://github.com/anxkhn/ipmapper-rs)

[Live RIR Map &amp; Docs](https://labs.anaskhan.me/ipmapper/) &middot; [Edge Lookup API](https://labs.anaskhan.me/ipmapper/api/lookup?ip=8.8.8.8) &middot; [Rust Port (`ipmapper-rs`)](https://github.com/anxkhn/ipmapper-rs)

<br />

<a href="https://labs.anaskhan.me/ipmapper/">
  <img src="https://labs.anaskhan.me/ipmapper/preview.png" alt="IPMapper interactive Regional Internet Registry map" width="100%" />
</a>

</div>

---

> [!NOTE]
> **Air-gapped ready out of the box.** Every `ipmapper` v2.0.0 wheel bundles a CRC32-verified 515 KB binary snapshot (`prefixes.bin.gz`) covering all 5 RIRs (`151,547` IPv4 runs and `137,587` IPv6 runs). Lookups work immediately after `pip install` with zero outbound network calls.

## Performance

v2.0.0 replaces the recursive Python radix tree with sweep-line-flattened disjoint sorted interval arrays (`array('I')` for IPv4, `array('Q')` for IPv6 upper 64 bits), a `socket.inet_pton` parser, and C-speed `bisect_right`. Need even higher throughput? The drop-in Rust port [`ipmapper-rs`](https://github.com/anxkhn/ipmapper-rs) shares the exact same `IPMP` v1 binary snapshot format.

| Metric | Python (`ipmapper` v2.0) | Rust (`ipmapper-rs` v2.0) |
| --- | --- | --- |
| Bundled offline snapshot (`prefixes.bin.gz`) | 515 KB | 515 KB (embedded in binary) |
| Cold load time | 4.17 ms | 3.3 ms |
| Runtime index RAM | 2.04 MB | 1.92 MB |
| Lookup throughput | 2.2M lookups/sec (0.45 us) | 70-83M IPv4 / 95M IPv6 / 9.2M full |
| Longest-prefix match parity | Exact (verified vs `RadixNode`) | Byte-identical (0 mismatches / 84,012 tests) |

## Architecture

```mermaid
flowchart LR
  RIR["5 Public RIRs\nAPNIC · ARIN · RIPE · LACNIC · AFRINIC"] --> Fetch["Parallel Fetcher\nper-thread sessions + mirrors"]
  Fetch --> Parse["RIR Parser & Dedup\nexact CIDR summarization"]
  Parse --> Flatten["Sweep-Line Flattener\ndisjoint sorted u32 / u64 intervals"]
  Flatten --> Snap["prefixes.bin.gz\n515 KB · IPMP v1 · CRC32"]
  Snap --> Py["Python API / CLI\nbisect_right · 2.2M/s"]
  Snap --> Srv["ipmapper serve\ninternal HTTP microservice"]
  Snap --> Bundle["export / import-bundle\nverified air-gapped ZIP"]
```

## Installation

```bash
# Core package (includes 515 KB bundled RIR snapshot; works offline immediately)
pip install ipmapper

# Full install (adds optional MaxMind MMDB binary export via mmdb_writer + netaddr)
pip install "ipmapper[full]"
```

> [!TIP]
> **Air-gapped environments:** On a connected host, run `pip download "ipmapper[full]" -d wheels/`. Transfer `wheels/` to the offline machine and install with `pip install --no-index --find-links wheels/ "ipmapper[full]"`.

## Quick start

### Python library

```python
import ipmapper

# Works immediately offline using the bundled snapshot (or ~/.ipmapper if updated)
result = ipmapper.lookup("8.8.8.8")
# {
#   "ip": "8.8.8.8",
#   "country_code": "US",
#   "country_name": "United States of America",
#   "currency": "USD",
# }

ipmapper.get_country_name("8.8.8.8")       # "United States of America"
ipmapper.get_country_code("8.8.8.8")       # "US"
ipmapper.get_country_currency("8.8.8.8")   # "USD"

# IPv6 and IPv4-mapped IPv6
ipmapper.lookup("2001:4860:4860::8888")
ipmapper.lookup("::ffff:8.8.8.8")

# Batch lookups
engine = ipmapper.IPLookup()
results = engine.lookup_batch(["8.8.8.8", "1.1.1.1", "185.199.108.153"])
```

### CLI

```bash
# Look up IPv4 and IPv6 addresses
ipmapper lookup 8.8.8.8 1.1.1.1 2001:4860:4860::8888 --country-name --currency
ipmapper lookup 8.8.8.8 --country-name --currency --format json
ipmapper lookup 8.8.8.8 --country-name --currency --format csv

# Single-field shortcuts
ipmapper country 8.8.8.8
ipmapper country_code 8.8.8.8
ipmapper currency 8.8.8.8

# Refresh local dataset from all 5 RIRs
ipmapper update
ipmapper update --mmdb   # requires pip install "ipmapper[full]"

# Inspect active dataset source and files
ipmapper status
```

### Internal HTTP microservice (`ipmapper serve`)

Run IPMapper as a zero-dependency internal JSON service behind nginx, Envoy, or internal routing infrastructure:

```bash
ipmapper serve --host 127.0.0.1 --port 8080 --workers 16
```

| Endpoint | Description |
| --- | --- |
| `GET /lookup/<ip>` | Single literal IPv4 or IPv6 lookup (`400` on invalid input) |
| `GET /lookup?ip=<ip>` | Query-string form of single lookup |
| `POST /batch` | JSON `{"ips": [...]}` (max 1,000 IPs, 64 KiB body cap) |
| `GET /health` | Readiness, version, and active dataset source |
| `GET /stats` | Uptime, interval counts, and aggregate request counters |

> [!IMPORTANT]
> `ipmapper serve` binds loopback (`127.0.0.1`) by default with a bounded connection queue, 5s socket timeouts, strict `Content-Length` validation, and `X-Content-Type-Options: nosniff`. Place TLS, auth, and rate limiting at your reverse proxy.

### Offline bundle refresh

```bash
# Connected host:
ipmapper update
ipmapper export-bundle rir-snapshot.zip

# Air-gapped host:
ipmapper import-bundle rir-snapshot.zip
```

<details>
<summary>Dataset precedence and security guarantees</summary>

1. **Explicit `data_dir`**: If passed, must contain a valid snapshot or CSV pair; never silently falls back.
2. **User dataset (`~/.ipmapper/processed/`)**: Populated by `ipmapper update` or `ipmapper import-bundle`.
3. **Bundled snapshot (`ipmapper.data/prefixes.bin.gz`)**: Shipped inside the wheel for zero-config air-gapped use.

Security guarantees:
- `update` requires all 5 RIRs to succeed before replacing an existing dataset.
- `import-bundle` enforces an exact ZIP member allowlist, rejects symlinks/encrypted entries/unmanifested files, caps both ZIP and gzip decompression sizes, verifies SHA256 + CRC32 checksums, and removes superseded stale files on activation.

</details>

<details>
<summary>Development, testing, and credits</summary>

```bash
uv venv && uv pip install -e ".[full,dev]"
uv run ruff check src tests
uv run pytest -v
```

- **IP allocation data:** Public delegated extended files published by APNIC, ARIN, RIPE NCC, LACNIC, and AFRINIC.
- **Python dependencies:** `requests`, `click`, `tqdm` (core); optional `mmdb_writer` and `netaddr` (`[mmdb]` / `[full]`).
- **Web companion:** Leaflet, Inter, JetBrains Mono, and Cloudflare Pages Functions at [labs.anaskhan.me/ipmapper](https://labs.anaskhan.me/ipmapper/).

</details>

## License

MIT License. See [LICENSE](LICENSE). IP allocation data inherits the public terms of the respective Regional Internet Registries.
