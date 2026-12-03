# IPMapper

Fast offline IP-to-country and currency lookup in Python built on official Regional Internet Registry (RIR) delegated files, shipping with a 515 KB bundled offline snapshot for air-gapped environments and a built-in HTTP microservice for internal routing.

- **Live RIR map, lookup demo, and docs:** [https://labs.anaskhan.me/ipmapper](https://labs.anaskhan.me/ipmapper)
- **Rust port (`ipmapper-rs`):** [https://github.com/anxkhn/ipmapper-rs](https://github.com/anxkhn/ipmapper-rs)

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Python 3.11+](https://img.shields.io/badge/python-3.11+-blue.svg)](https://www.python.org/downloads/)
[![PyPI](https://img.shields.io/pypi/v/ipmapper)](https://pypi.org/project/ipmapper/)
[![Downloads](https://img.shields.io/pepy/dt/ipmapper?label=Downloads)](https://pepy.tech/project/ipmapper)

## Measured performance (v2.0.0)

v2.0 replaces the recursive Python radix tree with flattened, disjoint sorted interval arrays (`array('I')` for IPv4, `array('Q')` for IPv6 upper 64 bits) backed by a CRC32-verified binary snapshot (`prefixes.bin.gz`) and a `socket.inet_pton` + C-speed `bisect_right` hot path:

| Metric | Value (full global 5-RIR dataset) |
| --- | --- |
| Bundled offline snapshot (`prefixes.bin.gz`) | 515 KB (151,547 IPv4 runs + 137,587 IPv6 runs) |
| Cold load time from bundled snapshot | ~4.2 ms |
| Runtime index RAM | ~2.0 MB |
| Lookup throughput (`lookup_ip`) | ~2.2M lookups/sec (~0.45 us/lookup) |

Longest-prefix matching for nested or overlapping allocations is preserved identically via build-time sweep-line flattening and verified by differential tests against the binary trie.

## Installation

```bash
# Core package (includes the 515 KB bundled RIR snapshot; works offline immediately)
pip install ipmapper

# Full install (adds optional MMDB binary export support via mmdb_writer + netaddr)
pip install "ipmapper[full]"
```

### Air-gapped installation

On a connected machine, download the wheelhouse:

```bash
pip download "ipmapper[full]" -d wheels/
```

Transfer `wheels/` to the air-gapped machine and install with zero network access:

```bash
pip install --no-index --find-links wheels/ "ipmapper[full]"
```

Because `ipmapper` ships with an up-to-date `prefixes.bin.gz` snapshot inside the wheel, lookups work immediately with no `ipmapper update` required.

## Dataset precedence

When `IPLookup()` loads data:
1. Explicit `data_dir` (if passed, must be valid; never silently falls back).
2. User-updated dataset at `~/.ipmapper/processed/` (created by `ipmapper update` or `ipmapper import-bundle`).
3. Bundled offline snapshot shipped inside `ipmapper.data`.

## Quick start

### Python API

```python
import ipmapper

# Works offline immediately using the bundled snapshot (or ~/.ipmapper if updated)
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

### CLI usage

```bash
# Look up IPs immediately (no update needed unless you want fresh RIR files)
ipmapper lookup 8.8.8.8 1.1.1.1 2001:4860:4860::8888 --country-name --currency
ipmapper lookup 8.8.8.8 --country-name --currency --format json
ipmapper lookup 8.8.8.8 --country-name --currency --format csv

# Single-field shortcuts
ipmapper country 8.8.8.8
ipmapper country_code 8.8.8.8
ipmapper currency 8.8.8.8

# Refresh local dataset from all 5 RIRs (~30s)
ipmapper update
ipmapper update --mmdb   # requires pip install "ipmapper[mmdb]" or "ipmapper[full]"

# Check active source and local files
ipmapper status
```

### Offline bundle transfer (air-gapped refresh)

```bash
# On a connected machine:
ipmapper update
ipmapper export-bundle rir-snapshot.zip

# On the air-gapped machine:
ipmapper import-bundle rir-snapshot.zip
```

`import-bundle` enforces a strict ZIP member allowlist, rejects symlinks/encrypted entries/path traversal, caps expanded byte sizes while streaming, verifies SHA256 hashes and CRC32 integrity, and activates atomically.

### Internal HTTP microservice (`ipmapper serve`)

Run IPMapper as a zero-dependency internal service behind nginx, Envoy, or internal routing infrastructure:

```bash
ipmapper serve --host 127.0.0.1 --port 8080 --workers 16
```

Endpoints:
- `GET /lookup/<ip>` or `GET /lookup?ip=<ip>`: Single IP lookup (`400` on invalid literal IP).
- `POST /batch`: JSON body `{"ips": ["8.8.8.8", "1.1.1.1"]}` (up to 1,000 IPs, 64 KiB body cap).
- `GET /health`: Readiness, version, and active dataset source.
- `GET /stats`: Uptime, interval counts, and aggregate request/lookup counters.

The server binds loopback (`127.0.0.1`) by default, uses a bounded thread pool, enforces 5s socket timeouts and `X-Content-Type-Options: nosniff`, and is designed for trusted internal networks behind a reverse proxy.

## Testing

```bash
uv run ruff check src tests
uv run pytest -v
```

## Credits

- **IP allocation data:** Public delegated extended files published by APNIC, ARIN, RIPE NCC, LACNIC, and AFRINIC.
- **Python dependencies:** `requests`, `click`, `tqdm` (core), plus optional `mmdb_writer` and `netaddr` (`[mmdb]` / `[full]`).
- **Web companion:** Leaflet, Inter, JetBrains Mono, and Cloudflare Pages Functions.

## License

MIT License. See [LICENSE](LICENSE). IP allocation data inherits the public terms of the respective Regional Internet Registries.
