# IPMapper

Fast offline IP-to-country lookup in Python built on public Regional Internet Registry (RIR) delegated files, paired with an interactive global RIR allocation map.

**Live web explorer and demo API:** [https://labs.anaskhan.me/ipmapper](https://labs.anaskhan.me/ipmapper)

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Python 3.11+](https://img.shields.io/badge/python-3.11+-blue.svg)](https://www.python.org/downloads/)
[![PyPI](https://img.shields.io/pypi/v/ipmapper)](https://pypi.org/project/ipmapper/)
[![Downloads](https://img.shields.io/pepy/dt/ipmapper?label=Downloads)](https://pepy.tech/project/ipmapper)

## What it does

IPMapper downloads official allocation files from all five Regional Internet Registries (APNIC, ARIN, RIPE NCC, LACNIC, and AFRINIC), merges adjacent CIDR blocks, and loads them into an in-memory binary radix trie. After one local update, every lookup runs offline with no API keys, rate limits, or third-party network calls.

Each lookup returns:
- ISO 3166-1 alpha-2 country code (`US`, `DE`, `JP`, `IN`, ...)
- Full country name (`United States of America`, `Germany`, ...)
- ISO 4217 currency code (`USD`, `EUR`, `JPY`, `INR`, ...)
- Dual-stack IPv4 and IPv6 support, including IPv4-mapped IPv6 addresses (`::ffff:8.8.8.8`)

## Installation

```bash
pip install ipmapper
```

Or from source with `uv`:

```bash
git clone https://github.com/anxkhn/IPMapper.git
cd IPMapper
uv pip install -e ".[dev]"
```

## Quick start

Download and aggregate the latest RIR datasets once (stored in `~/.ipmapper` by default):

```bash
ipmapper update
```

### CLI usage

```bash
# Look up one or more IPv4/IPv6 addresses
ipmapper lookup 8.8.8.8 1.1.1.1 2001:4860:4860::8888 --country-name --currency

# Output as JSON or RFC 4180 CSV
ipmapper lookup 8.8.8.8 --country-name --currency --format json
ipmapper lookup 8.8.8.8 --country-name --currency --format csv

# Single-field shortcuts
ipmapper country 8.8.8.8
ipmapper country_code 8.8.8.8
ipmapper currency 8.8.8.8

# Generate a MaxMind-compatible MMDB binary alongside the CSVs
ipmapper update --mmdb

# Check local dataset files and timestamps
ipmapper status
```

### Python API

```python
import ipmapper

# Full lookup (loads local data on first call)
result = ipmapper.lookup("8.8.8.8")
# {
#   "ip": "8.8.8.8",
#   "country_code": "US",
#   "country_name": "United States of America",
#   "currency": "USD",
# }

# Convenience helpers
ipmapper.get_country_name("8.8.8.8")       # "United States of America"
ipmapper.get_country_code("8.8.8.8")       # "US"
ipmapper.get_country_currency("8.8.8.8")   # "USD"

# Restrict lookup to a specific IP version
ipmapper.lookup("2001:4860:4860::8888", ip_version="ipv6")

# Custom data directory and batch lookups
engine = ipmapper.IPLookup(data_dir="/custom/path/processed")
results = engine.lookup_batch(["8.8.8.8", "1.1.1.1", "2001:4860:4860::8888"])
```

## Live web explorer and edge API

The companion web app lives at [https://labs.anaskhan.me/ipmapper](https://labs.anaskhan.me/ipmapper). It includes:
- An interactive world map colored by the five RIRs (ARIN, RIPE NCC, APNIC, LACNIC, AFRINIC) with IPv4/IPv6 allocation status and address range breakdowns.
- A live IP tester at `/ipmapper/check.html` backed by Cloudflare Pages Functions.
- IPv4/IPv6 address format reference (`/ipmapper/format.html`) and networking interview prep (`/ipmapper/interview-prep.html`).

Quick API test:

```bash
curl "https://labs.anaskhan.me/ipmapper/api/lookup?ip=8.8.8.8"
curl "https://labs.anaskhan.me/ipmapper/api/me"
```

## Data sources and pipeline

| RIR | Region | Primary source | Fallback mirrors |
| --- | --- | --- | --- |
| APNIC | Asia-Pacific | `ftp.apnic.net` | `ftp.ripe.net` |
| ARIN | North America | `ftp.arin.net` | `ftp.ripe.net`, `ftp.apnic.net` |
| RIPE NCC | Europe, Middle East, Central Asia | `ftp.ripe.net` | `ftp.apnic.net`, `ftp.lacnic.net` |
| LACNIC | Latin America, Caribbean | `ftp.lacnic.net` | `ftp.ripe.net` |
| AFRINIC | Africa | `ftp.afrinic.net` | `ftp.ripe.net`, `ftp.apnic.net` |

1. **Download:** Fetches all five extended delegated files in parallel with per-thread HTTP sessions, retry backoff, fallback mirrors, and atomic `.part` file replacement.
2. **Parse:** Filters for `allocated` and `assigned` IPv4/IPv6 records with valid 2-letter country codes, converting IPv4 counts into exact minimal CIDRs via `ipaddress.summarize_address_range`.
3. **Deduplicate:** Resolves identical prefix collisions by newest allocation date, breaking ties by lexicographically first registry name.
4. **Aggregate:** Collapses adjacent prefixes per country using `ipaddress.collapse_addresses` (cutting ~32% of IPv4 entries with zero accuracy loss).
5. **Index:** Loads prefixes into an iterative binary radix trie (`__slots__` nodes, integer bit shifts) for O(k) longest-prefix matching (k = 32 for IPv4, 128 for IPv6) with thread-safe lazy initialization.

## Testing and verification

```bash
uv run ruff check src tests
uv run pytest -v
```

The test suite covers radix trie longest-prefix matching, RIR parsing and CIDR edge cases, prefix aggregation, mocked mirror failover and `--force` behavior, MMDB export, CLI formatting (including RFC 4180 CSV quoting), thread safety, and differential fuzzing of the radix trie against a naive linear matcher across randomized IPv4 and IPv6 prefix tables.

## Credits and acknowledgments

- **IP allocation data:** Public delegated files published by APNIC, ARIN, RIPE NCC, LACNIC, and AFRINIC.
- **Python dependencies:** `requests`, `click`, `tqdm`, `mmdb_writer`, and `netaddr`.
- **Web companion:** Leaflet, CartoDB Positron basemaps, Inter typeface, and Cloudflare Pages Functions.

## Changelog

### v1.3.0
- Replaced recursive dict-based radix tree with an iterative `__slots__` integer-bit binary trie.
- Added thread-safe lazy loading and clean tree reset on reload.
- Exported `get_country_name`, `get_country_code`, and `get_country_currency` aliases matching README docs.
- Added IPv4-mapped IPv6 (`::ffff:x.x.x.x`) fallback and fixed `ip_version` mismatch handling.
- Fixed `--force` downloads resuming stale files, switched to atomic `.part` downloads and per-thread HTTP sessions, and recorded the actual mirror URL used.
- Replaced manual IPv4 CIDR loop with `ipaddress.summarize_address_range` and strict bounds/country-code validation.
- Fixed CLI CSV output with `csv.writer` for country names containing commas, added `--ip-version` to `lookup`, and added `--data-dir` to shortcut commands.
- Removed stale `setup.py`, replaced deprecated `datetime.utcnow()`, and added unit + differential fuzzing tests.

### v1.2.0
- Added MMDB binary database generation (`--mmdb`).

### v1.1.1
- Parallel downloads, retry backoff, resume support, and fallback mirrors.

### v1.0.1
- Initial public release.

## License

MIT License. See [LICENSE](LICENSE). IP allocation data inherits the public terms of the respective Regional Internet Registries.
