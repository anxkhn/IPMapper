"""Fast offline IP-to-country lookup using disjoint sorted interval arrays and binary snapshots."""

import csv
import importlib.resources
import ipaddress
import json
import logging
import socket
import threading
from pathlib import Path

from .snapshot import (
    build_index_from_entries,
    decompress_snapshot_bytes,
    deserialize_snapshot,
    load_snapshot_file,
    parse_csv_entries,
)

logger = logging.getLogger(__name__)


class RadixNode:
    """Iterative binary trie node kept for backward compatibility and differential verification."""

    __slots__ = ("data", "left", "right")

    def __init__(self):
        self.left = None
        self.right = None
        self.data = None

    def insert(self, prefix_bits, country_code, depth=0):
        """Insert a bit-string prefix into the trie iteratively."""
        node = self
        for bit in prefix_bits[depth:]:
            if bit == "0":
                nxt = node.left
                if nxt is None:
                    nxt = RadixNode()
                    node.left = nxt
                node = nxt
            elif bit == "1":
                nxt = node.right
                if nxt is None:
                    nxt = RadixNode()
                    node.right = nxt
                node = nxt
            else:
                raise ValueError(f"Invalid bit character in prefix: {bit!r}")
        node.data = country_code

    def lookup(self, ip_bits, depth=0):
        """Look up a bit-string IP address using longest prefix match."""
        node = self
        best_match = node.data
        for bit in ip_bits[depth:]:
            if bit == "0":
                node = node.left
            elif bit == "1":
                node = node.right
            else:
                break
            if node is None:
                break
            if node.data is not None:
                best_match = node.data
        return best_match

    def insert_int(self, network_int, prefix_len, total_bits, country_code):
        """Insert a prefix directly using integer bit shifts."""
        node = self
        shift = total_bits - 1
        end_shift = total_bits - prefix_len
        while shift >= end_shift:
            if (network_int >> shift) & 1:
                nxt = node.right
                if nxt is None:
                    nxt = RadixNode()
                    node.right = nxt
                node = nxt
            else:
                nxt = node.left
                if nxt is None:
                    nxt = RadixNode()
                    node.left = nxt
                node = nxt
            shift -= 1
        node.data = country_code

    def lookup_int(self, ip_int, total_bits):
        """Look up an IP integer using longest prefix match."""
        node = self
        best_match = node.data
        shift = total_bits - 1
        while shift >= 0:
            node = node.right if ((ip_int >> shift) & 1) else node.left
            if node is None:
                break
            if node.data is not None:
                best_match = node.data
            shift -= 1
        return best_match


def _parse_ip_fast(ip):
    """Parse an IPv4 or IPv6 address quickly into (version, int_value).

    Returns (4, u32) or (6, u128), or None if invalid.
    """
    if isinstance(ip, str):
        s = ip.strip()
        if not s:
            return None
        # Strip IPv6 scope IDs if present
        if "%" in s:
            s = s.split("%", 1)[0]
        if ":" not in s:
            try:
                packed = socket.inet_pton(socket.AF_INET, s)
                return (4, int.from_bytes(packed, "big"))
            except (OSError, ValueError):
                return None
        try:
            packed = socket.inet_pton(socket.AF_INET6, s)
            return (6, int.from_bytes(packed, "big"))
        except (OSError, ValueError):
            return None

    if isinstance(ip, ipaddress.IPv4Address):
        return (4, int(ip))
    if isinstance(ip, ipaddress.IPv6Address):
        return (6, int(ip))
    return None


def _extract_ipv4_mapped(v6_int):
    """If v6_int is ::ffff:0:0/96, return the lower 32-bit IPv4 int, else None."""
    if (v6_int >> 32) == 0xFFFF:
        return v6_int & 0xFFFFFFFF
    return None


class IPLookup:
    """Fast IP-to-country lookup backed by disjoint sorted interval arrays."""

    def __init__(self, data_dir=None):
        """Initialize the IP lookup system.

        Args:
            data_dir: Explicit directory containing processed data files.
                      When omitted, prefers ~/.ipmapper/processed/ and falls back
                      to the bundled offline snapshot shipped with the package.
        """
        self._explicit_dir = data_dir is not None
        self.data_dir = Path(data_dir) if data_dir is not None else Path.home() / ".ipmapper" / "processed"
        self.index = None
        self.metadata = {}
        self.dataset_source = None
        self.loaded = False
        self._lock = threading.Lock()

    def _try_load_dir(self, directory: Path):
        """Attempt to load prefixes.bin, prefixes.bin.gz, or CSVs from directory."""
        if not directory.is_dir():
            return None, {}

        metadata = {}
        meta_file = directory / "metadata.json"
        if meta_file.is_file():
            with open(meta_file, encoding="utf-8") as f:
                metadata = json.load(f)

        for snap_name in ("prefixes.bin", "prefixes.bin.gz"):
            snap = directory / snap_name
            if snap.is_file():
                return load_snapshot_file(snap), metadata

        ipv4_file = directory / "prefixes_ipv4_agg.csv"
        ipv6_file = directory / "prefixes_ipv6_agg.csv"
        if ipv4_file.is_file() and ipv6_file.is_file():
            v4, v6 = parse_csv_entries(ipv4_file, ipv6_file)
            return build_index_from_entries(v4, v6), metadata

        return None, {}

    def _try_load_bundled(self):
        """Load the bundled offline snapshot shipped inside ipmapper.data."""
        try:
            res = importlib.resources.files("ipmapper.data").joinpath("prefixes.bin.gz")
            if not res.is_file():
                return None
            raw = decompress_snapshot_bytes(res.read_bytes())
            return deserialize_snapshot(raw)
        except (ModuleNotFoundError, FileNotFoundError, OSError, ValueError) as exc:
            logger.debug("Bundled snapshot unavailable: %s", exc)
            return None

    def load_data(self):
        """Load processed data into the sorted interval index."""
        with self._lock:
            if self._explicit_dir:
                try:
                    idx, meta = self._try_load_dir(self.data_dir)
                except (OSError, ValueError, json.JSONDecodeError) as exc:
                    logger.warning("Failed to load explicit data dir %s: %s", self.data_dir, exc)
                    return False
                if idx is None:
                    logger.warning("No valid IPMapper dataset found in %s", self.data_dir)
                    return False
                self.index = idx
                self.metadata = meta
                self.dataset_source = "explicit"
                self.loaded = True
                return True

            # 1. Prefer user-updated dataset at ~/.ipmapper/processed/
            try:
                idx, meta = self._try_load_dir(self.data_dir)
                if idx is not None:
                    self.index = idx
                    self.metadata = meta
                    self.dataset_source = "user"
                    self.loaded = True
                    return True
            except (OSError, ValueError, json.JSONDecodeError) as exc:
                logger.warning("User dataset in %s is unreadable: %s", self.data_dir, exc)

            # 2. Fall back to bundled offline snapshot
            bundled = self._try_load_bundled()
            if bundled is not None:
                self.index = bundled
                self.metadata = {"source": "bundled"}
                self.dataset_source = "bundled"
                self.loaded = True
                return True

            logger.warning(
                "No IPMapper dataset found. Run 'ipmapper update' to download RIR data."
            )
            return False

    def lookup_ip(self, ip, ip_version=None):
        """Look up ISO 3166-1 alpha-2 country code for an IP address."""
        if not self.loaded and not self.load_data():
            return None

        if ip_version is not None and ip_version not in ("ipv4", "ipv6"):
            return None

        parsed = _parse_ip_fast(ip)
        if parsed is None:
            return None

        ver, val = parsed
        idx = self.index
        if ver == 4:
            if ip_version == "ipv6":
                return None
            return idx.lookup_v4_int(val)

        # IPv6
        if ip_version == "ipv4":
            mapped = _extract_ipv4_mapped(val)
            return idx.lookup_v4_int(mapped) if mapped is not None else None

        cc = idx.lookup_v6_hi(val >> 64)
        if cc is None and ip_version is None:
            mapped = _extract_ipv4_mapped(val)
            if mapped is not None:
                return idx.lookup_v4_int(mapped)
        return cc

    def lookup_full(self, ip, ip_version=None):
        """Look up complete country and currency information for an IP address."""
        ip_str = ip.strip() if isinstance(ip, str) else str(ip)
        if not self.loaded and not self.load_data():
            return {
                "ip": ip_str,
                "country_code": None,
                "country_name": None,
                "currency": None,
            }

        if ip_version is not None and ip_version not in ("ipv4", "ipv6"):
            return {
                "ip": ip_str,
                "country_code": None,
                "country_name": None,
                "currency": None,
            }

        parsed = _parse_ip_fast(ip)
        if parsed is None:
            return {
                "ip": ip_str,
                "country_code": None,
                "country_name": None,
                "currency": None,
            }

        ver, val = parsed
        idx = self.index
        info = None
        if ver == 4:
            if ip_version != "ipv6":
                info = idx.lookup_v4_info(val)
        else:
            if ip_version == "ipv4":
                mapped = _extract_ipv4_mapped(val)
                if mapped is not None:
                    info = idx.lookup_v4_info(mapped)
            else:
                info = idx.lookup_v6_info(val >> 64)
                if info is None and ip_version is None:
                    mapped = _extract_ipv4_mapped(val)
                    if mapped is not None:
                        info = idx.lookup_v4_info(mapped)

        if info is not None:
            return {
                "ip": ip_str,
                "country_code": info[0],
                "country_name": info[1],
                "currency": info[2],
            }
        return {
            "ip": ip_str,
            "country_code": None,
            "country_name": None,
            "currency": None,
        }

    def lookup_batch(self, ips, ip_version=None):
        """Look up complete information for an iterable of IP addresses."""
        return [self.lookup_full(ip, ip_version=ip_version) for ip in ips]

    # Backward-compatible helper methods
    def _load_ipv4_data(self, ipv4_file):
        with open(ipv4_file, "r", encoding="utf-8") as f:
            return list(csv.reader(f))

    def _load_ipv6_data(self, ipv6_file):
        with open(ipv6_file, "r", encoding="utf-8") as f:
            return list(csv.reader(f))


_GLOBAL_LOOKUP = None
_GLOBAL_LOCK = threading.Lock()


def get_lookup():
    """Get or create global lookup instance."""
    global _GLOBAL_LOOKUP  # pylint: disable=global-statement
    if _GLOBAL_LOOKUP is None:
        with _GLOBAL_LOCK:
            if _GLOBAL_LOOKUP is None:
                _GLOBAL_LOOKUP = IPLookup()
    return _GLOBAL_LOOKUP


def lookup(ip, ip_version=None):
    """Main lookup function for both IPv4 and IPv6."""
    return get_lookup().lookup_full(ip, ip_version)


def get_country_name_for_ip(ip, ip_version=None):
    """Get country name for an IP address."""
    result = get_lookup().lookup_full(ip, ip_version)
    return result.get("country_name") if result else None


def get_country_code_for_ip(ip, ip_version=None):
    """Get country code for an IP address."""
    result = get_lookup().lookup_full(ip, ip_version)
    return result.get("country_code") if result else None


def get_country_currency_for_ip(ip, ip_version=None):
    """Get currency for an IP address."""
    result = get_lookup().lookup_full(ip, ip_version)
    return result.get("currency") if result else None


def ipv4_lookup(ip):
    """IPv4 lookup function."""
    return lookup(ip, "ipv4")


def ipv6_lookup(ip):
    """IPv6 lookup function."""
    return lookup(ip, "ipv6")
