"""Fast IP lookup using binary radix tries."""

import csv
import ipaddress
import json
import logging
import threading
from pathlib import Path

from .countries import get_country_info

logger = logging.getLogger(__name__)


class RadixNode:
    """Memory-efficient iterative binary trie node for IP prefix lookups."""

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
        """Insert a prefix directly using integer bit shifts (no string allocation)."""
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


class IPLookup:
    """Fast IP-to-country lookup using radix trees."""

    def __init__(self, data_dir=None):
        """Initialize the IP lookup system.

        Args:
            data_dir: Directory containing processed data files
        """
        if data_dir is None:
            data_dir = Path.home() / ".ipmapper" / "processed"

        self.data_dir = Path(data_dir)
        self.ipv4_tree = RadixNode()
        self.ipv6_tree = RadixNode()
        self.metadata = {}
        self.loaded = False
        self._lock = threading.Lock()

    def _ip_to_bits(self, ip):
        """Convert IP address to binary string."""
        if isinstance(ip, str):
            try:
                ip = ipaddress.ip_address(ip.strip())
            except ValueError as exc:
                raise ValueError(f"Invalid IP address: {ip}") from exc

        if isinstance(ip, ipaddress.IPv4Address):
            return format(int(ip), "032b")
        if isinstance(ip, ipaddress.IPv6Address):
            return format(int(ip), "0128b")
        raise ValueError(f"Unsupported IP type: {type(ip)}")

    def _prefix_to_bits(self, prefix):
        """Convert IP prefix to binary string of the network portion."""
        if isinstance(prefix, str):
            prefix = ipaddress.ip_network(prefix)

        network_int = int(prefix.network_address)
        total_bits = 32 if isinstance(prefix, ipaddress.IPv4Network) else 128
        binary = format(network_int, f"0{total_bits}b")
        return binary[: prefix.prefixlen]

    def load_data(self):
        """Load processed data into radix trees."""
        with self._lock:
            ipv4_file = self.data_dir / "prefixes_ipv4_agg.csv"
            ipv6_file = self.data_dir / "prefixes_ipv6_agg.csv"
            metadata_file = self.data_dir / "metadata.json"

            if not ipv4_file.exists() or not ipv6_file.exists():
                logger.warning(
                    "Data files not found in %s. Run 'ipmapper update' to download and process data.",
                    self.data_dir,
                )
                return False

            ipv4_tree = RadixNode()
            ipv6_tree = RadixNode()
            metadata = {}

            if metadata_file.exists():
                with open(metadata_file, encoding="utf-8") as f:
                    metadata = json.load(f)

            self._load_ipv4_data(ipv4_file, ipv4_tree)
            self._load_ipv6_data(ipv6_file, ipv6_tree)

            self.ipv4_tree = ipv4_tree
            self.ipv6_tree = ipv6_tree
            self.metadata = metadata
            self.loaded = True
            return True

    def _load_ipv4_data(self, ipv4_file, tree=None):
        """Load IPv4 prefix data from CSV file."""
        target = tree if tree is not None else self.ipv4_tree
        with open(ipv4_file, "r", encoding="utf-8") as f:
            reader = csv.reader(f)
            for row in reader:
                if len(row) >= 2:
                    prefix_str, country_code = row[0].strip(), row[1].strip()
                    if not prefix_str or not country_code:
                        continue
                    try:
                        prefix = ipaddress.IPv4Network(prefix_str, strict=False)
                        target.insert_int(
                            int(prefix.network_address),
                            prefix.prefixlen,
                            32,
                            country_code.upper(),
                        )
                    except (ValueError, TypeError) as e:
                        logger.warning("Failed to load IPv4 %s: %s", prefix_str, e)

    def _load_ipv6_data(self, ipv6_file, tree=None):
        """Load IPv6 prefix data from CSV file."""
        target = tree if tree is not None else self.ipv6_tree
        with open(ipv6_file, "r", encoding="utf-8") as f:
            reader = csv.reader(f)
            for row in reader:
                if len(row) >= 2:
                    prefix_str, country_code = row[0].strip(), row[1].strip()
                    if not prefix_str or not country_code:
                        continue
                    try:
                        prefix = ipaddress.IPv6Network(prefix_str, strict=False)
                        target.insert_int(
                            int(prefix.network_address),
                            prefix.prefixlen,
                            128,
                            country_code.upper(),
                        )
                    except (ValueError, TypeError) as e:
                        logger.warning("Failed to load IPv6 %s: %s", prefix_str, e)

    def lookup_ip(self, ip, ip_version=None):
        """Look up country code for an IP address."""
        if not self.loaded and not self.load_data():
            return None

        if ip is None or not isinstance(
            ip, (str, ipaddress.IPv4Address, ipaddress.IPv6Address)
        ):
            return None

        if ip_version is not None and ip_version not in ("ipv4", "ipv6"):
            logger.warning("Invalid IP version hint: %s", ip_version)
            return None

        try:
            ip_obj = (
                ipaddress.ip_address(ip.strip()) if isinstance(ip, str) else ip
            )
        except ValueError:
            logger.debug("Invalid IP address: %s", ip)
            return None

        if isinstance(ip_obj, ipaddress.IPv4Address):
            if ip_version == "ipv6":
                return None
            return self.ipv4_tree.lookup_int(int(ip_obj), 32)

        if isinstance(ip_obj, ipaddress.IPv6Address):
            if ip_version == "ipv4":
                if ip_obj.ipv4_mapped is not None:
                    return self.ipv4_tree.lookup_int(int(ip_obj.ipv4_mapped), 32)
                return None
            result = self.ipv6_tree.lookup_int(int(ip_obj), 128)
            if result is None and ip_version is None and ip_obj.ipv4_mapped is not None:
                return self.ipv4_tree.lookup_int(int(ip_obj.ipv4_mapped), 32)
            return result

        return None

    def lookup_full(self, ip, ip_version=None):
        """Look up complete information for an IP address."""
        ip_str = ip.strip() if isinstance(ip, str) else str(ip)
        cc = self.lookup_ip(ip, ip_version)
        if cc:
            country_info = get_country_info(cc)
            return {
                "ip": ip_str,
                "country_code": cc,
                "country_name": country_info["name"],
                "currency": country_info["currency"],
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
