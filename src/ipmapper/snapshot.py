"""Compact disjoint-interval index and binary snapshot codec for IPMapper."""

import gzip
import ipaddress
import struct
import sys
import time
import zlib
from array import array
from bisect import bisect_right

from .countries import get_country_info

MAGIC = b"IPMP"
FORMAT_VERSION = 1
MAX_SNAPSHOT_BYTES = 256 * 1024 * 1024  # 256 MiB decompression cap
_HEADER_STRUCT = struct.Struct("<4sHHIH")  # magic, version, flags, build_ts, n_cc
_U32 = struct.Struct("<I")
_MAX_V4 = 0xFFFFFFFF
_MAX_V6_HI = 0xFFFFFFFFFFFFFFFF


def decompress_snapshot_bytes(raw: bytes) -> bytes:
    """Decompress gzipped snapshot bytes with a hard size cap against gzip bombs."""
    if raw[:2] != b"\x1f\x8b":
        if len(raw) > MAX_SNAPSHOT_BYTES:
            raise ValueError("Snapshot exceeds maximum allowed size")
        return raw
    import io

    with gzip.GzipFile(fileobj=io.BytesIO(raw), mode="rb") as gz:
        out = gz.read(MAX_SNAPSHOT_BYTES + 1)
    if len(out) > MAX_SNAPSHOT_BYTES:
        raise ValueError("Decompressed snapshot exceeds maximum allowed size")
    return out


def flatten_prefixes(entries, width):
    """Flatten possibly overlapping (network, cc) pairs into disjoint sorted runs.

    Preserves exact longest-prefix-match semantics: when a more-specific prefix
    is nested inside a broader prefix, the more-specific country code wins.
    Returns (starts: list[int], cc_indices: bytearray, cc_table: list[str])
    where cc_table[0] == "" represents uncovered/unallocated ranges.
    """
    max_val = (1 << width) - 1
    intervals = []
    seen = {}
    for net, cc in entries:
        cc_clean = cc.strip().upper()
        if len(cc_clean) != 2 or not cc_clean.isascii() or not cc_clean.isalpha():
            continue
        start = int(net.network_address)
        plen = net.prefixlen
        if width == 64:
            if plen > 64:
                continue
            start >>= 64
        end = start | ((1 << (width - plen)) - 1) if plen < width else start
        key = (start, plen)
        seen[key] = (start, plen, end, cc_clean)

    intervals = sorted(seen.values(), key=lambda x: (x[0], x[1]))

    cc_to_idx = {"": 0}
    cc_table = [""]

    def get_idx(code):
        idx = cc_to_idx.get(code)
        if idx is None:
            idx = len(cc_table)
            if idx > 255:
                raise ValueError("More than 255 distinct country codes in snapshot")
            cc_to_idx[code] = idx
            cc_table.append(code)
        return idx

    starts = []
    ccs = bytearray()

    def emit(run_start, run_end, cc_idx):
        if run_start > run_end:
            return
        if starts and ccs[-1] == cc_idx:
            return
        starts.append(run_start)
        ccs.append(cc_idx)

    # Seed uncovered start at 0
    cursor = 0
    stack = []  # list of (end, cc_idx)

    for start, _plen, end, cc_str in intervals:
        cc_idx = get_idx(cc_str)

        while stack and stack[-1][0] < start:
            top_end, top_cc = stack.pop()
            if cursor <= top_end:
                emit(cursor, top_end, top_cc)
                cursor = top_end + 1

        if cursor < start:
            parent_cc = stack[-1][1] if stack else 0
            emit(cursor, start - 1, parent_cc)
            cursor = start

        stack.append((end, cc_idx))

    while stack:
        top_end, top_cc = stack.pop()
        if cursor <= top_end:
            emit(cursor, top_end, top_cc)
            cursor = top_end + 1

    if cursor <= max_val:
        emit(cursor, max_val, 0)

    return starts, bytes(ccs), cc_table


class IntervalIndex:
    """Memory-efficient sorted-interval index with C-speed bisect lookups."""

    __slots__ = ("build_ts", "cc4", "cc6", "cc_info", "cc_table", "starts4", "starts6_hi")

    def __init__(self, starts4, cc4, starts6_hi, cc6, cc_table, build_ts=0):
        self.starts4 = starts4
        self.cc4 = cc4
        self.starts6_hi = starts6_hi
        self.cc6 = cc6
        self.cc_table = tuple(cc_table)
        self.build_ts = build_ts
        self.cc_info = tuple(
            None if not code else (code, get_country_info(code)["name"], get_country_info(code)["currency"])
            for code in cc_table
        )

    def lookup_v4_int(self, ip_int):
        if not self.starts4:
            return None
        idx = bisect_right(self.starts4, ip_int) - 1
        if idx < 0:
            return None
        code_idx = self.cc4[idx]
        return self.cc_table[code_idx] or None

    def lookup_v4_info(self, ip_int):
        if not self.starts4:
            return None
        idx = bisect_right(self.starts4, ip_int) - 1
        if idx < 0:
            return None
        return self.cc_info[self.cc4[idx]]

    def lookup_v6_hi(self, ip_hi64):
        if not self.starts6_hi:
            return None
        idx = bisect_right(self.starts6_hi, ip_hi64) - 1
        if idx < 0:
            return None
        code_idx = self.cc6[idx]
        return self.cc_table[code_idx] or None

    def lookup_v6_info(self, ip_hi64):
        if not self.starts6_hi:
            return None
        idx = bisect_right(self.starts6_hi, ip_hi64) - 1
        if idx < 0:
            return None
        return self.cc_info[self.cc6[idx]]

    @property
    def ipv4_runs(self):
        return len(self.starts4)

    @property
    def ipv6_runs(self):
        return len(self.starts6_hi)


def build_index_from_entries(ipv4_entries, ipv6_entries, build_ts=None):
    """Build an IntervalIndex from (network, cc) iterables."""
    if build_ts is None:
        build_ts = int(time.time())

    # Share one unified cc_table across IPv4 and IPv6
    starts4_list, cc4_local, cc_table4 = flatten_prefixes(ipv4_entries, 32)
    starts6_list, cc6_local, cc_table6 = flatten_prefixes(ipv6_entries, 64)

    cc_to_idx = {"": 0}
    cc_table = [""]

    def map_table(local_bytes, local_table):
        remap = []
        for code in local_table:
            idx = cc_to_idx.get(code)
            if idx is None:
                idx = len(cc_table)
                if idx > 255:
                    raise ValueError("More than 255 distinct country codes in snapshot")
                cc_to_idx[code] = idx
                cc_table.append(code)
            remap.append(idx)
        return bytes(remap[b] for b in local_bytes)

    cc4 = map_table(cc4_local, cc_table4)
    cc6 = map_table(cc6_local, cc_table6)

    starts4 = array("I", starts4_list)
    starts6_hi = array("Q", starts6_list)
    return IntervalIndex(starts4, cc4, starts6_hi, cc6, cc_table, build_ts=build_ts)


def serialize_snapshot(index: IntervalIndex) -> bytes:
    """Serialize an IntervalIndex to the IPMP v1 binary format with CRC32."""
    n_cc = len(index.cc_table)
    buf = bytearray()
    buf.extend(_HEADER_STRUCT.pack(MAGIC, FORMAT_VERSION, 0, index.build_ts & 0xFFFFFFFF, n_cc))

    for code in index.cc_table:
        raw = code.encode("ascii") if code else b"\x00\x00"
        if len(raw) != 2:
            raw = raw.ljust(2, b"\x00")[:2]
        buf.extend(raw)

    starts4 = index.starts4
    starts6 = index.starts6_hi
    if sys.byteorder == "big":
        starts4 = array("I", starts4)
        starts4.byteswap()
        starts6 = array("Q", starts6)
        starts6.byteswap()

    buf.extend(_U32.pack(len(starts4)))
    buf.extend(starts4.tobytes())
    buf.extend(index.cc4)

    buf.extend(_U32.pack(len(starts6)))
    buf.extend(starts6.tobytes())
    buf.extend(index.cc6)

    crc = zlib.crc32(buf) & 0xFFFFFFFF
    buf.extend(_U32.pack(crc))
    return bytes(buf)


def deserialize_snapshot(data: bytes) -> IntervalIndex:
    """Deserialize and CRC-verify an IPMP v1 binary snapshot."""
    mv = memoryview(data)
    if len(mv) < _HEADER_STRUCT.size + 4:
        raise ValueError("Snapshot data is truncated")

    expected_crc = _U32.unpack_from(mv, len(mv) - 4)[0]
    actual_crc = zlib.crc32(mv[:-4]) & 0xFFFFFFFF
    if actual_crc != expected_crc:
        raise ValueError("Snapshot CRC32 mismatch (file corrupted)")

    magic, version, _flags, build_ts, n_cc = _HEADER_STRUCT.unpack_from(mv, 0)
    if magic != MAGIC:
        raise ValueError(f"Invalid snapshot magic: {magic!r}")
    if version != FORMAT_VERSION:
        raise ValueError(f"Unsupported snapshot version: {version}")
    if n_cc < 1 or n_cc > 256:
        raise ValueError(f"Invalid country table size: {n_cc}")

    off = _HEADER_STRUCT.size
    cc_end = off + n_cc * 2
    if cc_end + 8 > len(mv) - 4:
        raise ValueError("Snapshot country table truncated")

    cc_table = []
    for i in range(n_cc):
        raw = bytes(mv[off + i * 2 : off + i * 2 + 2])
        cc_table.append("" if raw == b"\x00\x00" else raw.decode("ascii"))
    off = cc_end

    n4 = _U32.unpack_from(mv, off)[0]
    off += 4
    s4_bytes = n4 * 4
    if off + s4_bytes + n4 + 4 > len(mv) - 4:
        raise ValueError("Snapshot IPv4 table truncated")

    starts4 = array("I")
    starts4.frombytes(mv[off : off + s4_bytes])
    if sys.byteorder == "big":
        starts4.byteswap()
    off += s4_bytes
    cc4 = bytes(mv[off : off + n4])
    off += n4

    n6 = _U32.unpack_from(mv, off)[0]
    off += 4
    s6_bytes = n6 * 8
    if off + s6_bytes + n6 != len(mv) - 4:
        raise ValueError("Snapshot IPv6 table size mismatch")

    starts6_hi = array("Q")
    starts6_hi.frombytes(mv[off : off + s6_bytes])
    if sys.byteorder == "big":
        starts6_hi.byteswap()
    off += s6_bytes
    cc6 = bytes(mv[off : off + n6])

    if (cc4 and max(cc4) >= n_cc) or (cc6 and max(cc6) >= n_cc):
        raise ValueError("Snapshot country index out of bounds")
    if any(starts4[i] >= starts4[i + 1] for i in range(len(starts4) - 1)):
        raise ValueError("Snapshot IPv4 starts are not strictly increasing")
    if any(starts6_hi[i] >= starts6_hi[i + 1] for i in range(len(starts6_hi) - 1)):
        raise ValueError("Snapshot IPv6 starts are not strictly increasing")

    return IntervalIndex(starts4, cc4, starts6_hi, cc6, cc_table, build_ts=build_ts)


def write_snapshot_gz(index: IntervalIndex, path) -> int:
    """Write gzipped IPMP v1 snapshot to path and return compressed byte size."""
    raw = serialize_snapshot(index)
    compressed = gzip.compress(raw, compresslevel=9, mtime=0)
    with open(path, "wb") as f:
        f.write(compressed)
    return len(compressed)


def load_snapshot_file(path) -> IntervalIndex:
    """Load an IPMP snapshot from .bin or .bin.gz with decompression cap."""
    with open(path, "rb") as f:
        raw = f.read(MAX_SNAPSHOT_BYTES + 1)
    if len(raw) > MAX_SNAPSHOT_BYTES:
        raise ValueError("Snapshot file exceeds maximum allowed size")
    return deserialize_snapshot(decompress_snapshot_bytes(raw))


def parse_csv_entries(ipv4_file, ipv6_file):
    """Parse processed CSV files into (network, cc) lists."""
    v4 = []
    with open(ipv4_file, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or "," not in line:
                continue
            cidr, cc = line.split(",", 1)
            try:
                v4.append((ipaddress.IPv4Network(cidr.strip(), strict=False), cc.strip().upper()))
            except ValueError:
                continue

    v6 = []
    with open(ipv6_file, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or "," not in line:
                continue
            cidr, cc = line.split(",", 1)
            try:
                v6.append((ipaddress.IPv6Network(cidr.strip(), strict=False), cc.strip().upper()))
            except ValueError:
                continue

    return v4, v6
