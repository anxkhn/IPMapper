"""Tests for v2.0 features: IntervalIndex snapshot, differential equivalence, bundle import/export, and HTTP server."""

import http.client
import ipaddress
import json
import random
import threading
import zipfile

import pytest

from ipmapper.bundle import export_bundle, import_bundle
from ipmapper.lookup import IPLookup, RadixNode
from ipmapper.server import create_server
from ipmapper.snapshot import (
    build_index_from_entries,
    deserialize_snapshot,
    serialize_snapshot,
    write_snapshot_gz,
)


def test_interval_index_exact_equivalence_with_radix_node():
    rng = random.Random(2026)
    codes = ["US", "DE", "JP", "IN", "BR", "AU", "GB", "FR", "ZA", "CA"]

    # Build nested and overlapping IPv4 prefixes
    v4_entries = [
        (ipaddress.IPv4Network("8.0.0.0/8"), "US"),
        (ipaddress.IPv4Network("8.8.0.0/16"), "CA"),
        (ipaddress.IPv4Network("8.8.8.0/24"), "US"),
        (ipaddress.IPv4Network("8.8.8.8/32"), "DE"),
        (ipaddress.IPv4Network("0.0.0.0/8"), "ZZ"),
        (ipaddress.IPv4Network("255.255.255.255/32"), "AU"),
    ]
    for _ in range(300):
        plen = rng.randint(6, 30)
        net = ipaddress.IPv4Network((rng.getrandbits(32), plen), strict=False)
        v4_entries.append((net, rng.choice(codes)))

    v6_entries = [
        (ipaddress.IPv6Network("2001:4860::/32"), "US"),
        (ipaddress.IPv6Network("2001:4860:4860::/48"), "DE"),
        (ipaddress.IPv6Network("2606:4700::/32"), "US"),
    ]
    for _ in range(150):
        plen = rng.randint(16, 64)
        net = ipaddress.IPv6Network((rng.getrandbits(128), plen), strict=False)
        v6_entries.append((net, rng.choice(codes)))

    # Deduplicate by (net, plen) keeping last (matching flatten_prefixes)
    v4_dedup = list({n: (n, cc) for n, cc in v4_entries}.values())
    v6_dedup = list({n: (n, cc) for n, cc in v6_entries}.values())

    radix4 = RadixNode()
    for net, cc in v4_dedup:
        radix4.insert_int(int(net.network_address), net.prefixlen, 32, cc)

    radix6 = RadixNode()
    for net, cc in v6_dedup:
        radix6.insert_int(int(net.network_address), net.prefixlen, 128, cc)

    idx = build_index_from_entries(v4_dedup, v6_dedup, build_ts=1700000000)

    # Round-trip binary snapshot with CRC32
    blob = serialize_snapshot(idx)
    idx2 = deserialize_snapshot(blob)

    # Check every boundary of every IPv4 prefix + 2000 random IPv4 addresses
    test_v4 = {0, 0xFFFFFFFF}
    for net, _ in v4_dedup:
        s = int(net.network_address)
        e = int(net.broadcast_address)
        test_v4.add(s)
        test_v4.add(e)
        if s > 0:
            test_v4.add(s - 1)
        if e < 0xFFFFFFFF:
            test_v4.add(e + 1)
    for _ in range(2000):
        test_v4.add(rng.getrandbits(32))

    for ip_int in test_v4:
        assert idx2.lookup_v4_int(ip_int) == radix4.lookup_int(ip_int, 32)

    # Check IPv6 boundaries + 500 random IPv6 addresses
    for net, _ in v6_dedup:
        ip_int = int(net.network_address)
        assert idx2.lookup_v6_hi(ip_int >> 64) == radix6.lookup_int(ip_int, 128)
    for _ in range(500):
        ip_int = rng.getrandbits(128)
        assert idx2.lookup_v6_hi(ip_int >> 64) == radix6.lookup_int(ip_int, 128)

    # Corrupted CRC32 must raise ValueError
    corrupted = bytearray(blob)
    corrupted[10] ^= 0xFF
    with pytest.raises(ValueError, match="CRC32"):
        deserialize_snapshot(bytes(corrupted))


def test_bundle_export_import_and_security(tmp_path):
    src_root = tmp_path / "src"
    processed = src_root / "processed"
    processed.mkdir(parents=True)

    idx = build_index_from_entries(
        [(ipaddress.IPv4Network("8.8.8.0/24"), "US")],
        [(ipaddress.IPv6Network("2001:4860::/32"), "US")],
    )
    write_snapshot_gz(idx, processed / "prefixes.bin.gz")

    bundle_path = tmp_path / "offline.zip"
    manifest = export_bundle(bundle_path, data_dir=src_root)
    assert "prefixes.bin.gz" in manifest["files"]

    dst_root = tmp_path / "dst"
    imported = import_bundle(bundle_path, data_dir=dst_root)
    assert imported["schema_version"] == 1

    engine = IPLookup(data_dir=dst_root / "processed")
    assert engine.lookup_ip("8.8.8.8") == "US"
    assert engine.lookup_ip("2001:4860::1") == "US"
    assert engine.dataset_source == "explicit"

    # Reject path-traversal / disallowed member in ZIP
    evil_zip = tmp_path / "evil.zip"
    with zipfile.ZipFile(evil_zip, "w") as zf:
        zf.writestr("../escape.txt", "nope")
    with pytest.raises(ValueError, match="Disallowed ZIP member"):
        import_bundle(evil_zip, data_dir=dst_root)


def test_explicit_invalid_dir_does_not_fallback(tmp_path):
    empty_dir = tmp_path / "empty"
    empty_dir.mkdir()
    engine = IPLookup(data_dir=empty_dir)
    assert engine.load_data() is False
    assert engine.lookup_ip("8.8.8.8") is None


def test_bundled_offline_snapshot_works_out_of_the_box(monkeypatch, tmp_path):
    # Point HOME to an empty directory so ~/.ipmapper does not exist
    monkeypatch.setenv("HOME", str(tmp_path))
    engine = IPLookup()
    assert engine.load_data() is True
    assert engine.dataset_source == "bundled"
    assert engine.lookup_ip("8.8.8.8") == "US"
    assert engine.lookup_ip("1.1.1.1") == "AU"
    assert engine.lookup_ip("2001:4860:4860::8888") == "US"
    assert engine.lookup_ip("::ffff:8.8.8.8") == "US"
    assert engine.lookup_ip("192.168.1.1") is None


def test_http_microservice_endpoints_and_validation(tmp_path):
    processed = tmp_path / "processed"
    processed.mkdir()
    idx = build_index_from_entries(
        [(ipaddress.IPv4Network("8.8.8.0/24"), "US"), (ipaddress.IPv4Network("1.1.1.0/24"), "AU")],
        [(ipaddress.IPv6Network("2001:4860::/32"), "US")],
    )
    write_snapshot_gz(idx, processed / "prefixes.bin.gz")

    httpd = create_server(host="127.0.0.1", port=0, data_dir=processed, workers=4)
    port = httpd.server_address[1]
    t = threading.Thread(target=httpd.serve_forever, daemon=True)
    t.start()

    try:
        def req(method, path, body=None, headers=None):
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            conn.request(method, path, body=body, headers=headers or {})
            resp = conn.getresponse()
            data = json.loads(resp.read().decode("utf-8"))
            hdrs = dict(resp.getheaders())
            conn.close()
            return resp.status, data, hdrs

        status, data, hdrs = req("GET", "/health")
        assert status == 200
        assert data["status"] == "ok"
        assert hdrs.get("X-Content-Type-Options") == "nosniff"

        status, data, _ = req("GET", "/lookup/8.8.8.8")
        assert status == 200
        assert data["country_code"] == "US"
        assert data["currency"] == "USD"

        status, data, _ = req("GET", "/lookup?ip=1.1.1.1")
        assert status == 200
        assert data["country_code"] == "AU"

        # Invalid IP rejected with 400
        status, _, _ = req("GET", "/lookup/not-an-ip")
        assert status == 400

        # Batch lookup
        payload = json.dumps({"ips": ["8.8.8.8", "1.1.1.1", "2001:4860::1"]}).encode("utf-8")
        status, data, _ = req(
            "POST",
            "/batch",
            body=payload,
            headers={"Content-Type": "application/json", "Content-Length": str(len(payload))},
        )
        assert status == 200
        assert [r["country_code"] for r in data["results"]] == ["US", "AU", "US"]

        # Malformed batch rejected atomically with 400
        bad_payload = json.dumps({"ips": ["8.8.8.8", "999.999.999.999"]}).encode("utf-8")
        status, _, _ = req(
            "POST",
            "/batch",
            body=bad_payload,
            headers={"Content-Type": "application/json", "Content-Length": str(len(bad_payload))},
        )
        assert status == 400

        status, data, _ = req("GET", "/stats")
        assert status == 200
        assert data["lookups"] == 5
    finally:
        httpd.shutdown()
        httpd.server_close()
