"""Unit tests for radix trie and IPLookup."""

import csv
import ipaddress
import threading

import ipmapper
from ipmapper.lookup import IPLookup, RadixNode


def _write_csv(path, rows):
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerows(rows)


def test_radix_node_longest_prefix_match_bits():
    root = RadixNode()
    root.insert("00001000", "US")  # 8.0.0.0/8
    root.insert("0000100000001000", "CA")  # 8.8.0.0/16
    root.insert("00001000000010000000100000001000", "DE")  # 8.8.8.8/32

    assert root.lookup(format(int(ipaddress.IPv4Address("8.1.2.3")), "032b")) == "US"
    assert root.lookup(format(int(ipaddress.IPv4Address("8.8.4.4")), "032b")) == "CA"
    assert root.lookup(format(int(ipaddress.IPv4Address("8.8.8.8")), "032b")) == "DE"
    assert root.lookup(format(int(ipaddress.IPv4Address("1.1.1.1")), "032b")) is None


def test_radix_node_insert_int_and_lookup_int():
    root = RadixNode()
    for cidr, cc in [
        ("0.0.0.0/0", "ZZ"),
        ("10.0.0.0/8", "US"),
        ("10.20.0.0/16", "JP"),
    ]:
        net = ipaddress.IPv4Network(cidr)
        root.insert_int(int(net.network_address), net.prefixlen, 32, cc)

    assert root.lookup_int(int(ipaddress.IPv4Address("10.20.1.5")), 32) == "JP"
    assert root.lookup_int(int(ipaddress.IPv4Address("10.21.1.5")), 32) == "US"
    assert root.lookup_int(int(ipaddress.IPv4Address("99.1.1.1")), 32) == "ZZ"


def test_ip_lookup_full_and_version_hints(tmp_path):
    _write_csv(
        tmp_path / "prefixes_ipv4_agg.csv",
        [
            ("8.8.8.0/24", "US"),
            ("1.1.1.0/24", "AU"),
            ("102.0.0.0/16", "CD"),  # Congo, Democratic Republic of the
        ],
    )
    _write_csv(
        tmp_path / "prefixes_ipv6_agg.csv",
        [
            ("2001:4860:4860::/48", "US"),
            ("2606:4700:4700::/48", "US"),
        ],
    )

    engine = IPLookup(data_dir=tmp_path)
    res = engine.lookup_full("8.8.8.8")
    assert res == {
        "ip": "8.8.8.8",
        "country_code": "US",
        "country_name": "United States of America",
        "currency": "USD",
    }

    # Whitespace stripping
    assert engine.lookup_ip("  1.1.1.1  ") == "AU"

    # IPv6 lookup
    assert engine.lookup_ip("2001:4860:4860::8888") == "US"

    # Version mismatch returns None instead of querying wrong tree
    assert engine.lookup_ip("2001:4860:4860::8888", ip_version="ipv4") is None
    assert engine.lookup_ip("8.8.8.8", ip_version="ipv6") is None
    assert engine.lookup_ip("8.8.8.8", ip_version="invalid") is None

    # IPv4-mapped IPv6 falls back to IPv4 tree
    assert engine.lookup_ip("::ffff:8.8.8.8") == "US"
    assert engine.lookup_ip("::ffff:8.8.8.8", ip_version="ipv4") == "US"

    # Invalid inputs never crash
    for bad in [None, "", "   ", "999.999.999.999", "not-an-ip", 12345, []]:
        assert engine.lookup_ip(bad) is None

    # Batch lookup
    batch = engine.lookup_batch(["8.8.8.8", "1.1.1.1", "invalid"])
    assert [b["country_code"] for b in batch] == ["US", "AU", None]


def test_ip_lookup_reload_resets_trees(tmp_path):
    v4 = tmp_path / "prefixes_ipv4_agg.csv"
    v6 = tmp_path / "prefixes_ipv6_agg.csv"
    _write_csv(v4, [("8.8.8.0/24", "US")])
    _write_csv(v6, [])

    engine = IPLookup(data_dir=tmp_path)
    assert engine.lookup_ip("8.8.8.8") == "US"

    # Replace data and reload
    _write_csv(v4, [("1.1.1.0/24", "AU")])
    assert engine.load_data() is True
    assert engine.lookup_ip("8.8.8.8") is None
    assert engine.lookup_ip("1.1.1.1") == "AU"


def test_ip_lookup_thread_safety(tmp_path):
    _write_csv(tmp_path / "prefixes_ipv4_agg.csv", [("8.8.8.0/24", "US")])
    _write_csv(tmp_path / "prefixes_ipv6_agg.csv", [("2001:4860::/32", "US")])

    engine = IPLookup(data_dir=tmp_path)
    errors = []

    def worker():
        try:
            for _ in range(100):
                assert engine.lookup_ip("8.8.8.8") == "US"
                assert engine.lookup_ip("2001:4860::1") == "US"
        except (AssertionError, RuntimeError, ValueError, OSError) as exc:
            errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert errors == []


def test_public_api_aliases_exist():
    assert callable(ipmapper.get_country_name)
    assert callable(ipmapper.get_country_code)
    assert callable(ipmapper.get_country_currency)
    assert ipmapper.get_country_name is ipmapper.get_country_name_for_ip
    assert ipmapper.get_country_code is ipmapper.get_country_code_for_ip
    assert ipmapper.get_country_currency is ipmapper.get_country_currency_for_ip
