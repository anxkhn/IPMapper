"""Differential and adversarial fuzzing tests for ipmapper."""

import ipaddress
import random

from ipmapper.countries import get_country_currency, get_country_info, get_country_name
from ipmapper.lookup import IPLookup, RadixNode
from ipmapper.parser import RIRParser


def _naive_lpm(networks, ip_obj):
    best_cc = None
    best_len = -1
    for net, cc in networks:
        if ip_obj in net and net.prefixlen > best_len:
            best_len = net.prefixlen
            best_cc = cc
    return best_cc


def test_fuzz_radix_vs_naive_ipv4():
    rng = random.Random(42)
    codes = ["US", "DE", "JP", "IN", "BR", "AU", "GB", "FR", "ZA", "CA"]

    root = RadixNode()
    networks = {}
    for _ in range(300):
        prefix_len = rng.randint(4, 32)
        ip_int = rng.getrandbits(32)
        net = ipaddress.IPv4Network((ip_int, prefix_len), strict=False)
        cc = rng.choice(codes)
        networks[net] = cc
        root.insert_int(int(net.network_address), net.prefixlen, 32, cc)

    net_list = list(networks.items())
    for _ in range(1000):
        q_int = rng.getrandbits(32)
        q_ip = ipaddress.IPv4Address(q_int)
        expected = _naive_lpm(net_list, q_ip)
        actual = root.lookup_int(q_int, 32)
        assert actual == expected


def test_fuzz_radix_vs_naive_ipv6():
    rng = random.Random(99)
    codes = ["US", "DE", "JP", "IN", "BR"]

    root = RadixNode()
    networks = {}
    for _ in range(200):
        prefix_len = rng.randint(16, 128)
        ip_int = rng.getrandbits(128)
        net = ipaddress.IPv6Network((ip_int, prefix_len), strict=False)
        cc = rng.choice(codes)
        networks[net] = cc
        root.insert_int(int(net.network_address), net.prefixlen, 128, cc)

    net_list = list(networks.items())
    # Query both random addresses and addresses inside inserted prefixes
    for net in list(networks.keys())[:100]:
        q_ip = net.network_address
        assert root.lookup_int(int(q_ip), 128) == _naive_lpm(net_list, q_ip)

    for _ in range(300):
        q_int = rng.getrandbits(128)
        q_ip = ipaddress.IPv6Address(q_int)
        assert root.lookup_int(q_int, 128) == _naive_lpm(net_list, q_ip)


def test_fuzz_adversarial_parser_and_lookup_inputs(tmp_path):
    (tmp_path / "prefixes_ipv4_agg.csv").write_text("8.8.8.0/24,US\n", encoding="utf-8")
    (tmp_path / "prefixes_ipv6_agg.csv").write_text("2001:4860::/32,US\n", encoding="utf-8")

    parser = RIRParser()
    engine = IPLookup(data_dir=tmp_path)

    adversarial_strings = [
        "",
        " ",
        "\x00",
        "|" * 50,
        "a|b|c|d|e|f|g",
        "arin|US|ipv4|999.999.999.999|256|20200101|allocated",
        "arin|US|ipv4|255.255.255.250|1000|20200101|allocated",
        "arin|US|ipv4|1.2.3.4|-5|20200101|allocated",
        "arin|US|ipv4|1.2.3.4|notanint|20200101|allocated",
        "arin|US|ipv6|zzzz::|32|20200101|allocated",
        "arin|US|ipv6|2001:db8::|999|20200101|allocated",
        "arin|12|ipv4|1.2.3.4|256|20200101|allocated",
        "'; DROP TABLE users; --",
        "../../../etc/passwd",
        "A" * 10000,
        "0.0.0.0",
        "255.255.255.255",
        "::",
        "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
    ]

    for s in adversarial_strings:
        parser._parse_line(s, "arin")
        res = engine.lookup_full(s)
        assert isinstance(res, dict)
        assert set(res.keys()) == {"ip", "country_code", "country_name", "currency"}
        assert isinstance(get_country_info(s), dict)
        get_country_name(s)
        get_country_currency(s)

    for bad_obj in [None, 0, -1, 3.14, {}, [], object()]:
        assert engine.lookup_ip(bad_obj) is None
        assert get_country_name(bad_obj) == "Unknown"
        assert get_country_currency(bad_obj) == "Unknown"
