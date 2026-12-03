"""Unit tests for RIRParser and PrefixAggregator."""

import ipaddress
from datetime import date

from ipmapper.aggregator import PrefixAggregator
from ipmapper.parser import RIREntry, RIRParser


def test_ipv4_to_cidrs_edge_cases():
    parser = RIRParser()

    # Exact power of 2
    assert parser._ipv4_to_cidrs("1.0.0.0", 256) == [ipaddress.IPv4Network("1.0.0.0/24")]

    # Non-power-of-2 count splits into exact minimal CIDRs
    cidrs = parser._ipv4_to_cidrs("1.0.0.0", 768)
    assert cidrs == [
        ipaddress.IPv4Network("1.0.0.0/23"),
        ipaddress.IPv4Network("1.0.2.0/24"),
    ]

    # Single host
    assert parser._ipv4_to_cidrs("255.255.255.255", 1) == [
        ipaddress.IPv4Network("255.255.255.255/32")
    ]

    # Invalid / overflow counts return empty
    assert parser._ipv4_to_cidrs("255.255.255.255", 2) == []
    assert parser._ipv4_to_cidrs("1.0.0.0", 0) == []
    assert parser._ipv4_to_cidrs("1.0.0.0", -10) == []
    assert parser._ipv4_to_cidrs("1.0.0.0", True) == []


def test_parse_line_filtering_and_validation():
    parser = RIRParser()

    # Valid IPv4 allocated
    entries = parser._parse_line("apnic|AU|ipv4|1.0.0.0|256|20110811|allocated", "apnic")
    assert len(entries) == 1
    assert entries[0].cc == "AU"
    assert entries[0].prefix == ipaddress.IPv4Network("1.0.0.0/24")
    assert entries[0].date == date(2011, 8, 11)

    # Valid IPv6 assigned
    entries_v6 = parser._parse_line(
        "arin|US|ipv6|2001:4860::|32|20050314|assigned", "arin"
    )
    assert len(entries_v6) == 1
    assert entries_v6[0].prefix == ipaddress.IPv6Network("2001:4860::/32")

    # Filtered out: comments, summary lines, ASN, reserved/available, empty/bad CC, bad prefix
    assert parser._parse_line("# comment", "arin") is None
    assert parser._parse_line("arin|*|ipv4|*|12345|summary", "arin") is None
    assert parser._parse_line("arin||ipv4|1.0.0.0|256|20200101|allocated", "arin") is None
    assert parser._parse_line("arin|USA|ipv4|1.0.0.0|256|20200101|allocated", "arin") is None
    assert parser._parse_line("arin|US|asn|15169|1|20000330|allocated", "arin") is None
    assert parser._parse_line("arin|US|ipv4|1.0.0.0|256|20200101|available", "arin") is None
    assert parser._parse_line("arin|US|ipv6|2001:4860::|129|20200101|allocated", "arin") is None
    assert parser._parse_line("arin|US|ipv6|2001:4860::|-1|20200101|allocated", "arin") is None


def test_deduplicate_entries_prefers_newest_then_lexicographically_first():
    parser = RIRParser()
    net = ipaddress.IPv4Network("198.51.100.0/24")

    e1 = RIREntry("ripe", "DE", "ipv4", "198.51.100.0", "256", date(2020, 1, 1), "allocated", net)
    e2 = RIREntry("arin", "US", "ipv4", "198.51.100.0", "256", date(2024, 5, 1), "allocated", net)
    dedup, conflicts = parser.deduplicate_entries([e1, e2])
    assert len(dedup) == 1
    assert dedup[0].cc == "US"
    assert len(conflicts) == 1

    # Tie on date: lexicographically first registry ("afrinic" < "ripe") wins
    e3 = RIREntry("ripe", "DE", "ipv4", "198.51.100.0", "256", date(2024, 5, 1), "allocated", net)
    e4 = RIREntry("afrinic", "ZA", "ipv4", "198.51.100.0", "256", date(2024, 5, 1), "allocated", net)
    dedup2, _ = parser.deduplicate_entries([e3, e4])
    assert dedup2[0].registry == "afrinic"
    assert dedup2[0].cc == "ZA"


def test_aggregator_merges_adjacent_same_country_only():
    agg = PrefixAggregator()
    pairs = [
        (ipaddress.IPv4Network("1.0.0.0/24"), "AU"),
        (ipaddress.IPv4Network("1.0.1.0/24"), "AU"),
        (ipaddress.IPv4Network("1.0.2.0/24"), "US"),
        (ipaddress.IPv4Network("1.0.3.0/24"), "US"),
    ]
    result = agg.aggregate_prefixes(pairs)
    assert result == [
        (ipaddress.IPv4Network("1.0.0.0/23"), "AU"),
        (ipaddress.IPv4Network("1.0.2.0/23"), "US"),
    ]
    assert agg.aggregate_prefixes([]) == []
