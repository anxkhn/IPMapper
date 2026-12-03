"""
Fast offline IP-to-country lookup using RIR data.

This library provides sub-microsecond IP-to-country and currency mapping using
official Regional Internet Registry (RIR) delegated files, a compact binary
interval snapshot bundled for air-gapped environments, and an optional built-in
HTTP microservice for internal routing.
"""

__version__ = "2.0.0"

from .aggregator import PrefixAggregator
from .bundle import export_bundle, import_bundle
from .countries import get_country_info
from .data_fetcher import DataFetcher
from .lookup import (
    IPLookup,
    get_country_code_for_ip,
    get_country_currency_for_ip,
    get_country_name_for_ip,
    ipv4_lookup,
    ipv6_lookup,
    lookup,
)
from .output_writer import OutputWriter
from .parser import RIRParser
from .snapshot import IntervalIndex

get_country_name = get_country_name_for_ip
get_country_code = get_country_code_for_ip
get_country_currency = get_country_currency_for_ip

__all__ = [
    "DataFetcher",
    "IPLookup",
    "IntervalIndex",
    "OutputWriter",
    "PrefixAggregator",
    "RIRParser",
    "__version__",
    "export_bundle",
    "get_country_code",
    "get_country_code_for_ip",
    "get_country_currency",
    "get_country_currency_for_ip",
    "get_country_info",
    "get_country_name",
    "get_country_name_for_ip",
    "import_bundle",
    "ipv4_lookup",
    "ipv6_lookup",
    "lookup",
]


def main():
    """Entry point for the CLI."""
    from .cli import cli  # pylint: disable=import-outside-toplevel

    cli()
