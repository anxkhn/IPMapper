"""
Fast offline IP-to-country lookup using RIR data.

This library provides IP-to-country mapping using data from
Regional Internet Registries (RIRs). It supports both IPv4 and
IPv6 lookups with country names and currency information.
"""

__version__ = "1.3.0"

from .aggregator import PrefixAggregator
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

get_country_name = get_country_name_for_ip
get_country_code = get_country_code_for_ip
get_country_currency = get_country_currency_for_ip

__all__ = [
    "DataFetcher",
    "IPLookup",
    "OutputWriter",
    "PrefixAggregator",
    "RIRParser",
    "__version__",
    "get_country_code",
    "get_country_code_for_ip",
    "get_country_currency",
    "get_country_currency_for_ip",
    "get_country_info",
    "get_country_name",
    "get_country_name_for_ip",
    "ipv4_lookup",
    "ipv6_lookup",
    "lookup",
]


def main():
    """Entry point for the CLI."""
    from .cli import cli  # pylint: disable=import-outside-toplevel

    cli()
