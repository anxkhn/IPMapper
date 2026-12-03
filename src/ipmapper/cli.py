"""Command-line interface for ipmapper."""

import csv
import io
import json
import sys
import time
from pathlib import Path

import click

from . import __version__
from .aggregator import PrefixAggregator
from .bundle import export_bundle, import_bundle
from .data_fetcher import DataFetcher
from .lookup import IPLookup
from .output_writer import OutputWriter
from .parser import RIRParser
from .server import DEFAULT_WORKERS, create_server


def _get_engine(data_dir=None):
    if data_dir:
        return IPLookup(Path(data_dir) / "processed")
    return IPLookup()


@click.group()
@click.version_option(version=__version__)
def cli():
    """Fast offline IP-to-country lookup using RIR data."""


@cli.command()
@click.option("--force", is_flag=True, help="Force re-download even if data exists")
@click.option("--mmdb", is_flag=True, help="Generate MMDB binary database file")
@click.option("--data-dir", type=click.Path(), help="Custom data directory")
def update(force, mmdb, data_dir):
    """Download and process RIR data."""
    try:
        start_time = time.time()

        fetcher = DataFetcher(data_dir)
        parser = RIRParser()
        aggregator = PrefixAggregator()
        writer = OutputWriter(fetcher.processed_dir)

        download_metadata = fetcher.download_rir_data(force=force)

        click.echo("\nParsing RIR files...")
        rir_files = fetcher.get_data_files()
        if not rir_files:
            raise RuntimeError("No RIR files available to parse.")

        all_entries = parser.parse_all_files(rir_files)
        deduplicated_entries, conflicts = parser.deduplicate_entries(all_entries)
        ipv4_entries, ipv6_entries = parser.separate_by_type(deduplicated_entries)

        click.echo("\nAggregating prefixes...")
        ipv4_agg = aggregator.aggregate_entries(ipv4_entries)
        ipv6_agg = aggregator.aggregate_entries(ipv6_entries)

        ipv4_agg_entries = [(p, cc) for p, cc in ipv4_agg if p.version == 4]
        ipv6_agg_entries = [(p, cc) for p, cc in ipv6_agg if p.version == 6]

        click.echo("\nWriting output files...")
        files_info = writer.write_aggregated_csv_files(
            ipv4_agg_entries, ipv6_agg_entries
        )

        if mmdb:
            mmdb_info = writer.write_mmdb_file(ipv4_agg_entries, ipv6_agg_entries)
            files_info.update(mmdb_info)

        writer.write_metadata(download_metadata, files_info, conflicts)

        click.echo("Cleaning up raw data...")
        fetcher.cleanup_raw_data()

        elapsed = time.time() - start_time
        click.echo(f"\nUpdate completed in {elapsed:.1f}s")
        click.echo(f"Data directory: {fetcher.data_dir}")

    except (OSError, ValueError, RuntimeError, ImportError) as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


@cli.command(name="lookup")
@click.argument("ips", nargs=-1, required=True)
@click.option(
    "--format",
    "output_format",
    type=click.Choice(["table", "json", "csv"]),
    default="table",
    help="Output format",
)
@click.option("--country-name", is_flag=True, help="Include country names")
@click.option("--currency", is_flag=True, help="Include currency codes")
@click.option(
    "--ip-version",
    type=click.Choice(["ipv4", "ipv6"]),
    default=None,
    help="Restrict lookup to IPv4 or IPv6",
)
@click.option("--data-dir", type=click.Path(), help="Custom data directory")
def lookup_cmd(ips, output_format, country_name, currency, ip_version, data_dir):
    """Look up country information for IP addresses."""
    try:
        lookup_engine = _get_engine(data_dir)

        results = []
        for ip in ips:
            result = lookup_engine.lookup_full(ip, ip_version=ip_version)
            filtered_result = {
                "ip": result["ip"],
                "country_code": result["country_code"],
            }
            if country_name:
                filtered_result["country_name"] = result["country_name"]
            if currency:
                filtered_result["currency"] = result["currency"]
            results.append(filtered_result)

        _output_results(results, output_format)

    except (OSError, ValueError) as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


def _output_results(results, output_format):
    if output_format == "json":
        click.echo(json.dumps(results, indent=2))
    elif output_format == "csv":
        _output_csv(results)
    else:
        _output_table(results)


def _output_csv(results):
    if not results:
        return
    headers = list(results[0].keys())
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(headers)
    for result in results:
        writer.writerow(["" if result.get(h) is None else result.get(h) for h in headers])
    click.echo(buf.getvalue().rstrip("\n"))


def _output_table(results):
    if not results:
        click.echo("No results found.")
        return

    headers = list(results[0].keys())
    col_widths = []
    for h in headers:
        max_val_len = max(len(str(result.get(h, ""))) for result in results)
        col_widths.append(max(len(h), max_val_len))

    header_line = " | ".join(h.ljust(w) for h, w in zip(headers, col_widths))
    separator = "-+-".join("-" * w for w in col_widths)

    click.echo(header_line)
    click.echo(separator)

    for result in results:
        row_line = " | ".join(
            str(result.get(h, "")).ljust(w) for h, w in zip(headers, col_widths)
        )
        click.echo(row_line)


@cli.command()
@click.option("--data-dir", type=click.Path(), help="Custom data directory")
def status(data_dir):
    """Show status of active and local datasets without creating directories."""
    try:
        root = Path(data_dir) if data_dir else Path.home() / ".ipmapper"
        processed_dir = root / "processed"
        engine = _get_engine(data_dir)
        loaded = engine.load_data()

        click.echo("IPMapper Status")
        click.echo("=" * 50)
        click.echo(f"Active dataset source: {engine.dataset_source or 'none'}")
        if loaded and engine.index is not None:
            click.echo(f"IPv4 interval runs:    {engine.index.ipv4_runs:,}")
            click.echo(f"IPv6 interval runs:    {engine.index.ipv6_runs:,}")
        click.echo(f"Local data directory:  {root} ({'exists' if root.exists() else 'not created'})")

        processed_files = [
            "prefixes.bin.gz",
            "prefixes_ipv4_agg.csv",
            "prefixes_ipv6_agg.csv",
            "country.mmdb",
            "metadata.json",
        ]
        click.echo("\nLocal processed files:")
        for filename in processed_files:
            filepath = processed_dir / filename
            if filepath.is_file():
                click.echo(f"  [OK] {filename}: {filepath.stat().st_size:,} bytes")
            else:
                click.echo(f"  [MISSING] {filename}")

        meta_file = processed_dir / "metadata.json"
        if meta_file.is_file():
            meta = json.loads(meta_file.read_text(encoding="utf-8"))
            click.echo(f"\nLast update: {meta.get('generated_timestamp', 'Unknown')}")

    except (OSError, ValueError, json.JSONDecodeError) as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


@cli.command(name="export-bundle")
@click.argument("output_zip", type=click.Path())
@click.option("--data-dir", type=click.Path(), help="Custom data directory")
def export_bundle_cmd(output_zip, data_dir):
    """Export processed dataset as a verified ZIP bundle for air-gapped transfer."""
    try:
        manifest = export_bundle(output_zip, data_dir=data_dir)
        click.echo(f"Exported {len(manifest['files'])} files to {output_zip}")
    except (OSError, ValueError, FileNotFoundError) as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


@cli.command(name="import-bundle")
@click.argument("bundle_zip", type=click.Path(exists=True))
@click.option("--data-dir", type=click.Path(), help="Custom data directory")
def import_bundle_cmd(bundle_zip, data_dir):
    """Verify and atomically import an offline ZIP bundle."""
    try:
        manifest = import_bundle(bundle_zip, data_dir=data_dir)
        click.echo(f"Imported {len(manifest['files'])} verified files from {bundle_zip}")
    except (OSError, ValueError, FileNotFoundError) as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


@cli.command()
@click.option("--host", default="127.0.0.1", show_default=True, help="Bind address (loopback by default)")
@click.option("--port", default=8080, show_default=True, type=int, help="TCP port")
@click.option("--workers", default=DEFAULT_WORKERS, show_default=True, type=int, help="Max concurrent worker threads")
@click.option("--data-dir", type=click.Path(), help="Custom data directory")
def serve(host, port, workers, data_dir):
    """Run a lightweight internal HTTP JSON microservice for IP lookups."""
    try:
        processed = Path(data_dir) / "processed" if data_dir else None
        httpd = create_server(host=host, port=port, data_dir=processed, workers=workers)
        click.echo(
            f"IPMapper HTTP service listening on http://{host}:{port} "
            f"(source={httpd.engine.dataset_source}, workers={workers})"
        )
        click.echo("Endpoints: GET /lookup/<ip>, GET /lookup?ip=<ip>, POST /batch, GET /health, GET /stats")
        try:
            httpd.serve_forever()
        except KeyboardInterrupt:
            click.echo("\nShutting down...")
        finally:
            httpd.server_close()
    except (OSError, ValueError, RuntimeError) as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


@cli.command()
@click.argument("ip")
@click.option("--data-dir", type=click.Path(), help="Custom data directory")
def country(ip, data_dir):
    """Get country name for an IP address."""
    try:
        result = _get_engine(data_dir).lookup_full(ip).get("country_name")
        click.echo(result or "Unknown")
    except ValueError as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


@cli.command(name="country_code")
@click.argument("ip")
@click.option("--data-dir", type=click.Path(), help="Custom data directory")
def country_code_cmd(ip, data_dir):
    """Get country code for an IP address."""
    try:
        result = _get_engine(data_dir).lookup_full(ip).get("country_code")
        click.echo(result or "Unknown")
    except ValueError as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


@cli.command(name="currency")
@click.argument("ip")
@click.option("--data-dir", type=click.Path(), help="Custom data directory")
def currency_cmd(ip, data_dir):
    """Get currency for an IP address (shortcut)."""
    try:
        result = _get_engine(data_dir).lookup_full(ip).get("currency")
        click.echo(result or "Unknown")
    except ValueError as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


if __name__ == "__main__":
    cli()
