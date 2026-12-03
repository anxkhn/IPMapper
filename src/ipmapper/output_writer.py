"""Output writer for generating CSV and MMDB files."""

import csv
import json
from datetime import UTC, datetime
from pathlib import Path

from mmdb_writer import MMDBWriter
from netaddr import IPSet

from .countries import get_country_info
from .data_fetcher import calculate_sha256

PACKAGE_VERSION = "1.3.0"


class OutputWriter:
    """Writes processed IP data to various output formats."""

    def __init__(self, output_dir):
        """Initialize output writer.

        Args:
            output_dir: Directory to write output files
        """
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)

    def _write_csv_atomic(self, target_file, entries):
        tmp_file = target_file.with_suffix(".csv.tmp")
        with open(tmp_file, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            for prefix, cc in sorted(entries, key=lambda x: x[0].network_address):
                writer.writerow([str(prefix), cc])
        tmp_file.replace(target_file)

    def write_aggregated_csv_files(self, ipv4_agg_entries, ipv6_agg_entries):
        """Write only aggregated CSV files for performance."""
        print("Writing aggregated CSV files...")

        files_info = {}

        ipv4_agg_file = self.output_dir / "prefixes_ipv4_agg.csv"
        self._write_csv_atomic(ipv4_agg_file, ipv4_agg_entries)

        files_info["prefixes_ipv4_agg.csv"] = {
            "path": str(ipv4_agg_file),
            "size": ipv4_agg_file.stat().st_size,
            "sha256": calculate_sha256(ipv4_agg_file),
            "count": len(ipv4_agg_entries),
        }

        ipv6_agg_file = self.output_dir / "prefixes_ipv6_agg.csv"
        self._write_csv_atomic(ipv6_agg_file, ipv6_agg_entries)

        files_info["prefixes_ipv6_agg.csv"] = {
            "path": str(ipv6_agg_file),
            "size": ipv6_agg_file.stat().st_size,
            "sha256": calculate_sha256(ipv6_agg_file),
            "count": len(ipv6_agg_entries),
        }

        print("  IPv4 aggregated: " + str(len(ipv4_agg_entries)) + " prefixes")
        print("  IPv6 aggregated: " + str(len(ipv6_agg_entries)) + " prefixes")

        return files_info

    def write_mmdb_file(self, ipv4_agg_entries, ipv6_agg_entries):
        """Write MMDB binary file for IP-to-country lookups."""
        print("Writing MMDB file...")

        mmdb_file = self.output_dir / "country.mmdb"
        tmp_mmdb = mmdb_file.with_suffix(".mmdb.tmp")

        writer = MMDBWriter(
            ip_version=6,
            ipv4_compatible=True,
            database_type="IPMapper-Country",
            description={"en": "IP-to-country mapping derived from RIR data"},
        )

        total_entries = 0

        for prefix, country_code in ipv4_agg_entries:
            info = get_country_info(country_code)
            network = IPSet([str(prefix)])
            writer.insert_network(
                network,
                {
                    "country": {
                        "iso_code": country_code,
                        "names": {"en": info["name"]},
                    }
                },
            )
            total_entries += 1

        for prefix, country_code in ipv6_agg_entries:
            info = get_country_info(country_code)
            network = IPSet([str(prefix)])
            writer.insert_network(
                network,
                {
                    "country": {
                        "iso_code": country_code,
                        "names": {"en": info["name"]},
                    }
                },
            )
            total_entries += 1

        writer.to_db_file(str(tmp_mmdb))
        tmp_mmdb.replace(mmdb_file)

        print("  MMDB written: " + str(total_entries) + " networks")

        return {
            "country.mmdb": {
                "path": str(mmdb_file),
                "size": mmdb_file.stat().st_size,
                "sha256": calculate_sha256(mmdb_file),
                "count": total_entries,
            }
        }

    def _serialize_conflicts(self, conflicts):
        """Convert datetime.date objects to ISO strings for JSON serialization."""
        if not conflicts:
            return []
        serialized = []
        for conflict in conflicts:
            serialized.append(
                {
                    "prefix": conflict["prefix"],
                    "entries": [
                        (
                            reg,
                            cc,
                            (
                                date.isoformat()
                                if hasattr(date, "isoformat")
                                else str(date)
                            ),
                        )
                        for reg, cc, date in conflict["entries"]
                    ],
                    "chosen": (
                        conflict["chosen"][0],
                        conflict["chosen"][1],
                        (
                            conflict["chosen"][2].isoformat()
                            if hasattr(conflict["chosen"][2], "isoformat")
                            else str(conflict["chosen"][2])
                        ),
                    ),
                }
            )
        return serialized

    def write_metadata(self, download_metadata, files_info, conflicts=None):
        """Write metadata JSON file."""
        print("Writing metadata...")

        metadata = {
            "generated_timestamp": datetime.now(UTC)
            .isoformat()
            .replace("+00:00", "Z"),
            "generator": "ipmapper",
            "version": PACKAGE_VERSION,
            "license": "MIT",
            "description": "IP-to-country mapping derived from RIR delegated files",
            "sources": download_metadata.get("sources", {}),
            "download_info": {
                "timestamp": download_metadata.get("download_timestamp"),
                "sources_count": len(download_metadata.get("sources", {})),
            },
            "files": files_info,
            "statistics": {
                "total_ipv4_aggregated": files_info.get(
                    "prefixes_ipv4_agg.csv", {}
                ).get("count", 0),
                "total_ipv6_aggregated": files_info.get(
                    "prefixes_ipv6_agg.csv", {}
                ).get("count", 0),
            },
            "conflicts": self._serialize_conflicts(conflicts),
            "usage_note": (
                "This dataset is derived from public RIR delegated files "
                "and inherits their usage terms."
            ),
        }

        metadata["note"] = "Only aggregated prefixes are stored for optimal performance"

        metadata_file = self.output_dir / "metadata.json"
        tmp_meta = metadata_file.with_suffix(".json.tmp")
        with open(tmp_meta, "w", encoding="utf-8") as f:
            json.dump(metadata, f, indent=2)
        tmp_meta.replace(metadata_file)

        files_info["metadata.json"] = {
            "path": str(metadata_file),
            "size": metadata_file.stat().st_size,
            "sha256": calculate_sha256(metadata_file),
            "count": 1,
        }

        print("  Metadata written")
        return metadata
