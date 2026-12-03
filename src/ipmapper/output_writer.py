"""Output writer for generating binary snapshots, CSV, and optional MMDB files."""

import csv
import json
import tempfile
from datetime import UTC, datetime
from pathlib import Path

from .countries import get_country_info
from .data_fetcher import calculate_sha256
from .snapshot import build_index_from_entries, write_snapshot_gz

PACKAGE_VERSION = "2.0.0"


class OutputWriter:
    """Writes processed IP data to binary snapshot, CSV, and optional MMDB formats."""

    def __init__(self, output_dir):
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)

    def _write_csv_atomic(self, target_file: Path, entries):
        with tempfile.NamedTemporaryFile(
            mode="w",
            newline="",
            encoding="utf-8",
            dir=self.output_dir,
            prefix=".csv-",
            suffix=".tmp",
            delete=False,
        ) as f:
            tmp_path = Path(f.name)
            writer = csv.writer(f)
            for prefix, cc in sorted(entries, key=lambda x: int(x[0].network_address)):
                writer.writerow([str(prefix), cc])
        tmp_path.replace(target_file)

    def write_aggregated_csv_files(self, ipv4_agg_entries, ipv6_agg_entries):
        """Write aggregated CSV files and the fast binary snapshot."""
        print("Writing aggregated CSV and binary snapshot files...")

        # Build index in memory first so any validation error leaves disk untouched
        index = build_index_from_entries(ipv4_agg_entries, ipv6_agg_entries)
        files_info = {}

        ipv4_agg_file = self.output_dir / "prefixes_ipv4_agg.csv"
        self._write_csv_atomic(ipv4_agg_file, ipv4_agg_entries)
        ipv4_agg_file.chmod(0o644)
        files_info["prefixes_ipv4_agg.csv"] = {
            "path": str(ipv4_agg_file),
            "size": ipv4_agg_file.stat().st_size,
            "sha256": calculate_sha256(ipv4_agg_file),
            "count": len(ipv4_agg_entries),
        }

        ipv6_agg_file = self.output_dir / "prefixes_ipv6_agg.csv"
        self._write_csv_atomic(ipv6_agg_file, ipv6_agg_entries)
        ipv6_agg_file.chmod(0o644)
        files_info["prefixes_ipv6_agg.csv"] = {
            "path": str(ipv6_agg_file),
            "size": ipv6_agg_file.stat().st_size,
            "sha256": calculate_sha256(ipv6_agg_file),
            "count": len(ipv6_agg_entries),
        }

        snap_file = self.output_dir / "prefixes.bin.gz"
        with tempfile.NamedTemporaryFile(
            dir=self.output_dir, prefix=".snap-", suffix=".tmp", delete=False
        ) as tmp:
            tmp_snap = Path(tmp.name)
        try:
            snap_size = write_snapshot_gz(index, tmp_snap)
            tmp_snap.chmod(0o644)
            tmp_snap.replace(snap_file)
        except Exception:
            if tmp_snap.exists():
                tmp_snap.unlink()
            raise

        files_info["prefixes.bin.gz"] = {
            "path": str(snap_file),
            "size": snap_size,
            "sha256": calculate_sha256(snap_file),
            "ipv4_runs": index.ipv4_runs,
            "ipv6_runs": index.ipv6_runs,
        }

        print(f"  IPv4 aggregated: {len(ipv4_agg_entries):,} prefixes ({index.ipv4_runs:,} interval runs)")
        print(f"  IPv6 aggregated: {len(ipv6_agg_entries):,} prefixes ({index.ipv6_runs:,} interval runs)")
        print(f"  Binary snapshot: {snap_size:,} bytes (prefixes.bin.gz)")

        return files_info

    def write_mmdb_file(self, ipv4_agg_entries, ipv6_agg_entries):
        """Write MMDB binary file (requires optional extra: pip install 'ipmapper[mmdb]')."""
        try:
            from mmdb_writer import MMDBWriter
            from netaddr import IPSet
        except ImportError as exc:
            raise ImportError(
                "MMDB generation requires optional dependencies. "
                "Install with: pip install 'ipmapper[mmdb]' or 'ipmapper[full]'"
            ) from exc

        print("Writing MMDB file...")

        mmdb_file = self.output_dir / "country.mmdb"
        with tempfile.NamedTemporaryFile(
            dir=self.output_dir, prefix=".mmdb-", suffix=".tmp", delete=False
        ) as tmp:
            tmp_mmdb = Path(tmp.name)

        try:
            writer = MMDBWriter(
                ip_version=6,
                ipv4_compatible=True,
                database_type="IPMapper-Country",
                description={"en": "IP-to-country mapping derived from RIR data"},
            )

            total_entries = 0
            for prefix, country_code in ipv4_agg_entries:
                info = get_country_info(country_code)
                writer.insert_network(
                    IPSet([str(prefix)]),
                    {"country": {"iso_code": country_code, "names": {"en": info["name"]}}},
                )
                total_entries += 1

            for prefix, country_code in ipv6_agg_entries:
                info = get_country_info(country_code)
                writer.insert_network(
                    IPSet([str(prefix)]),
                    {"country": {"iso_code": country_code, "names": {"en": info["name"]}}},
                )
                total_entries += 1

            writer.to_db_file(str(tmp_mmdb))
            tmp_mmdb.replace(mmdb_file)
        except Exception:
            if tmp_mmdb.exists():
                tmp_mmdb.unlink()
            raise

        print(f"  MMDB written: {total_entries:,} networks")

        return {
            "country.mmdb": {
                "path": str(mmdb_file),
                "size": mmdb_file.stat().st_size,
                "sha256": calculate_sha256(mmdb_file),
                "count": total_entries,
            }
        }

    def _serialize_conflicts(self, conflicts):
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
                            date.isoformat() if hasattr(date, "isoformat") else str(date),
                        )
                        for reg, cc, date in conflict["entries"]
                    ],
                    "chosen": (
                        conflict["chosen"][0],
                        conflict["chosen"][1],
                        conflict["chosen"][2].isoformat()
                        if hasattr(conflict["chosen"][2], "isoformat")
                        else str(conflict["chosen"][2]),
                    ),
                }
            )
        return serialized

    def write_metadata(self, download_metadata, files_info, conflicts=None):
        """Write metadata JSON file atomically."""
        print("Writing metadata...")

        metadata = {
            "generated_timestamp": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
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
                "total_ipv4_aggregated": files_info.get("prefixes_ipv4_agg.csv", {}).get("count", 0),
                "total_ipv6_aggregated": files_info.get("prefixes_ipv6_agg.csv", {}).get("count", 0),
            },
            "conflicts": self._serialize_conflicts(conflicts),
            "usage_note": (
                "This dataset is derived from public RIR delegated files "
                "and inherits their usage terms."
            ),
        }

        metadata_file = self.output_dir / "metadata.json"
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=self.output_dir,
            prefix=".meta-",
            suffix=".tmp",
            delete=False,
        ) as f:
            tmp_meta = Path(f.name)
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
