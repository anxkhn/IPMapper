"""Safe offline bundle export and import for air-gapped environments."""

import hashlib
import json
import shutil
import tempfile
import zipfile
from datetime import UTC, datetime
from pathlib import Path

from .snapshot import load_snapshot_file

ALLOWED_MEMBERS = frozenset(
    {
        "manifest.json",
        "prefixes.bin.gz",
        "prefixes_ipv4_agg.csv",
        "prefixes_ipv6_agg.csv",
        "metadata.json",
        "country.mmdb",
    }
)
MAX_ARCHIVE_BYTES = 100 * 1024 * 1024  # 100 MiB
MAX_MEMBER_BYTES = 80 * 1024 * 1024  # 80 MiB per member
MAX_TOTAL_EXPANDED = 150 * 1024 * 1024  # 150 MiB total


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def export_bundle(output_zip, data_dir=None) -> dict:
    """Export processed dataset into a self-contained ZIP bundle for air-gapped transfer."""
    root = Path(data_dir) if data_dir else Path.home() / ".ipmapper"
    processed = root / "processed" if (root / "processed").is_dir() else root

    candidates = [
        "prefixes.bin.gz",
        "prefixes_ipv4_agg.csv",
        "prefixes_ipv6_agg.csv",
        "metadata.json",
        "country.mmdb",
    ]
    present = [name for name in candidates if (processed / name).is_file()]
    if "prefixes.bin.gz" not in present and not (
        "prefixes_ipv4_agg.csv" in present and "prefixes_ipv6_agg.csv" in present
    ):
        raise FileNotFoundError(
            f"No exportable IPMapper dataset found in {processed}. Run 'ipmapper update' first."
        )

    manifest = {
        "schema_version": 1,
        "created_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "files": {},
    }
    for name in present:
        p = processed / name
        manifest["files"][name] = {
            "size": p.stat().st_size,
            "sha256": _sha256_file(p),
        }

    out_path = Path(output_zip)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        dir=out_path.parent, prefix=".bundle-", suffix=".zip.tmp", delete=False
    ) as tmp:
        tmp_path = Path(tmp.name)

    try:
        with zipfile.ZipFile(tmp_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("manifest.json", json.dumps(manifest, indent=2))
            for name in present:
                zf.write(processed / name, arcname=name)
        tmp_path.replace(out_path)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink()
        raise

    return manifest


def import_bundle(bundle_zip, data_dir=None) -> dict:
    """Validate and atomically import an offline ZIP bundle into processed dir."""
    bundle_path = Path(bundle_zip)
    if not bundle_path.is_file():
        raise FileNotFoundError(f"Bundle not found: {bundle_path}")
    if bundle_path.stat().st_size > MAX_ARCHIVE_BYTES:
        raise ValueError("Bundle archive exceeds maximum allowed size")

    root = Path(data_dir) if data_dir else Path.home() / ".ipmapper"
    processed = root / "processed"
    processed.mkdir(parents=True, exist_ok=True)

    staging = Path(tempfile.mkdtemp(dir=root, prefix=".import-"))
    try:
        with zipfile.ZipFile(bundle_path, "r") as zf:
            infos = zf.infolist()
            seen_names = set()
            total_written = 0

            for info in infos:
                name = info.filename
                if name in seen_names:
                    raise ValueError(f"Duplicate ZIP member: {name}")
                seen_names.add(name)

                if name not in ALLOWED_MEMBERS or info.is_dir():
                    raise ValueError(f"Disallowed ZIP member: {name}")
                if info.flag_bits & 0x1:
                    raise ValueError(f"Encrypted ZIP member not allowed: {name}")
                # Reject symlinks (Unix mode 0o120000 in upper 16 bits of external_attr)
                if ((info.external_attr >> 16) & 0o170000) == 0o120000:
                    raise ValueError(f"Symlink ZIP member not allowed: {name}")

                dest = staging / name
                member_written = 0
                with zf.open(info, "r") as src, open(dest, "wb") as dst:
                    while True:
                        chunk = src.read(65536)
                        if not chunk:
                            break
                        member_written += len(chunk)
                        total_written += len(chunk)
                        if member_written > MAX_MEMBER_BYTES:
                            raise ValueError(f"Member exceeds size cap: {name}")
                        if total_written > MAX_TOTAL_EXPANDED:
                            raise ValueError("Expanded bundle exceeds total size cap")
                        dst.write(chunk)

        manifest_path = staging / "manifest.json"
        if not manifest_path.is_file():
            raise ValueError("Bundle is missing manifest.json")

        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        schema_ver = manifest.get("schema_version")
        if type(schema_ver) is not int or schema_ver != 1:
            raise ValueError(f"Unsupported bundle schema_version: {schema_ver}")

        files_meta = manifest.get("files", {})
        if not isinstance(files_meta, dict) or not files_meta:
            raise ValueError("Bundle manifest lists no files")

        # Every non-manifest archive member must be listed in manifest["files"]
        extra_members = (seen_names - {"manifest.json"}) - set(files_meta.keys())
        if extra_members:
            raise ValueError(f"Unmanifested ZIP members: {sorted(extra_members)}")

        for name, meta in files_meta.items():
            if name not in ALLOWED_MEMBERS or name == "manifest.json":
                raise ValueError(f"Invalid manifest file entry: {name}")
            if not isinstance(meta, dict):
                raise ValueError(f"Invalid manifest metadata for {name}")  # noqa: TRY004
            fp = staging / name
            if not fp.is_file():
                raise ValueError(f"Manifest file missing from archive: {name}")
            if _sha256_file(fp) != meta.get("sha256"):
                raise ValueError(f"SHA256 mismatch for {name}")

        # Validate dataset presence based on manifest entries (not arbitrary staging files)
        if "prefixes.bin.gz" in files_meta:
            load_snapshot_file(staging / "prefixes.bin.gz")
        elif not (
            "prefixes_ipv4_agg.csv" in files_meta
            and "prefixes_ipv6_agg.csv" in files_meta
        ):
            raise ValueError("Bundle manifest contains neither prefixes.bin.gz nor aggregated CSVs")

        # Activate files into processed dir and remove stale dataset files not in new manifest
        for name in files_meta:
            src_fp = staging / name
            src_fp.chmod(0o644)
            src_fp.replace(processed / name)

        stale_candidates = (ALLOWED_MEMBERS - {"manifest.json"}) | {"prefixes.bin"}
        for stale in stale_candidates - set(files_meta.keys()):
            stale_fp = processed / stale
            if stale_fp.is_file():
                stale_fp.unlink()

        return manifest
    finally:
        shutil.rmtree(staging, ignore_errors=True)
