"""Data fetcher for downloading RIR delegated files."""

import hashlib
import json
import shutil
import tempfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, datetime
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from tqdm import tqdm
from urllib3.util import Retry

RIR_SOURCES = {
    "apnic": [
        "https://ftp.apnic.net/stats/apnic/delegated-apnic-extended-latest",
        "https://ftp.ripe.net/pub/stats/apnic/delegated-apnic-extended-latest",
    ],
    "arin": [
        "https://ftp.arin.net/pub/stats/arin/delegated-arin-extended-latest",
        "https://ftp.ripe.net/pub/stats/arin/delegated-arin-extended-latest",
        "https://ftp.apnic.net/stats/arin/delegated-arin-extended-latest",
    ],
    "ripe": [
        "https://ftp.ripe.net/pub/stats/ripencc/delegated-ripencc-extended-latest",
        "https://ftp.apnic.net/stats/ripe-ncc/delegated-ripencc-extended-latest",
        "https://ftp.lacnic.net/pub/stats/ripencc/delegated-ripencc-extended-latest",
    ],
    "lacnic": [
        "https://ftp.lacnic.net/pub/stats/lacnic/delegated-lacnic-extended-latest",
        "https://ftp.ripe.net/pub/stats/lacnic/delegated-lacnic-extended-latest",
    ],
    "afrinic": [
        "https://ftp.afrinic.net/stats/afrinic/delegated-afrinic-extended-latest",
        "https://ftp.ripe.net/pub/stats/afrinic/delegated-afrinic-extended-latest",
        "https://ftp.apnic.net/stats/afrinic/delegated-afrinic-extended-latest",
    ],
}

MAX_DOWNLOAD_BYTES = 100 * 1024 * 1024  # 100 MiB safety cap per RIR file


def calculate_sha256(filepath):
    """Calculate SHA256 hash of a file."""
    hash_sha256 = hashlib.sha256()
    with open(filepath, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            hash_sha256.update(chunk)
    return hash_sha256.hexdigest()


class DataFetcher:
    """Fetches RIR data files and manages caching."""

    MAX_RETRIES = 3
    RETRY_BACKOFF = 1.0
    TIMEOUT = (10, 60)
    MAX_WORKERS = 5
    CHUNK_SIZE = 16384
    USER_AGENT = "ipmapper/2.0.0 (+https://github.com/anxkhn/IPMapper)"

    def __init__(self, data_dir=None):
        if data_dir is None:
            data_dir = Path.home() / ".ipmapper"

        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.raw_dir = self.data_dir / "raw"
        self.raw_dir.mkdir(parents=True, exist_ok=True)
        self.processed_dir = self.data_dir / "processed"
        self.processed_dir.mkdir(parents=True, exist_ok=True)

    def _create_session(self):
        session = requests.Session()
        session.headers.update({"User-Agent": self.USER_AGENT})
        retry = Retry(
            total=self.MAX_RETRIES,
            backoff_factor=self.RETRY_BACKOFF,
            status_forcelist=[500, 502, 503, 504],
            allowed_methods=["GET", "HEAD"],
        )
        adapter = HTTPAdapter(max_retries=retry, pool_connections=10, pool_maxsize=10)
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        return session

    def _download_file(self, session, url, filepath: Path, description=None, resume=False):
        """Download a file atomically into an unpredictable temp file with size cap."""
        with tempfile.NamedTemporaryFile(
            dir=filepath.parent, prefix=".dl-", suffix=".part", delete=False
        ) as tmp:
            part_path = Path(tmp.name)

        try:
            with session.get(
                url,
                stream=True,
                headers={},
                timeout=self.TIMEOUT,
                verify=True,
            ) as response:
                response.raise_for_status()
                try:
                    total_size = int(response.headers.get("content-length", 0) or 0)
                except ValueError:
                    total_size = 0
                if total_size > MAX_DOWNLOAD_BYTES:
                    raise requests.exceptions.RequestException("Remote file exceeds size cap")

                desc = description or f"Downloading {filepath.name}"
                written = 0
                with (
                    open(part_path, "wb") as f,
                    tqdm(
                        desc=desc,
                        total=total_size or None,
                        unit="B",
                        unit_scale=True,
                        unit_divisor=1024,
                    ) as pbar,
                ):
                    for chunk in response.iter_content(chunk_size=self.CHUNK_SIZE):
                        if chunk:
                            written += len(chunk)
                            if written > MAX_DOWNLOAD_BYTES:
                                raise requests.exceptions.RequestException(
                                    "Downloaded bytes exceeded safety cap"
                                )
                            f.write(chunk)
                            pbar.update(len(chunk))

            if written == 0:
                raise requests.exceptions.RequestException("Empty response from RIR server")

            part_path.replace(filepath)
            return True

        except Exception:
            if part_path.exists():
                part_path.unlink()
            raise

    def _download_single(self, rir_name, urls, filepath: Path, force=False):
        """Download a single RIR file with mirror fallback using a dedicated session."""
        if not force and filepath.exists() and filepath.stat().st_size > 0:
            return {
                "rir": rir_name,
                "status": "skipped",
                "url": urls[0],
                "message": rir_name.upper() + " data already exists",
            }

        session = self._create_session()
        last_error = None
        try:
            for try_url in urls:
                try:
                    self._download_file(
                        session,
                        try_url,
                        filepath,
                        "Downloading " + rir_name.upper(),
                    )
                    return {"rir": rir_name, "status": "success", "url": try_url}
                except requests.exceptions.RequestException as e:
                    last_error = e
                    continue
        finally:
            session.close()

        return {
            "rir": rir_name,
            "status": "failed",
            "error": str(last_error),
        }

    def download_rir_data(self, force=False):
        """Download all RIR delegated files in parallel."""
        metadata = {
            "download_timestamp": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            "sources": {},
            "files": {},
        }

        print("Downloading RIR delegated files...")
        results = {}

        with ThreadPoolExecutor(max_workers=self.MAX_WORKERS) as executor:
            futures = {}
            for rir_name, urls in RIR_SOURCES.items():
                filepath = self.raw_dir / f"delegated-{rir_name}-extended-latest"
                future = executor.submit(
                    self._download_single, rir_name, urls, filepath, force
                )
                futures[future] = rir_name

            for future in as_completed(futures):
                rir_name = futures[future]
                try:
                    result = future.result()
                    results[rir_name] = result
                    if result["status"] == "skipped":
                        print("\n" + result["message"] + ", skipping...")
                    elif result["status"] == "failed":
                        print("\nFailed to download " + rir_name.upper() + ", skipping...")
                except requests.exceptions.RequestException as e:
                    print("\nError downloading " + rir_name.upper() + ": " + str(e))
                    results[rir_name] = {
                        "rir": rir_name,
                        "status": "error",
                        "error": str(e),
                    }

        for rir_name, rir_urls in RIR_SOURCES.items():
            filepath = self.raw_dir / f"delegated-{rir_name}-extended-latest"
            if not filepath.exists():
                continue

            file_size = filepath.stat().st_size
            file_hash = calculate_sha256(filepath)
            used_url = results.get(rir_name, {}).get("url") or rir_urls[0]

            metadata["sources"][rir_name] = {
                "url": used_url,
                "file_path": str(filepath),
                "file_size": file_size,
                "sha256": file_hash,
            }
            print(f"  {rir_name.upper()}: {file_size:,} bytes (SHA256: {file_hash[:16]}...)")

        if len(metadata["sources"]) < len(RIR_SOURCES):
            missing = sorted(set(RIR_SOURCES.keys()) - set(metadata["sources"].keys()))
            raise RuntimeError(
                f"Incomplete RIR download (missing: {', '.join(missing)}). "
                "Existing processed dataset was not overwritten."
            )

        metadata_file = self.data_dir / "download_metadata.json"
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=self.data_dir,
            prefix=".dlmeta-",
            suffix=".tmp",
            delete=False,
        ) as f:
            tmp_meta = Path(f.name)
            json.dump(metadata, f, indent=2)
        tmp_meta.replace(metadata_file)

        print("\nRIR data download complete")
        print("Data stored in: " + str(self.data_dir))
        return metadata

    def get_data_files(self):
        files = {}
        for rir_name in RIR_SOURCES:
            filepath = self.raw_dir / f"delegated-{rir_name}-extended-latest"
            if filepath.exists():
                files[rir_name] = filepath
        return files

    def is_data_available(self):
        return len(self.get_data_files()) == len(RIR_SOURCES)

    def get_metadata(self):
        metadata_file = self.data_dir / "download_metadata.json"
        if metadata_file.exists():
            with open(metadata_file, encoding="utf-8") as f:
                return json.load(f)
        return None

    def cleanup_raw_data(self):
        if self.raw_dir.exists():
            try:
                shutil.rmtree(self.raw_dir)
                print("Cleaned up raw data directory: " + str(self.raw_dir))
            except OSError as e:
                print("Warning: Failed to cleanup raw data: " + str(e))
