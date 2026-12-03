"""Unit tests for DataFetcher, OutputWriter, and CLI."""

import csv
import io
import ipaddress
import json
from unittest.mock import MagicMock, patch

import requests
from click.testing import CliRunner

from ipmapper.cli import cli
from ipmapper.data_fetcher import DataFetcher
from ipmapper.output_writer import OutputWriter


def _mock_response(content: bytes, status_code: int = 200):
    resp = MagicMock()
    resp.status_code = status_code
    resp.headers = {"content-length": str(len(content))}
    resp.iter_content.return_value = [content]
    resp.__enter__.return_value = resp
    resp.__exit__.return_value = False
    return resp


def test_data_fetcher_fallback_and_force(tmp_path):
    fetcher = DataFetcher(data_dir=tmp_path)
    target = fetcher.raw_dir / "delegated-apnic-extended-latest"

    # First URL fails, fallback URL succeeds
    fake_session = MagicMock()
    fake_session.get.side_effect = [
        requests.exceptions.ConnectionError("primary down"),
        _mock_response(b"apnic|AU|ipv4|1.0.0.0|256|20110811|allocated\n"),
    ]

    with patch.object(fetcher, "_create_session", return_value=fake_session):
        res = fetcher._download_single(
            "apnic",
            ["https://primary.invalid/a", "https://fallback.example/a"],
            target,
            force=False,
        )

    assert res["status"] == "success"
    assert res["url"] == "https://fallback.example/a"
    assert target.exists()
    assert not target.with_name(target.name + ".part").exists()

    # Without force, skips existing file
    res_skip = fetcher._download_single(
        "apnic", ["https://primary.invalid/a"], target, force=False
    )
    assert res_skip["status"] == "skipped"

    # With force=True, re-downloads cleanly without Range header
    fake_session2 = MagicMock()
    fake_session2.get.return_value = _mock_response(
        b"apnic|JP|ipv4|1.0.0.0|256|20250101|allocated\n"
    )
    with patch.object(fetcher, "_create_session", return_value=fake_session2):
        res_force = fetcher._download_single(
            "apnic", ["https://primary.example/a"], target, force=True
        )

    assert res_force["status"] == "success"
    _, kwargs = fake_session2.get.call_args
    assert kwargs["headers"] == {}
    assert b"apnic|JP|" in target.read_bytes()


def test_output_writer_csv_mmdb_and_metadata(tmp_path):
    writer = OutputWriter(tmp_path)
    v4 = [(ipaddress.IPv4Network("8.8.8.0/24"), "US")]
    v6 = [(ipaddress.IPv6Network("2001:4860::/32"), "US")]

    files_info = writer.write_aggregated_csv_files(v4, v6)
    assert (tmp_path / "prefixes_ipv4_agg.csv").exists()
    assert (tmp_path / "prefixes_ipv6_agg.csv").exists()
    assert files_info["prefixes_ipv4_agg.csv"]["count"] == 1

    mmdb_info = writer.write_mmdb_file(v4, v6)
    assert (tmp_path / "country.mmdb").exists()
    assert mmdb_info["country.mmdb"]["size"] > 0
    files_info.update(mmdb_info)

    meta = writer.write_metadata({"download_timestamp": "2026-01-01T00:00:00Z", "sources": {}}, files_info)
    assert meta["version"] == "2.0.0"
    assert (tmp_path / "metadata.json").exists()


def test_cli_lookup_formats_and_csv_quoting(tmp_path):
    processed = tmp_path / "processed"
    processed.mkdir()
    with open(processed / "prefixes_ipv4_agg.csv", "w", encoding="utf-8") as f:
        f.write("8.8.8.0/24,US\n")
        f.write("102.0.0.0/16,CD\n")
    with open(processed / "prefixes_ipv6_agg.csv", "w", encoding="utf-8") as f:
        f.write("2001:4860::/32,US\n")

    runner = CliRunner()

    # JSON output
    res_json = runner.invoke(
        cli,
        ["lookup", "8.8.8.8", "--country-name", "--currency", "--format", "json", "--data-dir", str(tmp_path)],
    )
    assert res_json.exit_code == 0
    parsed = json.loads(res_json.output)
    assert parsed[0]["country_code"] == "US"
    assert parsed[0]["currency"] == "USD"

    # CSV output properly quotes country name containing a comma
    res_csv = runner.invoke(
        cli,
        ["lookup", "102.0.0.1", "--country-name", "--currency", "--format", "csv", "--data-dir", str(tmp_path)],
    )
    assert res_csv.exit_code == 0
    rows = list(csv.reader(io.StringIO(res_csv.output)))
    assert rows[0] == ["ip", "country_code", "country_name", "currency"]
    assert rows[1] == ["102.0.0.1", "CD", "Congo, Democratic Republic of the", "CDF"]

    # Shortcut commands with --data-dir
    assert runner.invoke(cli, ["country", "8.8.8.8", "--data-dir", str(tmp_path)]).output.strip() == "United States of America"
    assert runner.invoke(cli, ["country_code", "8.8.8.8", "--data-dir", str(tmp_path)]).output.strip() == "US"
    assert runner.invoke(cli, ["currency", "8.8.8.8", "--data-dir", str(tmp_path)]).output.strip() == "USD"

    # Status command
    res_status = runner.invoke(cli, ["status", "--data-dir", str(tmp_path)])
    assert res_status.exit_code == 0
    assert "IPMapper Status" in res_status.output
