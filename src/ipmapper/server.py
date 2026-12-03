"""Zero-dependency HTTP microservice for internal IP geolocation routing."""

import ipaddress
import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, unquote, urlparse

from . import __version__
from .lookup import IPLookup

MAX_BODY_BYTES = 64 * 1024  # 64 KiB
MAX_BATCH_SIZE = 1000
MAX_TARGET_LEN = 256
SOCKET_TIMEOUT_SECS = 5.0
DEFAULT_WORKERS = 16


def _validate_literal_ip(raw: str) -> str:
    """Strictly validate a literal IPv4 or IPv6 address (no scope IDs, CIDRs, or whitespace)."""
    if not isinstance(raw, str) or not raw or len(raw) > 64:
        raise ValueError("Invalid IP address")
    if any(ch.isspace() or ord(ch) < 32 or ch in "%/" for ch in raw):
        raise ValueError("Invalid IP address")
    ipaddress.ip_address(raw)
    return raw


class BoundedHTTPServer(HTTPServer):
    """HTTPServer dispatching requests onto a bounded ThreadPoolExecutor with queue cap."""

    allow_reuse_address = True

    def __init__(self, server_address, handler_cls, engine: IPLookup, max_workers: int = DEFAULT_WORKERS):
        if ":" in server_address[0]:
            import socket

            self.address_family = socket.AF_INET6
        super().__init__(server_address, handler_cls)
        self.engine = engine
        self.started_at = time.time()
        self._stats_lock = threading.Lock()
        self.stats = {"requests": 0, "lookups": 0, "errors": 0}
        self._pool = ThreadPoolExecutor(max_workers=max_workers)
        self._slots = threading.BoundedSemaphore(max_workers * 4)

    def process_request(self, request, client_address):
        if not self._slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            self._pool.submit(self._handle_threaded, request, client_address)
        except RuntimeError:
            self._slots.release()
            self.shutdown_request(request)

    def _handle_threaded(self, request, client_address):
        try:
            request.settimeout(SOCKET_TIMEOUT_SECS)
            self.finish_request(request, client_address)
        except OSError:
            pass
        finally:
            self.shutdown_request(request)
            self._slots.release()

    def server_close(self):
        super().server_close()
        self._pool.shutdown(wait=False)

    def record(self, lookups=0, error=False):
        with self._stats_lock:
            self.stats["requests"] += 1
            self.stats["lookups"] += lookups
            if error:
                self.stats["errors"] += 1

    def snapshot_stats(self):
        with self._stats_lock:
            return dict(self.stats)


class IPMapperHandler(BaseHTTPRequestHandler):
    """Minimal, strict JSON API handler for internal IP lookups."""

    protocol_version = "HTTP/1.1"
    server_version = f"ipmapper/{__version__}"
    sys_version = ""

    def log_message(self, format, *args):
        # Suppress default stderr logging of submitted IPs
        return

    def _send_json(self, status: int, payload: dict):
        body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)
        self.close_connection = True

    def do_GET(self):
        if len(self.path) > MAX_TARGET_LEN:
            self.server.record(error=True)
            self._send_json(HTTPStatus.REQUEST_URI_TOO_LONG, {"error": "Request URI too long"})
            return

        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"

        if path == "/health":
            self.server.record()
            self._send_json(
                HTTPStatus.OK,
                {
                    "status": "ok",
                    "version": __version__,
                    "loaded": self.server.engine.loaded,
                    "source": self.server.engine.dataset_source,
                },
            )
            return

        if path == "/stats":
            self.server.record()
            idx = self.server.engine.index
            snap = self.server.snapshot_stats()
            self._send_json(
                HTTPStatus.OK,
                {
                    "uptime_seconds": round(time.time() - self.server.started_at, 1),
                    "source": self.server.engine.dataset_source,
                    "ipv4_runs": idx.ipv4_runs if idx else 0,
                    "ipv6_runs": idx.ipv6_runs if idx else 0,
                    "requests": snap["requests"],
                    "lookups": snap["lookups"],
                    "errors": snap["errors"],
                },
            )
            return

        if path == "/lookup":
            qs = parse_qs(parsed.query, keep_blank_values=True)
            if set(qs.keys()) != {"ip"} or len(qs["ip"]) != 1:
                self.server.record(error=True)
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Expected single 'ip' query parameter"})
                return
            self._handle_single_lookup(qs["ip"][0])
            return

        if path.startswith("/lookup/"):
            raw_ip = unquote(path[len("/lookup/") :])
            self._handle_single_lookup(raw_ip)
            return

        self.server.record(error=True)
        self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})

    def _handle_single_lookup(self, raw_ip: str):
        try:
            ip_str = _validate_literal_ip(raw_ip)
        except ValueError:
            self.server.record(error=True)
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Invalid IP address"})
            return

        result = self.server.engine.lookup_full(ip_str)
        self.server.record(lookups=1)
        self._send_json(HTTPStatus.OK, result)

    def do_POST(self):
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        if path != "/batch":
            self.server.record(error=True)
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})
            return

        if any(k.lower() == "transfer-encoding" for k in self.headers):
            self.server.record(error=True)
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Transfer-Encoding not supported"})
            return

        cl_values = self.headers.get_all("Content-Length")
        if not cl_values or len(cl_values) != 1:
            self.server.record(error=True)
            self._send_json(HTTPStatus.LENGTH_REQUIRED, {"error": "Single Content-Length header required"})
            return

        cl_raw = cl_values[0].strip()
        if not cl_raw or not cl_raw.isascii() or not cl_raw.isdigit():
            self.server.record(error=True)
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Invalid Content-Length"})
            return

        length = int(cl_raw)
        if length > MAX_BODY_BYTES:
            self.server.record(error=True)
            self._send_json(HTTPStatus.REQUEST_ENTITY_TOO_LARGE, {"error": "Request body too large"})
            return

        ctype = (self.headers.get("Content-Type") or "").split(";")[0].strip().lower()
        if ctype != "application/json":
            self.server.record(error=True)
            self._send_json(HTTPStatus.UNSUPPORTED_MEDIA_TYPE, {"error": "Content-Type must be application/json"})
            return

        raw_body = self.rfile.read(length)
        if len(raw_body) != length:
            self.server.record(error=True)
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Truncated request body"})
            return

        try:
            payload = json.loads(raw_body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError, RecursionError):
            self.server.record(error=True)
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Invalid JSON body"})
            return

        ips = payload.get("ips") if isinstance(payload, dict) else None
        if not isinstance(ips, list) or len(ips) > MAX_BATCH_SIZE:
            self.server.record(error=True)
            self._send_json(
                HTTPStatus.BAD_REQUEST,
                {"error": f"Expected JSON object with 'ips' list (max {MAX_BATCH_SIZE})"},
            )
            return

        validated = []
        for item in ips:
            try:
                validated.append(_validate_literal_ip(item))
            except ValueError:
                self.server.record(error=True)
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Batch contains an invalid IP address"})
                return

        results = self.server.engine.lookup_batch(validated)
        self.server.record(lookups=len(validated))
        self._send_json(HTTPStatus.OK, {"results": results})


def create_server(host: str = "127.0.0.1", port: int = 8080, data_dir=None, workers: int = DEFAULT_WORKERS):
    """Preload the lookup engine and create a ready-to-serve BoundedHTTPServer."""
    engine = IPLookup(data_dir=data_dir)
    if not engine.load_data():
        raise RuntimeError("No IPMapper dataset available to serve. Run 'ipmapper update' first.")
    return BoundedHTTPServer((host, port), IPMapperHandler, engine=engine, max_workers=workers)
