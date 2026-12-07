"""Standard-library ThreadingHTTPServer exposing barge_lock_index JSON endpoints."""

from __future__ import annotations

import json
import os
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

from barge_lock_index import BargeLockPipeline
from barge_lock_index.core import BadPayloadError, LockIndexError

REGISTERED_ROUTES: list[dict[str, str]] = [
    {"method": "GET", "path": "/healthz", "summary": "Liveness and WAL state probe"},
    {"method": "GET", "path": "/routes", "summary": "List registered HTTP routes"},
    {"method": "POST", "path": "/api/lock/delta", "summary": "Ingest chamber deltas and commit grid segment"},
    {"method": "POST", "path": "/api/lock/revoke", "summary": "Issue low-water closure tombstone"},
    {"method": "POST", "path": "/api/lock/gen/switch", "summary": "Optimistic-locked generation switch"},
    {"method": "POST", "path": "/api/lock/gen/rollback", "summary": "Rollback generation keeping tombstones"},
    {"method": "POST", "path": "/api/lock/search", "summary": "Multi-path RRF + Welford berth search"},
    {"method": "POST", "path": "/api/lock/observations", "summary": "Ingest observations, stop windows, topology and period revisions"},
    {"method": "POST", "path": "/api/lock/stop-measure/search", "summary": "Ranked stopped-measurement chambers with confidence intervals and borrow scope"},
    {"method": "POST", "path": "/api/lock/stop-measure-candidates", "summary": "Alias of /api/lock/stop-measure/search"},
    {"method": "GET", "path": "/api/lock/book", "summary": "Read audit book and optional atomic export"},
]


def make_handler(pipeline: BargeLockPipeline, state_lock: threading.Lock) -> type[BaseHTTPRequestHandler]:
    """Create HTTP request handler bound to a shared BargeLockPipeline instance."""

    class BargeLockRequestHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:
            return

        def _send_json(self, status: int, payload: dict[str, Any]) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _read_json_body(self) -> dict[str, Any]:
            raw_len = self.headers.get("Content-Length")
            if raw_len is None:
                raise BadPayloadError("Missing Content-Length header")
            try:
                length = int(raw_len)
            except ValueError as exc:
                raise BadPayloadError("Invalid Content-Length header") from exc
            if length <= 0 or length > 8 * 1024 * 1024:
                raise BadPayloadError("Request body size out of bounds")
            raw_bytes = self.rfile.read(length)
            try:
                parsed = json.loads(raw_bytes.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise BadPayloadError(f"Malformed JSON payload: {exc}") from exc
            if not isinstance(parsed, dict):
                raise BadPayloadError("JSON request payload must be an object")
            return parsed

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path
            try:
                if path == "/healthz":
                    with state_lock:
                        data = pipeline.health_status()
                    self._send_json(HTTPStatus.OK, data)
                elif path == "/routes":
                    self._send_json(HTTPStatus.OK, {"routes": REGISTERED_ROUTES})
                elif path == "/api/lock/book":
                    qs = parse_qs(parsed.query)
                    export_path = qs.get("export_path", [None])[0]
                    with state_lock:
                        data = pipeline.get_audit_book(export_path=export_path)
                    self._send_json(HTTPStatus.OK, data)
                else:
                    self._send_json(
                        HTTPStatus.NOT_FOUND,
                        {"error_code": "ERR_NOT_FOUND", "message": f"Unknown route: {path}"},
                    )
            except LockIndexError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, exc.to_dict())

        def do_POST(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path
            try:
                body = self._read_json_body()
                with state_lock:
                    if path == "/api/lock/delta":
                        data = pipeline.ingest_deltas(
                            deltas=body.get("deltas", []),
                            alias_pairs=body.get("alias_pairs", []),
                            auto_commit_segment=bool(body.get("auto_commit_segment", True)),
                        )
                    elif path == "/api/lock/revoke":
                        data = pipeline.revoke_lowwater(
                            notice=body,
                            extra_aliases=body.get("alias_pairs", []),
                        )
                    elif path == "/api/lock/gen/switch":
                        data = pipeline.switch_generation(body)
                    elif path == "/api/lock/gen/rollback":
                        data = pipeline.rollback_generation(body)
                    elif path == "/api/lock/search":
                        data = pipeline.search_berths(body)
                    elif path in ("/api/lock/observations", "/api/lock/observation/ingest"):
                        data = pipeline.ingest_observations(body)
                    elif path in (
                        "/api/lock/stop-measure/search",
                        "/api/lock/stop-measure-candidates",
                        "/api/lock/stop_measure_candidates",
                    ):
                        data = pipeline.query_stop_measure_candidates(body)
                    else:
                        self._send_json(
                            HTTPStatus.NOT_FOUND,
                            {"error_code": "ERR_NOT_FOUND", "message": f"Unknown route: {path}"},
                        )
                        return
                self._send_json(HTTPStatus.OK, data)
            except LockIndexError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, exc.to_dict())
            except (TypeError, ValueError) as exc:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error_code": "ERR_BAD_PAYLOAD", "message": str(exc)},
                )

    return BargeLockRequestHandler


def create_server(
    host: str = "0.0.0.0",
    port: int = 8000,
    db_path: str | None = None,
    config_dir: str | None = None,
) -> ThreadingHTTPServer:
    pipeline = BargeLockPipeline(db_path=db_path, config_dir=config_dir)
    lock = threading.Lock()
    handler = make_handler(pipeline, lock)
    return ThreadingHTTPServer((host, port), handler)


def main() -> None:
    host = os.environ.get("BLI_HOST", "0.0.0.0")
    port = int(os.environ.get("BLI_PORT", "8000"))
    server = create_server(host=host, port=port)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
