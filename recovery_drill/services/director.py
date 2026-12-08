"""流量入口 director：读取 traffic-pointer.json，把 /<service>/... 反向代理到当前站点。

* 指针文件是流量切换的唯一事实来源；
* POST /admin/switch 会原子改写指针（演练编排器通过它执行接管/切回）；
* 代理对业务请求方法、JSON 体、状态码与响应体透明转发。
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from ..util import wall_now

log = logging.getLogger("director")

HOP_BY_HOP = {
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
    "te", "trailers", "transfer-encoding", "upgrade",
}


def read_pointer(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {"side": "origin", "switch_seq": 0}
    return json.loads(path.read_text(encoding="utf-8"))


def write_pointer_atomic(path: Path, pointer: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(pointer, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, path)


def build_handler(pointer_path: Path, routes: dict[str, str]):
    class DirectorHandler(BaseHTTPRequestHandler):
        server_version = "DrillDirector/1.0"

        def log_message(self, fmt: str, *args: Any) -> None:  # noqa: A003
            log.info("%s %s", self.address_string(), fmt % args)

        def _send_json(self, status: int, obj: Any) -> None:
            body = json.dumps(obj, ensure_ascii=False, default=str).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _read_json(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length", 0) or 0)
            raw = self.rfile.read(length) if length else b""
            return json.loads(raw.decode("utf-8")) if raw else {}

        def _effective_side(self, service: str) -> str:
            pointer = read_pointer(pointer_path)
            per_service = pointer.get("services") or {}
            return per_service.get(service, pointer.get("side", "origin"))

        def do_GET(self) -> None:  # noqa: N802
            self._dispatch()

        def do_POST(self) -> None:  # noqa: N802
            self._dispatch()

        def do_PUT(self) -> None:  # noqa: N802
            self._dispatch()

        def _dispatch(self) -> None:
            parsed = urlparse(self.path)
            parts = [p for p in parsed.path.split("/") if p]

            if parts == ["health"]:
                self._send_json(200, {"ok": True, "role": "director", "wall": wall_now(),
                                      "pointer": read_pointer(pointer_path)})
                return

            if parts == ["admin", "traffic"] and self.command == "GET":
                pointer = read_pointer(pointer_path)
                self._send_json(200, {"pointer": pointer, "routes": routes})
                return

            if parts == ["admin", "switch"] and self.command == "POST":
                try:
                    body = self._read_json()
                except json.JSONDecodeError:
                    self._send_json(400, {"ok": False, "error": "bad_json"})
                    return
                side = body.get("side")
                if side not in ("origin", "recovery"):
                    self._send_json(400, {"ok": False, "error": "side must be origin|recovery"})
                    return
                pointer = read_pointer(pointer_path)
                pointer["side"] = side
                pointer["reason"] = body.get("reason", "")
                pointer["at"] = wall_now()
                pointer["switch_seq"] = int(pointer.get("switch_seq", 0)) + 1
                if body.get("services"):
                    pointer["services"] = body["services"]
                write_pointer_atomic(pointer_path, pointer)
                log.info("traffic switched -> %s reason=%s seq=%s",
                         side, pointer["reason"], pointer["switch_seq"])
                self._send_json(200, {"ok": True, "pointer": pointer})
                return

            if not parts:
                self._send_json(404, {"ok": False, "error": "use /<service>/..."})
                return

            service = parts[0]
            if service not in routes:
                self._send_json(404, {"ok": False, "error": "unknown_service", "service": service,
                                      "known": sorted(routes)})
                return

            side = self._effective_side(service)
            base = routes[service][side].rstrip("/")
            rest = "/".join(parts[1:])
            target = f"{base}/{rest}"
            if parsed.query:
                target += "?" + parsed.query

            length = int(self.headers.get("Content-Length", 0) or 0)
            body = self.rfile.read(length) if length else None
            forward_headers = {
                k: v for k, v in self.headers.items() if k.lower() not in HOP_BY_HOP
            }
            req = urllib.request.Request(
                target, data=body, method=self.command, headers=forward_headers
            )
            try:
                with urllib.request.urlopen(req, timeout=20) as resp:
                    data = resp.read()
                    status = resp.status
                    resp_headers = resp.headers
            except urllib.error.HTTPError as exc:
                data = exc.read() or b""
                status = exc.code
                resp_headers = exc.headers
            except (urllib.error.URLError, ConnectionError, OSError) as exc:
                self._send_json(502, {
                    "ok": False,
                    "error": "upstream_unreachable",
                    "service": service,
                    "side": side,
                    "target": target,
                    "detail": str(exc),
                })
                return

            self.send_response(status)
            ctype = resp_headers.get("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("X-Drill-Side", side)
            self.send_header("X-Drill-Service", service)
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(data)

    return DirectorHandler


def main() -> None:
    parser = argparse.ArgumentParser(description="Drill traffic director")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--pointer", required=True)
    parser.add_argument("--routes", required=True,
                        help="JSON file: {service: {origin: url, recovery: url}}")
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args()

    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    pointer_path = Path(args.pointer)
    routes = json.loads(Path(args.routes).read_text(encoding="utf-8"))
    write_pointer_atomic(pointer_path, {"side": "origin", "switch_seq": 0,
                                       "at": wall_now(), "reason": "initial"})
    server = ThreadingHTTPServer(
        ("127.0.0.1", args.port), build_handler(pointer_path, routes)
    )
    log.info("director listening on 127.0.0.1:%s pointer=%s services=%s",
             args.port, pointer_path, sorted(routes))
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.shutdown()


if __name__ == "__main__":
    main()
