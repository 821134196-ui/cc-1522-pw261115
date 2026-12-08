"""下游投递服务（模拟业务写入的下游接收方，如结算/履约链路）。

端点：
* GET  /health
* POST /ingest                 接收推送（幂等键去重；按脚本注入 ack 丢失/拒绝）
* GET  /admin/effects         列出投递效果（可按 service/biz_key 过滤）
* POST /admin/compensate       人工/演练触发补偿（标记重复效果已冲正）
* GET  /admin/evidence
"""
from __future__ import annotations

import argparse
import json
import logging
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse, parse_qs

from ..store import DownstreamStore, load_script
from ..util import wall_now

log = logging.getLogger("downstream")


def build_handler(store: DownstreamStore, script_path: str | None):
    class DownstreamHandler(BaseHTTPRequestHandler):
        server_version = "DrillDownstream/1.0"

        def log_message(self, fmt: str, *args: Any) -> None:  # noqa: A003
            log.info("%s - %s", self.address_string(), fmt % args)

        # ---- helpers ----
        def _send_json(self, status: int, obj: Any) -> None:
            body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _read_json(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length", 0) or 0)
            raw = self.rfile.read(length) if length else b""
            if not raw:
                return {}
            return json.loads(raw.decode("utf-8"))

        def do_GET(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            path = parsed.path.rstrip("/") or "/"
            qs = parse_qs(parsed.query)
            if path == "/health":
                self._send_json(200, {"ok": True, "role": "downstream", "wall": wall_now()})
                return
            if path in ("/admin/effects", "/admin/evidence"):
                service = (qs.get("service") or [None])[0]
                biz_key = (qs.get("biz_key") or [None])[0]
                effects = store.list_effects(service=service, biz_key=biz_key)
                if path == "/admin/evidence":
                    self._send_json(200, {"role": "downstream", "effects": effects})
                else:
                    self._send_json(200, {"effects": effects})
                return
            self._send_json(404, {"ok": False, "error": "not_found", "path": path})

        def do_POST(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            path = parsed.path.rstrip("/") or "/"
            try:
                body = self._read_json()
            except json.JSONDecodeError:
                self._send_json(400, {"ok": False, "error": "bad_json"})
                return

            if path == "/ingest":
                self._handle_ingest(body)
                return
            if path == "/admin/compensate":
                idem_key = body.get("idem_key")
                if not idem_key:
                    self._send_json(400, {"ok": False, "error": "idem_key_required"})
                    return
                effect = store.compensate(idem_key)
                if effect is None:
                    self._send_json(404, {"ok": False, "error": "effect_not_found", "idem_key": idem_key})
                else:
                    self._send_json(200, {"ok": True, "compensated": effect})
                return
            self._send_json(404, {"ok": False, "error": "not_found", "path": path})

        def _find_rule(self, idem_key: str) -> dict[str, Any] | None:
            script = load_script(script_path)
            for rule in script.get("rules", []):
                if rule.get("idem_key") != idem_key:
                    continue
                if rule.get("once", False) and store.already_fired(rule["id"]):
                    continue
                return rule
            return None

        def _handle_ingest(self, body: dict[str, Any]) -> None:
            idem_key = body.get("idem_key")
            biz_key = body.get("biz_key")
            service = body.get("service")
            if not idem_key or not biz_key or not service:
                self._send_json(400, {"ok": False, "error": "idem_key,biz_key,service required"})
                return

            existing = store.get_effect(idem_key)
            if existing is not None:
                # 幂等重投：重复请求不再触发故障脚本
                self._send_json(
                    200,
                    {"ok": True, "duplicate": True, "idem_key": idem_key,
                     "effect_hash": existing["payload_hash"]},
                )
                return

            rule = self._find_rule(idem_key)
            action = (rule or {}).get("action", "ack")
            rule_id = (rule or {}).get("id")

            if action == "reject":
                # 模拟链路/下游拒绝：数据未落下游，推送确定失败
                if rule_id and rule.get("once", False):
                    store.mark_fired(rule_id)
                log.warning("scripted reject idem=%s biz=%s rule=%s", idem_key, biz_key, rule_id)
                self._send_json(
                    503,
                    {"ok": False, "error": "scripted_reject", "rule": rule_id,
                     "idem_key": idem_key},
                )
                return

            # ack 与 silent_apply 都先 durable 落库
            effect = store.ingest_effect(
                idem_key=idem_key,
                biz_key=biz_key,
                service=service,
                write_id=body.get("write_id"),
                payload=body.get("payload", {}),
            )
            if rule_id and rule.get("once", False):
                store.mark_fired(rule_id)

            if action == "silent_apply":
                # 已落库但应答被“丢失”：延迟到客户端超时之后才响应（或连接已断）
                delay = float(rule.get("delay_s", 1.2))
                log.warning(
                    "scripted silent_apply idem=%s biz=%s delay=%.2fs (effect persisted)",
                    idem_key, biz_key, delay,
                )
                time.sleep(delay)
                try:
                    self._send_json(
                        200,
                        {"ok": True, "status": "applied", "idem_key": idem_key,
                         "note": "ack_after_client_timeout"},
                    )
                except (BrokenPipeError, ConnectionResetError):
                    log.info("client gone before silent ack for %s", idem_key)
                return

            self._send_json(
                200,
                {"ok": True, "duplicate": False, "idem_key": idem_key,
                 "effect_hash": effect["payload_hash"]},
            )

    return DownstreamHandler


def main() -> None:
    parser = argparse.ArgumentParser(description="Drill downstream sink")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--db", required=True)
    parser.add_argument("--script", default=None)
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args()

    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    Path(args.db).parent.mkdir(parents=True, exist_ok=True)
    store = DownstreamStore(args.db)
    server = ThreadingHTTPServer(("127.0.0.1", args.port), build_handler(store, args.script))
    log.info("downstream listening on 127.0.0.1:%s db=%s", args.port, args.db)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.shutdown()
        store.close()


if __name__ == "__main__":
    main()
