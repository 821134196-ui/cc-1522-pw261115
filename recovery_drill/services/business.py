"""通用业务替身服务（原站 origin 与恢复站 recovery 共用同一实现）。

每个业务域（order/payment/inventory）运行一个进程、一个 SQLite 库。
写入提交后按 outbox 同步推送到下游，推送结果如实记录为
acked / unknown（超时，可能已落下游）/ failed（拒绝或不可达）。

管理端点提供：检查点发布、写日志读取、对端条目重放（合并安全）、
冲突裁决、发件箱重投、发布版本对齐、证据导出。
"""
from __future__ import annotations

import argparse
import json
import logging
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse, parse_qs

from ..httpkit import request as http_request
from ..store import ServiceStore
from ..util import wall_now

log = logging.getLogger("business")

HOP_HEADERS = {"connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
               "te", "trailers", "transfer-encoding", "upgrade", "content-length", "host"}


def build_handler(
    store: ServiceStore,
    *,
    downstream_url: str,
    push_timeout_s: float,
) -> type[BaseHTTPRequestHandler]:
    class BusinessHandler(BaseHTTPRequestHandler):
        server_version = "DrillBusiness/1.0"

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
            if not raw:
                return {}
            return json.loads(raw.decode("utf-8"))

        def _push_outbox(self, outbox: dict[str, Any]) -> dict[str, Any]:
            """把一条 outbox 记录推到下游，返回 {state, detail}。"""
            payload = json.loads(outbox["payload"])
            resp = http_request(
                "POST",
                f"{downstream_url}/ingest",
                body={
                    "idem_key": outbox["idem_key"],
                    "biz_key": outbox["biz_key"],
                    "service": store.service,
                    "write_id": outbox["write_id"],
                    "payload": payload,
                },
                timeout=push_timeout_s,
            )
            if resp.ok and isinstance(resp.data, dict) and resp.data.get("ok"):
                return {"state": "acked", "detail": resp.data}
            if resp.error_kind == "timeout":
                # 请求可能已到达并落库，只是应答丢失/超时 —— 语义上是“未确认”
                return {"state": "unknown", "detail": "push timeout; downstream may have applied it"}
            if resp.status == 0:
                return {"state": "failed", "detail": resp.text[:200]}
            return {"state": "failed", "detail": f"HTTP {resp.status}: {resp.text[:200]}"}

        # ---------------- GET ----------------
        def do_GET(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            path = parsed.path.rstrip("/") or "/"
            qs = parse_qs(parsed.query)

            if path == "/health":
                info = store.release_info()
                self._send_json(200, {
                    "ok": True,
                    "role": store.role,
                    "service": store.service,
                    "wall": wall_now(),
                    "release": info["release_id"],
                    "schema_version": info["schema_version"],
                    "pointer_epoch": info["pointer_epoch"],
                    "head_seq": store.head_seq(),
                    "checkpoint_seq": int(store.meta_get("checkpoint_seq", "0") or 0),
                })
                return

            if path == "/admin/state":
                self._send_json(200, {
                    "role": store.role,
                    "service": store.service,
                    **store.release_info(),
                    "head_seq": store.head_seq(),
                    "checkpoint_seq": int(store.meta_get("checkpoint_seq", "0") or 0),
                    "marker": store.read_marker(),
                    "record_count": len(store.list_records()),
                    "open_conflicts": len(store.open_conflicts()),
                    "outbox": store.outbox_list(),
                })
                return

            if path == "/admin/evidence":
                self._send_json(200, store.evidence())
                return

            if path == "/admin/log":
                since = int((qs.get("since") or ["0"])[0])
                self._send_json(200, {"service": store.service, "entries": store.log_entries(since)})
                return

            if path == "/admin/conflicts":
                self._send_json(200, {"conflicts": store.open_conflicts()})
                return

            if path == "/records":
                key = (qs.get("key") or [None])[0]
                if key:
                    rec = store.get_record(key)
                    if rec is None:
                        self._send_json(404, {"ok": False, "error": "record_not_found", "biz_key": key})
                    else:
                        d = dict(rec)
                        d["payload_obj"] = json.loads(rec["payload"])
                        self._send_json(200, {"ok": True, "record": d})
                    return
                self._send_json(200, {"records": store.list_records()})
                return

            m = path.startswith("/records/")
            if m:
                key = path[len("/records/"):]
                rec = store.get_record(key)
                if rec is None:
                    self._send_json(404, {"ok": False, "error": "record_not_found", "biz_key": key})
                else:
                    d = dict(rec)
                    d["payload_obj"] = json.loads(rec["payload"])
                    self._send_json(200, {"ok": True, "record": d})
                return

            self._send_json(404, {"ok": False, "error": "not_found", "path": path})

        # ---------------- POST ----------------
        def do_POST(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            path = parsed.path.rstrip("/") or "/"
            try:
                body = self._read_json()
            except json.JSONDecodeError:
                self._send_json(400, {"ok": False, "error": "bad_json"})
                return

            if path == "/records":
                self._handle_write(body)
                return

            if path == "/admin/publish-checkpoint":
                marker = store.publish_checkpoint()
                self._send_json(200, {"ok": True, "marker": marker})
                return

            if path == "/admin/replay":
                results = []
                for entry in body.get("entries", []):
                    results.append(store.apply_remote_entry(entry))
                store.audit("replay", f"applied {len(results)} entries")
                self._send_json(200, {"ok": True, "results": results})
                return

            if path == "/admin/resolve":
                try:
                    out = store.resolve_conflict(body["biz_key"], body.get("choose", "remote"))
                except KeyError as exc:
                    self._send_json(404, {"ok": False, "error": str(exc)})
                    return
                self._send_json(200, {"ok": True, **out})
                return

            if path == "/admin/load-release":
                store.set_release(
                    body["release_id"],
                    int(body.get("schema_version", 1)),
                    int(body.get("pointer_epoch", 0)),
                )
                store.audit("load_release", json.dumps(body, ensure_ascii=False))
                self._send_json(200, {"ok": True, "release": store.release_info()})
                return

            if path == "/admin/flush-outbox":
                outcomes = []
                for ob in store.retryable_outbox():
                    if ob["state"] != "pending" and ob["state"] != "failed":
                        continue
                    result = self._push_outbox(ob)
                    store.set_outbox_state(ob["id"], result["state"], result["detail"])
                    outcomes.append({"id": ob["id"], "idem_key": ob["idem_key"], **result})
                self._send_json(200, {"ok": True, "flushed": outcomes})
                return

            self._send_json(404, {"ok": False, "error": "not_found", "path": path})

        def _handle_write(self, body: dict[str, Any]) -> None:
            biz_key = body.get("biz_key")
            payload = body.get("payload")
            if not biz_key or not isinstance(payload, dict):
                self._send_json(400, {"ok": False, "error": "biz_key and object payload required"})
                return
            schema = int(body.get("schema_version", 1))
            info = store.release_info()
            if schema > info["schema_version"]:
                # 旧发布版本无法理解新 schema —— 发布指针未对齐时切回的直接后果
                self._send_json(422, {
                    "ok": False,
                    "error": "release_schema_incompatible",
                    "detail": f"write schema_version={schema} > loaded "
                              f"{info['release_id']} schema={info['schema_version']}",
                    "release": info,
                })
                return

            write_id = body.get("write_id") or f"W-{store.service.upper()}-{biz_key}-{wall_now()}"
            idem_key = body.get("idem_key")
            committed = store.commit_write(
                write_id=write_id,
                biz_key=biz_key,
                payload=payload,
                source_site=store.role,
                idem_key=idem_key,
            )

            push_result: dict[str, Any] | None = None
            if idem_key and committed["outbox_id"] is not None and body.get("push", True):
                ob = next(o for o in store.outbox_list() if o["id"] == committed["outbox_id"])
                push_result = self._push_outbox(ob)
                store.set_outbox_state(committed["outbox_id"], push_result["state"], push_result["detail"])

            self._send_json(200, {
                "ok": True,
                "committed": committed,
                "push": push_result,
                "release": info,
            })

    return BusinessHandler


def main() -> None:
    parser = argparse.ArgumentParser(description="Drill business stand-in service")
    parser.add_argument("--role", required=True, choices=["origin", "recovery"])
    parser.add_argument("--service", required=True, choices=["order", "payment", "inventory"])
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--db", required=True)
    parser.add_argument("--marker", default=None)
    parser.add_argument("--release", required=True)
    parser.add_argument("--schema", type=int, default=1)
    parser.add_argument("--epoch", type=int, default=0)
    parser.add_argument("--downstream-url", required=True)
    parser.add_argument("--push-timeout", type=float, default=0.7)
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args()

    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    marker = Path(args.marker) if args.marker else None
    store = ServiceStore(
        args.db,
        role=args.role,
        service=args.service,
        release_id=args.release,
        schema_version=args.schema,
        pointer_epoch=args.epoch,
        marker_path=marker,
    )
    handler = build_handler(
        store,
        downstream_url=args.downstream_url.rstrip("/"),
        push_timeout_s=args.push_timeout,
    )
    server = ThreadingHTTPServer(("127.0.0.1", args.port), handler)
    log.info(
        "%s/%s listening on 127.0.0.1:%s release=%s schema=%s db=%s",
        args.role, args.service, args.port, args.release, args.schema, args.db,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.shutdown()
        store.close()


if __name__ == "__main__":
    main()
