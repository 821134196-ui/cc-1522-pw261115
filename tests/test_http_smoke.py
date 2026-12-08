"""真实 HTTP 冒烟：下游脚本故障语义、业务服务推送、director 代理。"""
import json
import tempfile
import threading
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path

from recovery_drill.httpkit import request
from recovery_drill.services.business import build_handler as build_business
from recovery_drill.services.director import build_handler as build_director, write_pointer_atomic
from recovery_drill.services.downstream import build_handler as build_downstream
from recovery_drill.store import DownstreamStore, ServiceStore


def start_server(handler):
    srv = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv, f"http://127.0.0.1:{srv.server_address[1]}"


class HttpSmokeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="drill-http-"))

    def test_push_ack_and_silent_unknown(self):
        ds_store = DownstreamStore(self.tmp / "down.db")
        script = self.tmp / "script.json"
        script.write_text(json.dumps({"rules": [
            {"id": "silent-u1", "idem_key": "idem-u1", "action": "silent_apply",
             "delay_s": 0.3, "once": True},
            {"id": "reject-u2", "idem_key": "idem-u2", "action": "reject", "once": True},
        ]}), encoding="utf-8")
        ds_srv, ds_url = start_server(build_downstream(ds_store, str(script)))

        bs_store = ServiceStore(self.tmp / "biz.db", role="origin", service="order",
                                release_id="26.11/1522", schema_version=2, pointer_epoch=7,
                                marker_path=self.tmp / "mk.json")
        bs_srv, bs_url = start_server(
            build_business(bs_store, downstream_url=ds_url, push_timeout_s=0.05))

        # 正常推送 ack
        resp = request("POST", f"{bs_url}/records", body={
            "biz_key": "K-OK", "payload": {"amount": 1}, "schema_version": 2,
            "write_id": "W-OK", "idem_key": "idem-ok"}, timeout=5)
        self.assertTrue(resp.ok, resp.text)
        self.assertEqual(resp.data["push"]["state"], "acked")

        # silent_apply：业务侧超时记 unknown，但下游已落库
        resp = request("POST", f"{bs_url}/records", body={
            "biz_key": "K-U1", "payload": {"amount": 100}, "schema_version": 2,
            "write_id": "W-U1", "idem_key": "idem-u1"}, timeout=5)
        self.assertTrue(resp.ok, resp.text)
        self.assertEqual(resp.data["push"]["state"], "unknown")
        effects = ds_store.list_effects(biz_key="K-U1")
        self.assertEqual(len(effects), 1)
        self.assertEqual(effects[0]["idem_key"], "idem-u1")

        # reject：failed 且下游无记录；once 规则在重投后放行
        resp = request("POST", f"{bs_url}/records", body={
            "biz_key": "K-U2", "payload": {"amount": 200}, "schema_version": 2,
            "write_id": "W-U2", "idem_key": "idem-u2"}, timeout=5)
        self.assertEqual(resp.data["push"]["state"], "failed")
        self.assertEqual(ds_store.list_effects(biz_key="K-U2"), [])

        flush = request("POST", f"{bs_url}/admin/flush-outbox", body={}, timeout=5)
        self.assertTrue(flush.ok, flush.text)
        states = {o["idem_key"]: o["state"] for o in flush.data["flushed"]}
        self.assertEqual(states["idem-u2"], "acked")
        self.assertEqual(len(ds_store.list_effects(biz_key="K-U2")), 1)

        ds_srv.shutdown()
        bs_srv.shutdown()
        ds_store.close()
        bs_store.close()

    def test_director_routes_by_pointer(self):
        store = ServiceStore(self.tmp / "biz2.db", role="recovery", service="payment",
                             release_id="26.11/1522", schema_version=2, pointer_epoch=7)
        bs_srv, bs_url = start_server(
            build_business(store, downstream_url="http://127.0.0.1:1", push_timeout_s=0.1))
        pointer = self.tmp / "traffic.json"
        routes = {"payment": {"origin": bs_url, "recovery": bs_url}}
        write_pointer_atomic(pointer, {"side": "origin", "switch_seq": 0})
        dir_srv, dir_url = start_server(build_director(pointer, routes))

        resp = request("GET", f"{dir_url}/payment/health", timeout=5)
        self.assertTrue(resp.ok, resp.text)
        self.assertEqual(resp.data["service"], "payment")

        # 未知服务 404
        resp = request("GET", f"{dir_url}/nope/health", timeout=5)
        self.assertEqual(resp.status, 404)

        dir_srv.shutdown()
        bs_srv.shutdown()
        store.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
