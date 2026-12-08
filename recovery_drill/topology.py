"""演练拓扑：在本机拉起/停止 8 个进程并管理运行目录与指针文件。

进程清单（每个模式一套，端口互不冲突）：
  director ×1、downstream ×1、origin ×3、recovery(替身) ×3
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from . import config as C
from .httpkit import request, wait_health
from .util import wall_now


class Topology:
    def __init__(self, run_dir: Path, mode: str):
        self.run_dir = Path(run_dir)
        self.mode = mode
        self.ports = C.ports_for(mode)
        self.control_dir = self.run_dir / "control"
        self.state_dir = self.run_dir / "state"
        self.cp_dir = self.run_dir / "checkpoints"
        self.log_dir = self.run_dir / "logs"
        for d in (self.control_dir, self.state_dir / "origin", self.state_dir / "recovery",
                  self.cp_dir / "origin", self.cp_dir / "recovery", self.log_dir):
            d.mkdir(parents=True, exist_ok=True)

        self.release_pointer_path = self.control_dir / "release-pointer.json"
        self.traffic_pointer_path = self.control_dir / "traffic-pointer.json"
        self.script_path = self.control_dir / "downstream-script.json"
        self.routes_path = self.control_dir / "routes.json"
        self.decisions_path = self.control_dir / "manual-decisions.json"

        self._procs: list[subprocess.Popen] = []
        self._logs: list[Any] = []
        self._site_procs: dict[str, list[subprocess.Popen]] = {"origin": [], "recovery": []}
        self._started = False

    # ---------- 文件工件 ----------
    def write_static_files(self, incident: "IncidentPlan") -> None:
        """写发布指针、初始流量指针、路由表、下游故障脚本。"""
        self.release_pointer_path.write_text(
            json.dumps(
                {
                    "pointer": C.CURRENT_RELEASE,
                    "release_id": C.CURRENT_RELEASE,
                    "epoch": C.CURRENT_EPOCH,
                    "schema_version": C.CURRENT_SCHEMA,
                    "min_schema": C.CURRENT_SCHEMA,
                    "published_at": wall_now(),
                    "publisher": "release-pipeline(drill-fixture)",
                    "note": "权威发布指针：切回目标版本必须与此一致",
                },
                ensure_ascii=False, indent=2,
            ),
            encoding="utf-8",
        )
        self.traffic_pointer_path.write_text(
            json.dumps({"side": "origin", "switch_seq": 0, "at": wall_now(),
                        "reason": "drill-init"}, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        routes = {}
        for svc in C.SERVICES:
            routes[svc.key] = {
                "origin": self.ports.origin_url(svc.key),
                "recovery": self.ports.recovery_url(svc.key),
            }
        self.routes_path.write_text(json.dumps(routes, ensure_ascii=False, indent=2), encoding="utf-8")

        rules = []
        for item in incident.per_service:
            p = item["prefix"]
            for svc_key, idem_u1, idem_u2 in (
                (item["service"], item["idem_u1"], item["idem_u2"]),
            ):
                rules.append({
                    "id": f"silent-{svc_key}-u1",
                    "idem_key": idem_u1,
                    "action": "silent_apply",
                    "delay_s": C.SILENT_ACK_DELAY_S,
                    "once": True,
                    "note": "原站失联前 U1 推送：下游已落库但应答丢失（未确认）",
                })
                rules.append({
                    "id": f"reject-{svc_key}-u2",
                    "idem_key": idem_u2,
                    "action": "reject",
                    "once": True,
                    "note": "原站失联前 U2 推送：链路拒绝，下游未收到",
                })
        self.script_path.write_text(
            json.dumps({"rules": rules}, ensure_ascii=False, indent=2), encoding="utf-8"
        )

    def read_release_pointer(self) -> dict[str, Any]:
        return json.loads(self.release_pointer_path.read_text(encoding="utf-8"))

    # ---------- 进程拉起 ----------
    def _env(self) -> dict[str, str]:
        env = dict(os.environ)
        env["PYTHONPATH"] = str(C.REPO_ROOT) + (os.pathsep + env.get("PYTHONPATH", "") if env.get("PYTHONPATH") else "")
        env["PYTHONUNBUFFERED"] = "1"
        return env

    def _spawn(self, name: str, argv: list[str]) -> subprocess.Popen:
        log_path = self.log_dir / f"{name}.log"
        fh = log_path.open("ab")
        self._logs.append(fh)
        proc = subprocess.Popen(
            argv,
            cwd=str(C.REPO_ROOT),
            stdout=fh,
            stderr=subprocess.STDOUT,
            env=self._env(),
            # 独立进程组，便于整组停止
            start_new_session=True,
        )
        self._procs.append(proc)
        return proc

    def _py_module(self, module: str, *args: str) -> list[str]:
        return [sys.executable, "-m", module, *args]

    def start_downstream(self) -> None:
        argv = self._py_module(
            "recovery_drill.services.downstream",
            "--port", str(self.ports.downstream),
            "--db", str(self.state_dir / "downstream.db"),
            "--script", str(self.script_path),
        )
        self._spawn("downstream", argv)

    def start_director(self) -> None:
        argv = self._py_module(
            "recovery_drill.services.director",
            "--port", str(self.ports.director),
            "--pointer", str(self.traffic_pointer_path),
            "--routes", str(self.routes_path),
        )
        self._spawn("director", argv)

    def start_site(self, side: str, *, release: str = C.CURRENT_RELEASE,
                   schema: int = C.CURRENT_SCHEMA, epoch: int = C.CURRENT_EPOCH) -> None:
        """启动一组站点服务（origin 或 recovery）。可在事故后用陈旧版本重启 origin。"""
        assert side in ("origin", "recovery")
        for spec in C.SERVICES:
            port = self.ports.origin[spec.key] if side == "origin" else self.ports.recovery[spec.key]
            db = self.state_dir / side / f"{spec.key}.db"
            marker = self.cp_dir / side / f"{spec.key}.json"
            downstream = self.ports.downstream_url
            argv = self._py_module(
                "recovery_drill.services.business",
                "--role", side,
                "--service", spec.key,
                "--port", str(port),
                "--db", str(db),
                "--marker", str(marker),
                "--release", release,
                "--schema", str(schema),
                "--epoch", str(epoch),
                "--downstream-url", downstream,
                "--push-timeout", str(C.PUSH_TIMEOUT_S),
            )
            proc = self._spawn(f"{side}-{spec.key}", argv)
            self._site_procs.setdefault(side, []).append(proc)

    def start_all(self) -> None:
        if self._started:
            return
        self.start_downstream()
        if not wait_health(self.ports.downstream_url, timeout=C.HEALTH_TIMEOUT_S):
            raise RuntimeError("downstream failed to become healthy; see logs/downstream.log")
        self.start_site("origin")
        self.start_site("recovery")
        for spec in C.SERVICES:
            if not wait_health(self.ports.origin_url(spec.key), timeout=C.HEALTH_TIMEOUT_S):
                raise RuntimeError(f"origin {spec.key} not healthy; see logs/{side_log('origin', spec.key)}.log")
            if not wait_health(self.ports.recovery_url(spec.key), timeout=C.HEALTH_TIMEOUT_S):
                raise RuntimeError(f"recovery {spec.key} not healthy; see logs/{side_log('recovery', spec.key)}.log")
        self.start_director()
        if not wait_health(self.ports.director_url, timeout=C.HEALTH_TIMEOUT_S):
            raise RuntimeError("director not healthy; see logs/director.log")
        self._started = True

    def stop_site(self, side: str, timeout: float = 6.0) -> None:
        """停止一组站点进程（模拟原站失联）。"""
        procs = self._site_procs.pop(side, [])
        for proc in procs:
            if proc.poll() is None:
                proc.terminate()
        deadline = time.monotonic() + timeout
        for proc in procs:
            remaining = max(0.1, deadline - time.monotonic())
            try:
                proc.wait(timeout=remaining)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=3)

    def stop_all(self) -> None:
        for side in ("origin", "recovery"):
            try:
                self.stop_site(side)
            except Exception:
                pass
        for proc in list(self._procs):
            if proc.poll() is None:
                proc.terminate()
        deadline = time.monotonic() + 5
        for proc in self._procs:
            try:
                proc.wait(timeout=max(0.1, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                proc.kill()
        for fh in self._logs:
            try:
                fh.close()
            except Exception:
                pass

    # ---------- 运行期操作 ----------
    def health(self, url: str) -> bool:
        resp = request("GET", url + "/health", timeout=2.0)
        return bool(resp.ok and isinstance(resp.data, dict) and resp.data.get("ok"))

    def switch_traffic(self, side: str, reason: str) -> dict[str, Any]:
        resp = request("POST", f"{self.ports.director_url}/admin/switch",
                       body={"side": side, "reason": reason}, timeout=5.0)
        if not resp.ok:
            raise RuntimeError(f"switch traffic failed: {resp.status} {resp.text}")
        return resp.data

    def origin_listening(self) -> dict[str, bool]:
        """各原站服务当前是否在监听（健康探测）。"""
        return {s.key: self.health(self.ports.origin_url(s.key)) for s in C.SERVICES}


def side_log(side: str, service: str) -> str:
    return f"{side}-{service}"
