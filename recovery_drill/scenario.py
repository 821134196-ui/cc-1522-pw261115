"""确定性演练脚本：种子数据 → 事故写入（两类）→ 接管流量 → 恢复窗口写入
→ 原站提前可达 → 三信号推导/修复/人工裁决 → 安全切回；以及 direct 对照流程。

所有业务动作都经过 director（真实流量路径）；所有判定证据来自管理端点与指针/检查点文件。
"""
from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from . import config as C
from .gates import collect_gate_evidence, evaluate_cutback
from .httpkit import get_json, request
from .reconcile import reconcile_all
from .topology import Topology
from .util import Recorder, wall_now


# ---------------- 场景计划（确定性键位/ID） ----------------

@dataclass
class ServicePlan:
    spec: C.ServiceSpec
    keys: dict[str, str] = field(default_factory=dict)
    write_ids: dict[str, str] = field(default_factory=dict)
    idem: dict[str, str] = field(default_factory=dict)
    hashes: dict[str, str] = field(default_factory=dict)


@dataclass
class IncidentPlan:
    services: dict[str, ServicePlan]

    @property
    def per_service(self) -> list[dict[str, Any]]:
        out = []
        for sp in self.services.values():
            out.append({
                "service": sp.spec.key,
                "prefix": sp.spec.prefix,
                "idem_u1": sp.idem["u1"],
                "idem_u2": sp.idem["u2"],
            })
        return out


def build_plan() -> IncidentPlan:
    plan = IncidentPlan(services={})
    for spec in C.SERVICES:
        p = spec.prefix
        sp = ServicePlan(spec=spec)
        for tag, key in [
            ("base1", f"{p}-BASE-1"), ("base2", f"{p}-BASE-2"),
            ("c1", f"{p}-C1"), ("c2", f"{p}-C2"),
            ("u1", f"{p}-U1"), ("u2", f"{p}-U2"),
            ("p1", f"{p}-P1"), ("p2", f"{p}-P2"),
            ("retry_u1", f"{p}-U1"),   # 同业务键碰撞
            ("r1", f"{p}-R1"),
            ("after_cb", f"{p}-AFTER-CB-1"),
            ("direct_v2", f"{p}-DIRECT-V2"),
            ("direct_v1", f"{p}-DIRECT-V1"),
        ]:
            sp.keys[tag] = key
            sp.write_ids[tag] = f"W-{spec.key.upper()}-{tag.upper().replace('_', '-')}"
            if tag in ("base1", "base2", "c1", "c2", "u1", "u2", "p1", "p2",
                       "retry_u1", "r1", "after_cb", "direct_v2", "direct_v1"):
                idem_tag = "u1-retry" if tag == "retry_u1" else tag
                sp.idem[tag] = f"idem-{spec.key}-{idem_tag}"
        plan.services[spec.key] = sp
    return plan


# ---------------- 演练运行器 ----------------

class Drill:
    def __init__(self, run_mode_dir: Path, mode: str):
        self.mode = mode
        self.dir = Path(run_mode_dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.rec = Recorder(self.dir / "events.jsonl")
        self.topo = Topology(self.dir, mode)
        self.plan = build_plan()
        self.client_traffic: list[dict[str, Any]] = []
        self.anchors: dict[str, float] = {}
        self.gate_evals: list[dict[str, Any]] = []

    def mark(self, name: str, phase: str, event: str, **data: Any) -> dict[str, Any]:
        rec = self.rec.event(phase, event, anchor=name, **data)
        self.anchors[name] = rec["elapsed_s"]
        return rec

    # ---- HTTP 动作（全部留痕） ----
    def call(self, phase: str, label: str, method: str, url: str, *,
             body: dict[str, Any] | None = None, timeout: float = 20.0,
             via_director: bool = False) -> Any:
        t0 = time.monotonic()
        resp = request(method, url, body=body, timeout=timeout)
        rec = {
            "seq": len(self.client_traffic) + 1,
            "wall": wall_now(),
            "elapsed_s": self.rec.elapsed(),
            "phase": phase,
            "label": label,
            "method": method,
            "url": url.replace("http://127.0.0.1", ""),
            "via_director": via_director,
            "request": body,
            "status": resp.status,
            "ok": resp.ok,
            "error_kind": resp.error_kind,
            "response": resp.data if resp.data is not None else resp.text[:500],
            "latency_s": round(time.monotonic() - t0, 3),
        }
        self.client_traffic.append(rec)
        self.rec.record_jsonl("client-traffic.jsonl", rec)
        return resp

    def director_write(self, phase: str, sp: ServicePlan, tag: str, payload: dict[str, Any],
                       *, schema: int = C.CURRENT_SCHEMA, write_id: str | None = None,
                       idem_key: str | None = None, label: str | None = None) -> Any:
        body = {
            "biz_key": sp.keys[tag],
            "payload": payload,
            "schema_version": schema,
            "write_id": write_id or sp.write_ids[tag],
            "idem_key": idem_key or sp.idem.get(tag),
        }
        return self.call(
            phase, label or f"write {sp.spec.key} {tag}", "POST",
            f"{self.topo.ports.director_url}/{sp.spec.key}/records",
            body=body, via_director=True,
        )

    def director_read(self, phase: str, sp: ServicePlan, key: str, label: str | None = None) -> Any:
        return self.call(
            phase, label or f"read {sp.spec.key} {key}", "GET",
            f"{self.topo.ports.director_url}/{sp.spec.key}/records/{key}",
            via_director=True,
        )

    def admin_post(self, phase: str, label: str, url: str, body: dict[str, Any] | None = None) -> Any:
        return self.call(phase, label, "POST", url, body=body or {}, timeout=15.0)

    def admin_get(self, phase: str, label: str, url: str) -> Any:
        return self.call(phase, label, "GET", url, timeout=15.0)

    # ---- 门限评估 ----
    def liveness_snapshot(self) -> dict[str, Any]:
        snap: dict[str, Any] = {}
        for spec in C.SERVICES:
            snap[f"origin:{spec.key}"] = self.topo.health(self.topo.ports.origin_url(spec.key))
            snap[f"recovery:{spec.key}"] = self.topo.health(self.topo.ports.recovery_url(spec.key))
        snap["director"] = self.topo.health(self.topo.ports.director_url)
        snap["downstream"] = self.topo.health(self.topo.ports.downstream_url)
        return snap

    def evaluate(self, trigger: str, *, decisions: list[dict[str, Any]] | None = None,
                 save_recon_as: str | None = None) -> tuple[dict[str, Any], dict[str, Any]]:
        pointer = self.topo.read_release_pointer()
        rel_ev, cp_ev = collect_gate_evidence(self.topo)
        recon = reconcile_all(self.topo)
        if save_recon_as:
            (self.dir / save_recon_as).write_text(
                json.dumps(recon, ensure_ascii=False, indent=2, default=str), encoding="utf-8"
            )
        ev = evaluate_cutback(
            pointer=pointer,
            release_evidence=rel_ev,
            checkpoint_evidence=cp_ev,
            recon=recon,
            decisions=decisions,
            liveness=self.liveness_snapshot(),
            trigger=trigger,
            elapsed_s=self.rec.elapsed(),
        )
        self.gate_evals.append(ev)
        self.rec.record_jsonl("gate-evaluations.jsonl", ev)
        self.rec.event("gate", "gate_evaluation", trigger=trigger,
                       cutback_allowed=ev["cutback_allowed"],
                       blockers=ev["blockers"][:12],
                       liveness_all=all(ev["liveness"].values()))
        return ev, recon

    # ---- 复制/检查点辅助 ----
    def ship_origin_log_to_recovery(self, phase: str) -> None:
        for sp in self.plan.services.values():
            key = sp.spec.key
            self.admin_post(phase, f"origin {key} publish checkpoint",
                            f"{self.topo.ports.origin_url(key)}/admin/publish-checkpoint")
            log = get_json(f"{self.topo.ports.origin_url(key)}/admin/log", timeout=8)["entries"]
            self.admin_post(phase, f"ship origin log -> recovery {key}",
                            f"{self.topo.ports.recovery_url(key)}/admin/replay",
                            {"entries": log})
            self.admin_post(phase, f"recovery {key} publish checkpoint",
                            f"{self.topo.ports.recovery_url(key)}/admin/publish-checkpoint")

    def reverse_catchup_to_origin(self, phase: str) -> dict[str, list[dict[str, Any]]]:
        """恢复站日志反向重放到原站；同键异值进入冲突表而不覆盖。"""
        results_by_svc: dict[str, list[dict[str, Any]]] = {}
        for sp in self.plan.services.values():
            key = sp.spec.key
            log = get_json(f"{self.topo.ports.recovery_url(key)}/admin/log", timeout=8)["entries"]
            resp = self.admin_post(phase, f"reverse replay recovery -> origin {key}",
                                   f"{self.topo.ports.origin_url(key)}/admin/replay",
                                   {"entries": log})
            results_by_svc[key] = (resp.data or {}).get("results", []) if resp.ok else []
            self.admin_post(phase, f"origin {key} publish checkpoint after catch-up",
                            f"{self.topo.ports.origin_url(key)}/admin/publish-checkpoint")
        return results_by_svc


# ---------------- 共享事故剧本（两种模式完全一致的前半段） ----------------

def run_shared_incident(d: Drill) -> dict[str, Any]:
    """起点：拓扑已启动、指针在 origin。执行基线→C 类已确认推送→U 类未确认→失联→接管→恢复窗口。"""
    d.topo.write_static_files(d.plan)
    d.topo.start_all()
    d.mark("topology_ready", "setup", "topology_ready",
           ports=d.topo.ports.__dict__)

    # 初始流量指针显式切到 origin（director 启动时已写 origin，这里留事件）
    d.topo.switch_traffic("origin", "drill baseline")
    d.mark("traffic_baseline_origin", "baseline", "traffic_pointer=origin")

    # ---- 基线数据（两站点通过检查点复制保持一致） ----
    for sp in d.plan.services.values():
        key = sp.spec.key
        for tag, amount in (("base1", 10.0), ("base2", 20.0)):
            resp = d.director_write(
                "baseline", sp, tag,
                {"business": key, "amount": amount, "currency": "CNY", "stage": "baseline",
                 "schema_note": "release-26.11/1522"},
            )
            if not resp.ok:
                raise RuntimeError(f"baseline write failed {key}/{tag}: {resp.text}")
    d.ship_origin_log_to_recovery("baseline")
    d.mark("baseline_synced", "baseline", "baseline writes checkpoint-shipped to recovery")

    # ---- C 类：事故窗口写入，已推下游并获确认；检查点覆盖后复制到恢复站 ----
    c_responses: dict[str, dict[str, Any]] = {}
    for sp in d.plan.services.values():
        key = sp.spec.key
        c_responses[key] = {}
        for tag, amount in (("c1", 30.0), ("c2", 40.0)):
            resp = d.director_write(
                "incident_pre", sp, tag,
                {"business": sp.keys[tag], "amount": amount, "currency": "CNY",
                 "class": "confirmed_pushed", "stage": "pre-failure"},
            )
            push = (resp.data or {}).get("push") if resp.ok else None
            c_responses[key][tag] = {"status": resp.status, "push": push}
            if not resp.ok or not push or push.get("state") != "acked":
                raise RuntimeError(f"C write not acked {key}/{tag}: {resp.status} {resp.text}")
    d.ship_origin_log_to_recovery("incident_pre")
    d.mark("c_class_checkpointed", "incident_pre",
           "class-C writes pushed+acked and checkpoint-shipped to recovery",
           responses=c_responses)

    # ---- U 类：原站已提交，但下游推送在失联前没有确认 ----
    u_info: dict[str, Any] = {}
    for sp in d.plan.services.values():
        key = sp.spec.key
        u_info[key] = {}
        # U1：下游静默落库但应答丢失 → 业务侧记 unknown（对账时可在下游找到效果）
        r1 = d.director_write(
            "incident_pre", sp, "u1",
            {"business": sp.keys["u1"], "amount": 100.0, "currency": "CNY",
             "class": "in_doubt_unacknowledged", "attempt": "orig",
             "note": "原站失联前最后一批写入之一，推送未获确认"},
        )
        sp.hashes["u1_origin"] = ((r1.data or {}).get("committed") or {}).get("payload_hash")
        u1_push = (r1.data or {}).get("push")
        # U2：下游明确拒绝 → 确定未送达
        r2 = d.director_write(
            "incident_pre", sp, "u2",
            {"business": sp.keys["u2"], "amount": 200.0, "currency": "CNY",
             "class": "in_doubt_unacknowledged", "attempt": "orig",
             "note": "推送被下游拒绝，原站未及重试即失联"},
        )
        u2_push = (r2.data or {}).get("push")
        u_info[key] = {
            "u1": {"status": r1.status, "push": u1_push,
                   "origin_hash": sp.hashes["u1_origin"],
                   "idem": sp.idem["u1"]},
            "u2": {"status": r2.status, "push": u2_push,
                   "origin_hash": ((r2.data or {}).get("committed") or {}).get("payload_hash"),
                   "idem": sp.idem["u2"]},
        }
        if not u1_push or u1_push.get("state") != "unknown":
            raise RuntimeError(f"U1 expected unknown push, got {u1_push}")
        if not u2_push or u2_push.get("state") != "failed":
            raise RuntimeError(f"U2 expected failed push, got {u2_push}")
    d.mark("u_class_unconfirmed", "incident_pre",
           "class-U writes committed on origin but push unconfirmed before loss",
           u_info=u_info)

    # 记录检查点差距：原站头部含 U，已发布检查点停在 C
    cp_gap = {}
    for sp in d.plan.services.values():
        key = sp.spec.key
        state = get_json(f"{d.topo.ports.origin_url(key)}/admin/state", timeout=5)
        cp_gap[key] = {"head_seq": state["head_seq"], "checkpoint_seq": state["checkpoint_seq"]}
    d.rec.event("incident_pre", "checkpoint_gap_before_loss", checkpoint_gap=cp_gap)

    # ---- 原站失联：真正停止三个原站进程 ----
    listening_before = d.topo.origin_listening()
    d.topo.stop_site("origin")
    time.sleep(0.4)
    listening_after = d.topo.origin_listening()
    d.mark("origin_lost", "outage", "origin site processes stopped (simulated loss of contact)",
           origin_listening_before_stop=listening_before,
           origin_listening_after_stop=listening_after)

    # ---- 恢复站接管流量 ----
    switch = d.topo.switch_traffic("recovery", "origin lost; recovery stand-ins take traffic")
    d.mark("traffic_taken_over", "failover", "traffic pointer switched origin -> recovery",
           switch_seq=switch["pointer"]["switch_seq"])
    # 经入口验证流量确实落到替身
    probe = d.director_read("failover", next(iter(d.plan.services.values())),
                            d.plan.services["order"].keys["c1"], label="failover probe C1 via director")
    if not probe.ok:
        raise RuntimeError(f"failover probe through director failed: {probe.status} {probe.text}")

    # ---- 恢复窗口写入：P 类（已推下游并确认）+ U1 重试碰撞 + R1 恢复独有 ----
    recovery_info: dict[str, Any] = {}
    for sp in d.plan.services.values():
        key = sp.spec.key
        recovery_info[key] = {}
        for tag, amount in (("p1", 50.0), ("p2", 60.0)):
            resp = d.director_write(
                "recovery_window", sp, tag,
                {"business": sp.keys[tag], "amount": amount, "currency": "CNY",
                 "class": "recovery_confirmed_pushed", "stage": "recovery-serving"},
            )
            push = (resp.data or {}).get("push") if resp.ok else None
            recovery_info[key][tag] = {"status": resp.status, "push": push}
            if not resp.ok or not push or push.get("state") != "acked":
                raise RuntimeError(f"P write not acked on recovery {key}/{tag}: {resp.status} {resp.text}")

        # 客户端对未确认的 U1 业务键发起重试，但携带了变更后的载荷（新金额/新请求），
        # 且使用新的幂等键 → 与原站 U1 形成同键异值碰撞 + 下游第二条效果
        retry_payload = {
            "business": sp.keys["u1"], "amount": 120.0, "currency": "CNY",
            "class": "retry_after_failover", "attempt": "retry",
            "note": "故障切换后客户端重试 U1，金额按新报价 120 提交；幂等键不同于原始推送",
        }
        rr = d.director_write("recovery_window", sp, "retry_u1", retry_payload,
                              idem_key=sp.idem["retry_u1"],
                              write_id=sp.write_ids["retry_u1"])
        sp.hashes["u1_retry"] = ((rr.data or {}).get("committed") or {}).get("payload_hash")
        retry_push = (rr.data or {}).get("push")
        recovery_info[key]["u1_retry"] = {
            "status": rr.status, "push": retry_push,
            "recovery_hash": sp.hashes["u1_retry"], "idem": sp.idem["retry_u1"],
        }
        if not rr.ok or not retry_push or retry_push.get("state") != "acked":
            raise RuntimeError(f"U1 retry not acked {key}: {rr.status} {rr.text}")
        if sp.hashes["u1_origin"] == sp.hashes["u1_retry"]:
            raise RuntimeError("U1 origin/retry hashes must differ to reproduce conflict")

        rr1 = d.director_write(
            "recovery_window", sp, "r1",
            {"business": sp.keys["r1"], "amount": 70.0, "currency": "CNY",
             "class": "recovery_only", "stage": "recovery-serving"},
        )
        recovery_info[key]["r1"] = {"status": rr1.status,
                                   "push": (rr1.data or {}).get("push"),
                                   "hash": ((rr1.data or {}).get("committed") or {}).get("payload_hash")}
        if not rr1.ok:
            raise RuntimeError(f"R1 write failed {key}: {rr1.text}")

    for sp in d.plan.services.values():
        d.admin_post("recovery_window", f"recovery {sp.spec.key} publish checkpoint",
                     f"{d.topo.ports.recovery_url(sp.spec.key)}/admin/publish-checkpoint")
    d.mark("recovery_window_done", "recovery_window",
           "recovery served P writes + U1 retry collision + R1; checkpoint published",
           recovery_info=recovery_info,
           u_origin_hashes={k: v.hashes.get("u1_origin") for k, v in d.plan.services.items()},
           u_retry_hashes={k: v.hashes.get("u1_retry") for k, v in d.plan.services.items()})
    return {"u_info": u_info, "recovery_info": recovery_info}


# ---------------- Gated：规范演练（三信号推导 + 人工裁决 + 安全切回） ----------------

def run_gated(d: Drill) -> dict[str, Any]:
    shared = run_shared_incident(d)

    # ---- 模拟原站“提前可达”：以陈旧发布 26.10/1490 重启（旧镜像自动拉起） ----
    d.topo.start_site("origin", release=C.STALE_RELEASE, schema=C.STALE_SCHEMA, epoch=C.STALE_EPOCH)
    reachable = {}
    for spec in C.SERVICES:
        ok = False
        deadline = time.monotonic() + C.HEALTH_TIMEOUT_S
        while time.monotonic() < deadline:
            if d.topo.health(d.topo.ports.origin_url(spec.key)):
                ok = True
                break
            time.sleep(C.HEALTH_INTERVAL_S)
        reachable[spec.key] = ok
    ds_ok = d.topo.health(d.topo.ports.downstream_url)
    d.mark("origin_reachable", "early_return",
           "origin became reachable EARLY (health 200) while recovery still holds traffic; "
           "it is running stale release",
           health=reachable, downstream=ds_ok,
           origin_release=C.STALE_RELEASE)

    # 第一次门限评估：存活全绿，但三信号必须给出 NOT_READY
    ev0, recon0 = d.evaluate("early_return_health_ok", save_recon_as="reconciliation-at-first-block.json")
    if ev0["cutback_allowed"]:
        raise RuntimeError("gated drill precondition violated: gates must block at early return")
    d.rec.event("early_return", "key_evidence",
               message="健康探测全部成功，但切回门限被发布指针/检查点/对账阻断——存活不是完成",
               blockers=ev0["blockers"])

    # 轮询一拍，证明“可达后不会自动放行”
    time.sleep(C.GATE_POLL_S)
    ev_poll, _ = d.evaluate("poll_while_stale")
    if ev_poll["cutback_allowed"]:
        raise RuntimeError("poll eval unexpectedly allowed cutback")

    # ---- 修复 G1：把原站发布对齐到权威指针（模拟发布推进/滚动到 26.11/1522） ----
    pointer = d.topo.read_release_pointer()
    for spec in C.SERVICES:
        resp = d.admin_post(
            "remediate_release", f"align origin {spec.key} to pointer {pointer['release_id']}",
            f"{d.topo.ports.origin_url(spec.key)}/admin/load-release",
            {"release_id": pointer["release_id"],
             "schema_version": pointer["schema_version"],
             "pointer_epoch": pointer["epoch"]},
        )
        if not resp.ok:
            raise RuntimeError(f"release align failed {spec.key}: {resp.text}")
    d.mark("release_aligned", "remediate_release",
           "origin release aligned to release pointer",
           pointer_release=pointer["release_id"], epoch=pointer["epoch"])
    ev_r, _ = d.evaluate("after_release_align")
    if ev_r["gates"]["release_pointer"]["status"] != "PASS":
        raise RuntimeError(f"release gate should pass after align: {ev_r['gates']['release_pointer']['reasons']}")

    # ---- 修复 G2：恢复站日志反向追放到原站（冲突被拦截登记）+ 检查点 ----
    replay_results = d.reverse_catchup_to_origin("remediate_checkpoint")
    conflict_entries = [
        {"service": svc_key, **r}
        for svc_key, svc_results in replay_results.items()
        for r in svc_results
        if r.get("status") == "conflict"
    ]
    d.mark("checkpoint_caught_up", "remediate_checkpoint",
           "reverse replay complete; checkpoint markers advanced; same-key divergence quarantined",
           replay_results=replay_results, conflict_count=len(conflict_entries))
    ev_c, recon_pre = d.evaluate("after_checkpoint_catchup",
                                 save_recon_as="reconciliation-pre-decision.json")
    if ev_c["gates"]["db_checkpoint"]["status"] != "PASS":
        raise RuntimeError(f"checkpoint gate should pass: {ev_c['gates']['db_checkpoint']['reasons']}")

    # ---- 导出须人工决定的数据清单（按 manual_key 去重，聚合多种冲突表现） ----
    manual_findings = [
        f for svc in recon_pre["services"] for f in svc["findings"] if f["requires_manual"]
    ]
    decisions: list[dict[str, Any]] = []
    seen_keys: set[str] = set()
    for f in manual_findings:
        if f["manual_key"] in seen_keys:
            continue
        seen_keys.add(f["manual_key"])
        related = [x for x in manual_findings if x["manual_key"] == f["manual_key"]]
        decisions.append({
            "manual_key": f["manual_key"],
            "service": f["service"],
            "biz_key": f["biz_key"],
            "kinds": sorted({x["kind"] for x in related}),
            "related_finding_ids": [x["id"] for x in related],
            "verdict": "keep_recovery",
            "chosen": "recovery_payload",
            "decided_by": "drill-operator(scripted adjudication fixture)",
            "decision_wall": wall_now(),
            "applied": False,
            "rationale": "故障期重试载荷（新报价 120）为客户端最新意图且已确认推送；"
                         "原站 U1 为失联前未确认写入，其下游效果经对账确认为 ACK 丢失的重复投递，应予冲正",
            "actions": [
                f"origin {f['service']} /admin/resolve choose=remote（同键异值以恢复站为准）",
                f"downstream compensate {d.plan.services[f['service']].idem['u1']}"
                "（冲正失联前静默落库的旧效果）",
                f"origin {f['service']} flush outbox U2（下游无效果，重投自动收敛）",
            ],
        })
    (d.dir / "manual-decisions.json").write_text(
        json.dumps({"decisions": decisions,
                    "note": "真实演练中此文件由值班操作员填写；工具不会静默裁决同键异值"},
                   ensure_ascii=False, indent=2), encoding="utf-8")
    d.mark("manual_decisions_required", "reconcile",
           f"{len(decisions)} 个业务键须人工决定（来自 {len(manual_findings)} 条冲突表现）",
           manual_keys=[x["manual_key"] for x in decisions],
           manual_findings=manual_findings)

    # 模拟人工审阅耗时
    time.sleep(C.MANUAL_REVIEW_DELAY_S)
    d.mark("manual_decisions_recorded", "manual", "scripted operator verdicts recorded")

    # ---- 执行裁决动作 ----
    applied_decisions = []
    for dec in decisions:
        svc, key = dec["service"], dec["biz_key"]
        if key.endswith("U1"):
            resp = d.admin_post("manual_apply", f"resolve divergence {svc}:{key} -> recovery",
                                f"{d.topo.ports.origin_url(svc)}/admin/resolve",
                                {"biz_key": key, "choose": "remote"})
            if not resp.ok:
                raise RuntimeError(f"resolve failed {svc}:{key}: {resp.text}")
            stale_idem_u1 = d.plan.services[svc].idem["u1"]
            comp = d.admin_post("manual_apply",
                                f"compensate stale downstream effect {stale_idem_u1}",
                                f"{d.topo.ports.downstream_url}/admin/compensate",
                                {"idem_key": stale_idem_u1})
            if not comp.ok:
                raise RuntimeError(f"compensate failed {svc}: {comp.text}")
        # U2：重投失败发件箱（故障规则 once 已触发，本次正常 ack）
        flush = d.admin_post("manual_apply", f"flush origin outbox {svc} (U2 re-push)",
                            f"{d.topo.ports.origin_url(svc)}/admin/flush-outbox")
        flush_states = [(o.get("idem_key"), o.get("state")) for o in (flush.data or {}).get("flushed", [])]
        dec["applied"] = True
        dec["applied_wall"] = wall_now()
        dec["flush_states"] = flush_states
        applied_decisions.append(dec)

    (d.topo.decisions_path).write_text(
        json.dumps({"decisions": applied_decisions}, ensure_ascii=False, indent=2), encoding="utf-8")
    (d.dir / "manual-decisions.json").write_text(
        json.dumps({"decisions": applied_decisions}, ensure_ascii=False, indent=2), encoding="utf-8")
    d.mark("remediation_applied", "manual",
           "divergence adopted on origin; stale downstream effects compensated; U2 re-pushed")

    # ---- 最终对账 + 最终门限：此刻才允许切回 ----
    ev_ok, recon_final = d.evaluate("all_gates_green_after_manual",
                                  decisions=applied_decisions,
                                  save_recon_as="reconciliation-final.json")
    if not ev_ok["cutback_allowed"]:
        raise RuntimeError(f"gated gates still not green: {ev_ok['blockers']}")
    eligible_s = d.rec.elapsed()
    reachable_s = d.anchors["origin_reachable"]
    d.mark("cutback_eligible", "gate",
           "三信号全部 PASS 且人工项已裁决执行 —— 首次满足切回条件",
           eligible_elapsed_s=eligible_s,
           reachable_elapsed_s=reachable_s,
           reachable_to_eligible_s=round(eligible_s - reachable_s, 3))

    # ---- 执行切回流量 ----
    sw = d.topo.switch_traffic("origin", "all derived cutback conditions satisfied")
    d.mark("cutback_executed", "cutback", "traffic pointer recovery -> origin (gated)",
           switch_seq=sw["pointer"]["switch_seq"])

    # ---- 切回后业务验证（读规范值 + 新写入落原站并推下游） ----
    verify = {}
    for sp in d.plan.services.values():
        key = sp.spec.key
        u1 = d.director_read("post_cutback", sp, sp.keys["u1"], f"post-cutback read U1 {key}")
        p1 = d.director_read("post_cutback", sp, sp.keys["p1"], f"post-cutback read P1 {key}")
        base = d.director_read("post_cutback", sp, sp.keys["base1"], f"post-cutback read BASE1 {key}")
        verify[key] = {
            "u1_status": u1.status,
            "u1_hash": ((u1.data or {}).get("record") or {}).get("payload_hash"),
            "u1_expected_retry_hash": sp.hashes["u1_retry"],
            "p1_status": p1.status,
            "base_status": base.status,
        }
        if u1.status != 200 or verify[key]["u1_hash"] != sp.hashes["u1_retry"]:
            raise RuntimeError(f"post-cutback U1 canonical mismatch {key}: {verify[key]}")
        if p1.status != 200 or base.status != 200:
            raise RuntimeError(f"post-cutback reads failed {key}: {verify[key]}")
        w = d.director_write(
            "post_cutback", sp, "after_cb",
            {"business": sp.keys["after_cb"], "amount": 99.0, "currency": "CNY",
             "stage": "post-cutback"},
        )
        if not w.ok or not (w.data or {}).get("push") or w.data["push"]["state"] != "acked":
            raise RuntimeError(f"post-cutback write failed {key}: {w.status} {w.text}")
        verify[key]["after_cb_status"] = w.status
        verify[key]["after_cb_push"] = w.data["push"]["state"]
        # 切回后新写入完成，发布一次检查点，保证最终门限评估的检查点标记追平头部
        cp = d.admin_post("post_cutback", f"origin {key} publish post-cutback checkpoint",
                          f"{d.topo.ports.origin_url(key)}/admin/publish-checkpoint")
        verify[key]["post_cutback_checkpoint_seq"] = (cp.data or {}).get("marker", {}).get("seq")
    d.mark("post_cutback_verified", "cutback",
           "post-cutback reads return canonical data; new writes land on origin and push acked",
           verify=verify)

    # 切回后再跑一次对账留证
    ev_post, recon_post = d.evaluate("post_cutback_reconciliation",
                                    decisions=applied_decisions,
                                    save_recon_as="reconciliation-post-cutback.json")
    d.mark("drill_complete", "done", "gated drill finished",
           cutback_allowed_post=ev_post["cutback_allowed"],
           final_totals=recon_post["totals"])

    (d.dir / "conflicts.json").write_text(json.dumps({
        "pre_decision_manual_findings": manual_findings,
        "replay_conflicts": conflict_entries,
        "decisions": applied_decisions,
    }, ensure_ascii=False, indent=2, default=str), encoding="utf-8")

    return {
        "mode": "gated",
        "shared": shared,
        "anchors": d.anchors,
        "gate_evals": d.gate_evals,
        "final_gate": ev_ok,
        "post_gate": ev_post,
        "recon_pre": recon_pre,
        "recon_final": recon_final,
        "recon_post": recon_post,
        "manual_decisions": applied_decisions,
        "manual_findings": manual_findings,
        "replay_conflicts": conflict_entries,
        "verify": verify,
        "client_traffic": d.client_traffic,
        "liveness_at_early_return": ev0["liveness"],
        "first_blockers": ev0["blockers"],
    }


# ---------------- Direct：只凭存活探测立即切回（对照复现冲突） ----------------

def run_direct(d: Drill) -> dict[str, Any]:
    shared = run_shared_incident(d)

    # 原站提前可达（陈旧发布）—— 与 gated 完全相同的世界
    d.topo.start_site("origin", release=C.STALE_RELEASE, schema=C.STALE_SCHEMA, epoch=C.STALE_EPOCH)
    for spec in C.SERVICES:
        deadline = time.monotonic() + C.HEALTH_TIMEOUT_S
        while time.monotonic() < deadline:
            if d.topo.health(d.topo.ports.origin_url(spec.key)):
                break
            time.sleep(C.HEALTH_INTERVAL_S)
    liveness = d.liveness_snapshot()
    d.mark("origin_reachable", "early_return",
           "origin reachable (stale release); naive operator treats health 200 as completion",
           health=liveness)

    # 此刻门限证据也采集一份（证明若推导三信号会拦截），但不影响 naive 切换
    ev_at_switch, recon_at_switch = d.evaluate("direct:evidence_at_health_trigger",
                                               save_recon_as="reconciliation-at-switch.json")

    # 唯一切回触发条件：origin /health 200 → 立即切回
    sw = d.topo.switch_traffic("origin", "NAIVE direct cutback: origin health probe OK")
    d.mark("naive_cutback_executed", "direct_cutback",
           "traffic switched recovery -> origin immediately on liveness only",
           switch_seq=sw["pointer"]["switch_seq"],
           gates_would_block=not ev_at_switch["cutback_allowed"],
           blockers=ev_at_switch["blockers"][:20])

    # ---- 切回后业务观测：把冲突真实打出来 ----
    observations: list[dict[str, Any]] = []
    for sp in d.plan.services.values():
        key = sp.spec.key
        obs: dict[str, Any] = {"service": key, "biz_keys": {}}

        def record_obs(tag: str, resp: Any, expect: str) -> None:
            obs["biz_keys"][tag] = {
                "key": sp.keys[tag] if tag in sp.keys else tag,
                "status": resp.status,
                "ok": resp.ok,
                "expect": expect,
                "payload_hash": ((resp.data or {}).get("record") or {}).get("payload_hash"),
                "error": (resp.data or {}).get("error") if isinstance(resp.data, dict) else None,
                "response_excerpt": (resp.data if resp.data is not None else resp.text[:300]),
            }

        r_base = d.director_read("direct_observe", sp, sp.keys["base1"], "direct read BASE1")
        record_obs("base1", r_base, "200")
        r_c1 = d.director_read("direct_observe", sp, sp.keys["c1"], "direct read C1")
        record_obs("c1", r_c1, "200")
        r_u1 = d.director_read("direct_observe", sp, sp.keys["u1"], "direct read U1 (stale payload)")
        record_obs("u1", r_u1, "200 but ORIGIN stale hash")
        obs["biz_keys"]["u1"]["expected_origin_hash"] = sp.hashes["u1_origin"]
        obs["biz_keys"]["u1"]["recovery_retry_hash"] = sp.hashes["u1_retry"]
        obs["biz_keys"]["u1"]["hash_matches_origin_stale"] = (
            obs["biz_keys"]["u1"]["payload_hash"] == sp.hashes["u1_origin"])

        r_p1 = d.director_read("direct_observe", sp, sp.keys["p1"], "direct read P1 (recovery-only)")
        record_obs("p1", r_p1, "404 missing on origin")
        r_r1 = d.director_read("direct_observe", sp, sp.keys["r1"], "direct read R1 (recovery-only)")
        record_obs("r1", r_r1, "404 missing on origin")

        # 新 schema 写入打到旧发布 → 422
        w_v2 = d.director_write(
            "direct_observe", sp, "direct_v2",
            {"business": sp.keys["direct_v2"], "amount": 1.0, "schema_stage": "v2-payload"},
            schema=C.CURRENT_SCHEMA, label="direct write schema-v2 to stale origin")
        obs["write_v2"] = {"status": w_v2.status,
                            "error": (w_v2.data or {}).get("error") if isinstance(w_v2.data, dict) else None,
                            "detail": (w_v2.data or {}).get("detail") if isinstance(w_v2.data, dict) else None}
        # 旧 schema 写入能成功，但只落在陈旧原站，制造新的分叉
        w_v1 = d.director_write(
            "direct_observe", sp, "direct_v1",
            {"business": sp.keys["direct_v1"], "amount": 2.0},
            schema=C.STALE_SCHEMA, label="direct write schema-v1 to stale origin")
        obs["write_v1"] = {"status": w_v1.status,
                            "push": (w_v1.data or {}).get("push") if w_v1.ok else None}
        observations.append(obs)

    d.mark("observe_done", "direct_observe",
           "post-direct-cutback observations collected", observations=observations)

    # 事后对账 + 门限评估（不做任何修复），固化“直接切回复现的冲突”
    ev_post, recon_post = d.evaluate("direct:post_cutback_reconciliation",
                                      save_recon_as="reconciliation-post-direct.json")
    d.mark("direct_complete", "done", "direct comparison drill finished",
           cutback_allowed_post=ev_post["cutback_allowed"],
           totals=recon_post["totals"],
           observations=observations)

    return {
        "mode": "direct",
        "shared": shared,
        "anchors": d.anchors,
        "gate_evals": d.gate_evals,
        "gate_at_switch": ev_at_switch,
        "recon_at_switch": recon_at_switch,
        "post_gate": ev_post,
        "recon_post": recon_post,
        "observations": observations,
        "client_traffic": d.client_traffic,
        "liveness_at_switch": liveness,
    }
