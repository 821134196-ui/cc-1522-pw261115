"""业务对账：对比 原站 / 恢复站 / 下游 三方证据并分类差异。

分类结果是切回门限 D 的输入；所有分类逻辑纯函数化，便于单测。
"""
from __future__ import annotations

from typing import Any

from .httpkit import get_json


def collect_service_evidence(topology, service_key: str) -> dict[str, Any]:
    """通过各服务管理端点采集一个业务域的三方证据。"""
    ports = topology.ports
    origin = get_json(f"{ports.origin_url(service_key)}/admin/evidence", timeout=8)
    recovery = get_json(f"{ports.recovery_url(service_key)}/admin/evidence", timeout=8)
    downstream = get_json(
        f"{ports.downstream_url}/admin/evidence?service={service_key}", timeout=8
    )
    return {
        "service": service_key,
        "collected_wall": __import__("recovery_drill.util", fromlist=["wall_now"]).wall_now(),
        "origin": origin,
        "recovery": recovery,
        "downstream": downstream.get("effects", []),
    }


def _rec_map(evidence_side: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {r["biz_key"]: r for r in evidence_side.get("records", [])}


def _effects_by_key(effects: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    out: dict[str, list[dict[str, Any]]] = {}
    for e in effects:
        out.setdefault(e["biz_key"], []).append(e)
    return out


def classify(ev: dict[str, Any]) -> dict[str, Any]:
    """把一份三方证据分类为 findings 列表。

    finding 字段：
      id / service / biz_key / kind / severity(info|blocking|manual)
      requires_manual / auto_remediable / manual_key / detail
    """
    service = ev["service"]
    origin = ev["origin"]
    recovery = ev["recovery"]
    effects = ev.get("downstream", [])

    om = _rec_map(origin)
    rm = _rec_map(recovery)
    ebk = _effects_by_key(effects)

    # 各站发件箱状态（按 biz_key 聚合，取最新一条）
    outbox_by_key: dict[str, list[dict[str, Any]]] = {}
    for ob in origin.get("outbox", []):
        outbox_by_key.setdefault(ob["biz_key"], []).append(
            {"site": "origin", **ob}
        )
    for ob in recovery.get("outbox", []):
        outbox_by_key.setdefault(ob["biz_key"], []).append(
            {"site": "recovery", **ob}
        )

    findings: list[dict[str, Any]] = []

    def add(kind: str, biz_key: str, *, severity: str, requires_manual: bool = False,
            auto_remediable: bool = False, reason: str = "", **detail: Any) -> None:
        findings.append({
            "id": f"{service}:{biz_key}:{kind}",
            "service": service,
            "biz_key": biz_key,
            "kind": kind,
            "severity": severity,
            "requires_manual": requires_manual,
            "auto_remediable": auto_remediable,
            "manual_key": f"{service}:{biz_key}",
            "reason": reason,
            "detail": detail,
        })

    all_keys = sorted(set(om) | set(rm) | set(ebk))
    for key in all_keys:
        o = om.get(key)
        r = rm.get(key)
        key_effects = ebk.get(key, [])
        active_effects = [e for e in key_effects if not e.get("compensated")]
        compensated = [e for e in key_effects if e.get("compensated")]

        # ---- 站点间记录对比 ----
        if o and r:
            if o["payload_hash"] == r["payload_hash"]:
                add("converged", key, severity="info",
                    origin_hash=o["payload_hash"], recovery_hash=r["payload_hash"],
                    resolution=o.get("resolution") or r.get("resolution"))
            else:
                add(
                    "divergent_same_key", key,
                    severity="manual", requires_manual=True,
                    origin={"write_id": o["write_id"], "hash": o["payload_hash"],
                            "payload": o["payload"], "resolution": o.get("resolution")},
                    recovery={"write_id": r["write_id"], "hash": r["payload_hash"],
                              "payload": r["payload"], "resolution": r.get("resolution")},
                    downstream_active=[
                        {"idem_key": e["idem_key"], "hash": e["payload_hash"],
                         "write_id": e.get("write_id"), "received_wall": e.get("received_wall")}
                        for e in active_effects
                    ],
                    reason="同一业务键在原站与恢复站存在不同载荷（失联前未确认写入与故障期重试碰撞），"
                           "自动化不得静默覆盖，须人工裁决保留哪一份",
                )
        elif r and not o:
            add(
                "recovery_only", key,
                severity="blocking", auto_remediable=True,
                recovery={"write_id": r["write_id"], "hash": r["payload_hash"],
                          "payload": r["payload"]},
                reason="恢复站故障期写入尚未反向复制到原站；若此刻直接切回，该记录在原站不可见",
            )
        elif o and not r:
            obs = [x for x in outbox_by_key.get(key, []) if x["site"] == "origin"]
            states = {x["state"] for x in obs}
            if "unknown" in states:
                delivered = [e for e in key_effects if e.get("payload_hash") == o["payload_hash"]]
                add(
                    "origin_only_in_doubt", key,
                    severity="manual" if delivered else "blocking",
                    requires_manual=bool(delivered),
                    auto_remediable=not delivered,
                    origin={"write_id": o["write_id"], "hash": o["payload_hash"],
                            "payload": o["payload"]},
                    outbox=obs,
                    downstream_matched=bool(delivered),
                    reason=("失联前推送未获确认；对账下游实际落库情况："
                            + ("已发现匹配效果（ACK 丢失），可能产生重复副作用，需人工裁决/冲正"
                               if delivered else "下游无匹配效果，可在切回后重投自动收敛")),
                )
            elif states & {"pending", "failed"}:
                add(
                    "origin_only_unconfirmed_push", key,
                    severity="blocking", auto_remediable=True,
                    origin={"write_id": o["write_id"], "hash": o["payload_hash"]},
                    outbox=obs,
                    reason="原站有已提交记录但下游推送未成功；检查点追平后重投发件箱即可自动收敛",
                )
            else:
                add("origin_only", key, severity="info",
                    origin_hash=o["payload_hash"], reason="仅原站存在（事故前数据，属正常）")

        # ---- 下游副作用对比 ----
        if len(active_effects) > 1:
            hashes = {e["payload_hash"] for e in active_effects}
            add(
                "downstream_duplicate_effect", key,
                severity="manual", requires_manual=True,
                effects=[
                    {"idem_key": e["idem_key"], "hash": e["payload_hash"],
                     "write_id": e.get("write_id"), "received_wall": e.get("received_wall")}
                    for e in active_effects
                ],
                distinct_payloads=len(hashes),
                reason="下游同一业务键存在多条未冲正效果（至少一条来自失联前未确认推送、"
                       "一条来自故障期重试），直接切回会让结算/履约重复执行，须人工冲正",
            )
        for e in compensated:
            add("downstream_effect_compensated", key, severity="info",
                idem_key=e["idem_key"], compensated_wall=e.get("compensated_wall"))

    # 原站/恢复站登记但尚未裁决的冲突表条目
    for c in origin.get("conflicts", []):
        if c["status"] == "open":
            add(
                "open_conflict_record", c["biz_key"],
                severity="manual", requires_manual=True,
                conflict_id=c["id"], decision=c.get("decision"),
                reason="原站冲突表存在未裁决的同键异值重放冲突",
            )

    blocking = [f for f in findings if f["severity"] == "blocking"]
    manual = [f for f in findings if f["requires_manual"]]
    return {
        "service": service,
        "findings": findings,
        "counts": {
            "total": len(findings),
            "blocking": len(blocking),
            "manual": len(manual),
            "divergent": sum(1 for f in findings if f["kind"] == "divergent_same_key"),
            "recovery_only": sum(1 for f in findings if f["kind"] == "recovery_only"),
            "duplicate_effect": sum(1 for f in findings if f["kind"] == "downstream_duplicate_effect"),
        },
        "blocking_keys": sorted({f["manual_key"] for f in blocking}),
        "manual_keys": sorted({f["manual_key"] for f in manual}),
    }


def reconcile_all(topology) -> dict[str, Any]:
    services = []
    for spec in __import__("recovery_drill.config", fromlist=["SERVICES"]).SERVICES:
        ev = collect_service_evidence(topology, spec.key)
        services.append(classify(ev))
    totals = {
        "blocking": sum(s["counts"]["blocking"] for s in services),
        "manual": sum(s["counts"]["manual"] for s in services),
        "divergent": sum(s["counts"]["divergent"] for s in services),
        "recovery_only": sum(s["counts"]["recovery_only"] for s in services),
        "duplicate_effect": sum(s["counts"]["duplicate_effect"] for s in services),
    }
    return {"services": services, "totals": totals}
