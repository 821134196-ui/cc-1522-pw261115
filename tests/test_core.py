"""核心推导逻辑与存储的单元测试（无网络、无 subprocess）。"""
import json
import tempfile
import unittest
from pathlib import Path

from recovery_drill.gates import evaluate_cutback, gate_checkpoint, gate_release
from recovery_drill.reconcile import classify
from recovery_drill.store import ServiceStore, canonical_hash


def make_store(tmp: Path, role: str = "origin", service: str = "order",
               release: str = "26.11/1522", schema: int = 2, epoch: int = 7):
    return ServiceStore(
        tmp / f"{role}-{service}.db", role=role, service=service,
        release_id=release, schema_version=schema, pointer_epoch=epoch,
        marker_path=tmp / f"{role}-{service}.json",
    )


class StoreReplayTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="drill-test-"))

    def test_commit_and_hash(self):
        s = make_store(self.tmp)
        c = s.commit_write(write_id="W1", biz_key="ORD-1",
                           payload={"amount": 100}, source_site="origin", idem_key="i1")
        self.assertEqual(c["payload_hash"], canonical_hash({"amount": 100}))
        rec = s.get_record("ORD-1")
        self.assertEqual(rec["version"], 1)
        self.assertEqual(len(s.outbox_list()), 1)

    def test_replay_clean_apply_and_conflict(self):
        origin = make_store(self.tmp / "o", role="origin")
        recovery = make_store(self.tmp / "r", role="recovery")
        origin.commit_write(write_id="W-U1-ORIG", biz_key="ORD-U1",
                             payload={"amount": 100}, source_site="origin")
        recovery.commit_write(write_id="W-U1-RETRY", biz_key="ORD-U1",
                               payload={"amount": 120}, source_site="recovery")
        # 干净键 P1 重放
        recovery.commit_write(write_id="W-P1", biz_key="ORD-P1",
                              payload={"amount": 50}, source_site="recovery")
        p1_entry = [e for e in recovery.log_entries() if e["write_id"] == "W-P1"][0]
        res = origin.apply_remote_entry(p1_entry)
        self.assertEqual(res["status"], "applied")
        self.assertIsNotNone(origin.get_record("ORD-P1"))

        # 同键异值 → 冲突，不覆盖
        u1_entry = [e for e in recovery.log_entries() if e["write_id"] == "W-U1-RETRY"][0]
        res = origin.apply_remote_entry(u1_entry)
        self.assertEqual(res["status"], "conflict")
        self.assertEqual(origin.get_record("ORD-U1")["payload_hash"],
                         canonical_hash({"amount": 100}))
        self.assertEqual(len(origin.open_conflicts()), 1)

        # 幂等重放
        self.assertEqual(origin.apply_remote_entry(u1_entry)["status"], "duplicate")

        # 人工裁决采纳远端
        out = origin.resolve_conflict("ORD-U1", "remote")
        self.assertEqual(out["decision"], "keep_remote")
        self.assertEqual(origin.get_record("ORD-U1")["payload_hash"],
                         canonical_hash({"amount": 120}))
        self.assertEqual(origin.open_conflicts(), [])

    def test_checkpoint_marker(self):
        s = make_store(self.tmp)
        s.commit_write(write_id="W1", biz_key="K1", payload={"a": 1}, source_site="origin")
        marker = s.publish_checkpoint()
        self.assertTrue(marker["wal_checkpoint"].startswith("busy=0"))
        self.assertEqual(marker["seq"], s.head_seq())
        self.assertTrue(s.marker_path.exists())


class GateTests(unittest.TestCase):
    POINTER = {"release_id": "26.11/1522", "epoch": 7, "schema_version": 2}

    def _rel_evidence(self, origin_release="26.11/1522", schema=2, epoch=7, reachable=True):
        return {
            svc: {"origin": (
                {"release_id": origin_release, "schema_version": schema,
                 "pointer_epoch": epoch} if reachable else {}),
                "recovery": {}}
            for svc in ("order", "payment", "inventory")
        }

    def test_release_gate_blocks_stale_origin(self):
        g = gate_release(self.POINTER, self._rel_evidence(
            origin_release="26.10/1490", schema=1, epoch=6))
        self.assertFalse(g["ok"])
        self.assertTrue(any("release_mismatch" in r for r in g["reasons"]))
        self.assertTrue(any("schema_too_old" in r for r in g["reasons"]))
        self.assertTrue(any("pointer_epoch_stale" in r for r in g["reasons"]))

    def test_release_gate_passes_when_aligned(self):
        g = gate_release(self.POINTER, self._rel_evidence())
        self.assertTrue(g["ok"], g["reasons"])

    def test_checkpoint_gate_uses_write_id_coverage(self):
        ev = {
            svc: {
                "origin": {"write_ids": ["W-base"], "head_seq": 1,
                           "marker": {"seq": 1, "wal_checkpoint": "busy=0 log=0 checkpointed=0"}},
                "recovery": {"write_ids": ["W-base", "W-p1"], "head_seq": 2},
            }
            for svc in ("order", "payment", "inventory")
        }
        g = gate_checkpoint(ev)
        self.assertFalse(g["ok"])
        self.assertTrue(any("missing_recovery_write_ids" in r for r in g["reasons"]))

        for svc in ev:
            ev[svc]["origin"]["write_ids"].append("W-p1")
            ev[svc]["origin"]["head_seq"] = 2
            ev[svc]["origin"]["marker"] = {
                "seq": 2, "wal_checkpoint": "busy=0 log=0 checkpointed=2"}
        g = gate_checkpoint(ev)
        self.assertTrue(g["ok"], g["reasons"])

    def test_liveness_never_alone_allows(self):
        # 存活全绿，但三信号全红
        ev = evaluate_cutback(
            pointer=self.POINTER,
            release_evidence=self._rel_evidence(
                origin_release="26.10/1490", schema=1, epoch=6),
            checkpoint_evidence={
                svc: {"origin": {"write_ids": [], "head_seq": 0, "marker": None},
                      "recovery": {"write_ids": ["X"], "head_seq": 1}}
                for svc in ("order", "payment", "inventory")
            },
            recon={"services": [], "totals": {"blocking": 0, "manual": 0}},
            liveness={f"origin:{s}": True for s in ("order", "payment", "inventory")},
        )
        self.assertTrue(all(ev["liveness"].values()))
        self.assertFalse(ev["cutback_allowed"])
        self.assertFalse(ev["liveness_used_as_gate"])

    def test_all_three_gates_green_allows(self):
        rel = self._rel_evidence()
        cp = {
            svc: {
                "origin": {"write_ids": ["W1"], "head_seq": 1,
                           "marker": {"seq": 1, "wal_checkpoint": "busy=0 log=0 checkpointed=1"}},
                "recovery": {"write_ids": ["W1"], "head_seq": 1},
            }
            for svc in ("order", "payment", "inventory")
        }
        recon = {"services": [{"service": s, "findings": [], "counts": {}}
                              for s in ("order", "payment", "inventory")],
                 "totals": {"blocking": 0, "manual": 0}}
        ev = evaluate_cutback(pointer=self.POINTER, release_evidence=rel,
                               checkpoint_evidence=cp, recon=recon)
        self.assertTrue(ev["cutback_allowed"], ev["blockers"])


class ReconcileClassifyTests(unittest.TestCase):
    def test_classify_conflict_duplicate_and_recovery_only(self):
        ev = {
            "service": "order",
            "origin": {"records": [
                {"biz_key": "ORD-U1", "write_id": "WO", "payload_hash": "h-old",
                 "payload": {"amount": 100}},
                {"biz_key": "ORD-U2", "write_id": "WU2", "payload_hash": "h-u2",
                 "payload": {"amount": 200}},
            ], "outbox": [
                {"biz_key": "ORD-U2", "idem_key": "i-u2", "state": "failed"},
            ], "conflicts": []},
            "recovery": {"records": [
                {"biz_key": "ORD-U1", "write_id": "WR", "payload_hash": "h-new",
                 "payload": {"amount": 120}},
                {"biz_key": "ORD-P1", "write_id": "WP1", "payload_hash": "h-p1",
                 "payload": {"amount": 50}},
            ], "outbox": [], "conflicts": []},
            "downstream": [
                {"idem_key": "i-u1-orig", "biz_key": "ORD-U1", "payload_hash": "h-old",
                 "write_id": "WO", "compensated": 0},
                {"idem_key": "i-u1-retry", "biz_key": "ORD-U1", "payload_hash": "h-new",
                 "write_id": "WR", "compensated": 0},
            ],
        }
        result = classify(ev)
        kinds = {f["kind"]: f for f in result["findings"]}
        self.assertIn("divergent_same_key", kinds)
        self.assertTrue(kinds["divergent_same_key"]["requires_manual"])
        self.assertIn("downstream_duplicate_effect", kinds)
        self.assertIn("recovery_only", kinds)
        self.assertIn("origin_only_unconfirmed_push", kinds)
        self.assertEqual(result["counts"]["manual"], 2)  # divergent + duplicate
        self.assertGreaterEqual(result["counts"]["blocking"], 2)  # recovery_only + u2


if __name__ == "__main__":
    unittest.main(verbosity=2)
