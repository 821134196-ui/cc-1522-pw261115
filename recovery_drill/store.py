"""本地 SQLite 状态层。

每个业务服务（原站/替身恢复站 × 三个业务域）各持一个库：

* ``write_log``   —— 只增写日志（带本地 seq 与全局 write_id），是检查点/复制的依据；
* ``records``     —— 业务键当前值（对账对象）；
* ``outbox``      —— 向下游推送的发件箱（pending/acked/unknown/failed）；
* ``conflicts``   —— 同键不同值的重放冲突（必须人工裁决）；
* ``meta``        —— 检查点 seq、发布版本等。

下游服务另用 ``DownstreamStore`` 保存投递效果（幂等键去重 + 补偿标记）。
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import threading
from pathlib import Path
from typing import Any

from .util import wall_now


def canonical_hash(payload: Any) -> str:
    blob = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:16]


def _atomic_write_json(path: Path, obj: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, path)


class ServiceStore:
    def __init__(
        self,
        db_path: str | Path,
        role: str,
        service: str,
        release_id: str,
        schema_version: int,
        pointer_epoch: int,
        marker_path: str | Path | None = None,
    ):
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.role = role
        self.service = service
        self.marker_path = Path(marker_path) if marker_path else None
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self._init_schema()
        # 进程加载的发布版本以启动参数/load-release 为准（模拟发布指针在本站的落地）
        self.meta_set("role", role)
        self.meta_set("service", service)
        self.set_release(release_id, schema_version, pointer_epoch)

    def _init_schema(self) -> None:
        with self._lock:
            self.conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS meta (
                    k TEXT PRIMARY KEY,
                    v TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS write_log (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    write_id TEXT UNIQUE NOT NULL,
                    source_seq INTEGER,
                    biz_key TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    payload_hash TEXT NOT NULL,
                    source_site TEXT NOT NULL,
                    service TEXT NOT NULL,
                    release_id TEXT,
                    schema_version INTEGER,
                    created_wall TEXT,
                    apply_state TEXT NOT NULL DEFAULT 'local'
                        CHECK (apply_state IN ('local','applied','conflict','resolved','superseded'))
                );
                CREATE TABLE IF NOT EXISTS records (
                    biz_key TEXT PRIMARY KEY,
                    write_id TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    payload_hash TEXT NOT NULL,
                    version INTEGER NOT NULL DEFAULT 1,
                    site TEXT NOT NULL,
                    updated_wall TEXT NOT NULL,
                    resolution TEXT
                );
                CREATE TABLE IF NOT EXISTS outbox (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    write_id TEXT NOT NULL,
                    biz_key TEXT NOT NULL,
                    idem_key TEXT UNIQUE NOT NULL,
                    payload TEXT NOT NULL,
                    state TEXT NOT NULL DEFAULT 'pending'
                        CHECK (state IN ('pending','acked','unknown','failed')),
                    attempts INTEGER NOT NULL DEFAULT 0,
                    last_error TEXT,
                    updated_wall TEXT
                );
                CREATE TABLE IF NOT EXISTS conflicts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    biz_key TEXT NOT NULL,
                    local_write_id TEXT NOT NULL,
                    remote_write_id TEXT NOT NULL,
                    local_hash TEXT NOT NULL,
                    remote_hash TEXT NOT NULL,
                    detail TEXT,
                    status TEXT NOT NULL DEFAULT 'open'
                        CHECK (status IN ('open','decided')),
                    decision TEXT,
                    created_wall TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS audit (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    wall TEXT NOT NULL,
                    action TEXT NOT NULL,
                    detail TEXT
                );
                """
            )
            self.conn.commit()

    # ---------- meta / release ----------
    def meta_get(self, key: str, default: str | None = None) -> str | None:
        with self._lock:
            row = self.conn.execute("SELECT v FROM meta WHERE k=?", (key,)).fetchone()
            return row["v"] if row else default

    def meta_set(self, key: str, value: Any) -> None:
        with self._lock:
            self.conn.execute(
                "INSERT INTO meta(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (key, str(value)),
            )
            self.conn.commit()

    def set_release(self, release_id: str, schema_version: int, pointer_epoch: int) -> None:
        self.meta_set("release_id", release_id)
        self.meta_set("schema_version", int(schema_version))
        self.meta_set("pointer_epoch", int(pointer_epoch))

    def release_info(self) -> dict[str, Any]:
        return {
            "release_id": self.meta_get("release_id"),
            "schema_version": int(self.meta_get("schema_version", "1")),
            "pointer_epoch": int(self.meta_get("pointer_epoch", "0")),
        }

    def audit(self, action: str, detail: str = "") -> None:
        with self._lock:
            self.conn.execute(
                "INSERT INTO audit(wall,action,detail) VALUES(?,?,?)",
                (wall_now(), action, detail),
            )
            self.conn.commit()

    # ---------- writes ----------
    def commit_write(
        self,
        *,
        write_id: str,
        biz_key: str,
        payload: dict[str, Any],
        source_site: str,
        idem_key: str | None = None,
    ) -> dict[str, Any]:
        """提交一笔业务写入（含写日志、当前记录、可选发件箱）。"""
        payload_json = json.dumps(payload, ensure_ascii=False, sort_keys=True)
        phash = canonical_hash(payload)
        rel = self.release_info()
        now = wall_now()
        with self._lock:
            cur = self.conn.execute(
                """INSERT INTO write_log
                   (write_id,biz_key,payload,payload_hash,source_site,service,
                    release_id,schema_version,created_wall,apply_state)
                   VALUES (?,?,?,?,?,?,?,?,?, 'local')""",
                (
                    write_id,
                    biz_key,
                    payload_json,
                    phash,
                    source_site,
                    self.service,
                    rel["release_id"],
                    rel["schema_version"],
                    now,
                ),
            )
            seq = cur.lastrowid
            self.conn.execute(
                """INSERT INTO records(biz_key,write_id,payload,payload_hash,version,site,updated_wall,resolution)
                   VALUES (?,?,?,?,1,?,?,NULL)
                   ON CONFLICT(biz_key) DO UPDATE SET
                     write_id=excluded.write_id,
                     payload=excluded.payload,
                     payload_hash=excluded.payload_hash,
                     version=records.version+1,
                     site=excluded.site,
                     updated_wall=excluded.updated_wall,
                     resolution=NULL""",
                (biz_key, write_id, payload_json, phash, self.role, now),
            )
            outbox_id = None
            if idem_key:
                oc = self.conn.execute(
                    """INSERT INTO outbox(write_id,biz_key,idem_key,payload,state,updated_wall)
                       VALUES (?,?,?,?, 'pending', ?)""",
                    (write_id, biz_key, idem_key, payload_json, now),
                )
                outbox_id = oc.lastrowid
            self.conn.commit()
        return {
            "seq": seq,
            "write_id": write_id,
            "biz_key": biz_key,
            "payload": payload,
            "payload_hash": phash,
            "outbox_id": outbox_id,
            "committed_wall": now,
        }

    def set_outbox_state(self, outbox_id: int, state: str, error: Any = None) -> None:
        if error is not None and not isinstance(error, str):
            error = json.dumps(error, ensure_ascii=False, default=str)
        with self._lock:
            self.conn.execute(
                "UPDATE outbox SET state=?, attempts=attempts+1, last_error=?, updated_wall=? WHERE id=?",
                (state, error, wall_now(), outbox_id),
            )
            self.conn.commit()

    def outbox_list(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute("SELECT * FROM outbox ORDER BY id").fetchall()
        return [dict(r) for r in rows]

    def retryable_outbox(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM outbox WHERE state IN ('pending','failed') ORDER BY id"
            ).fetchall()
        return [dict(r) for r in rows]

    # ---------- reads / log ----------
    def get_record(self, biz_key: str) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute("SELECT * FROM records WHERE biz_key=?", (biz_key,)).fetchone()
        return dict(row) if row else None

    def list_records(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute("SELECT * FROM records ORDER BY biz_key").fetchall()
        out = []
        for r in rows:
            d = dict(r)
            d["payload_obj"] = json.loads(d["payload"])
            out.append(d)
        return out

    def log_entries(self, since_seq: int = 0) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM write_log WHERE seq>? ORDER BY seq", (since_seq,)
            ).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            d["payload_obj"] = json.loads(d["payload"])
            out.append(d)
        return out

    def all_write_ids(self) -> set[str]:
        with self._lock:
            rows = self.conn.execute("SELECT write_id FROM write_log").fetchall()
        return {r["write_id"] for r in rows}

    def head_seq(self) -> int:
        with self._lock:
            row = self.conn.execute("SELECT COALESCE(MAX(seq),0) AS m FROM write_log").fetchone()
        return int(row["m"])

    def open_conflicts(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM conflicts WHERE status='open' ORDER BY id"
            ).fetchall()
        return [dict(r) for r in rows]

    # ---------- checkpoint ----------
    def publish_checkpoint(self) -> dict[str, Any]:
        """执行 SQLite WAL 检查点并写检查点标记（seq/write_id 即数据库检查点位置）。"""
        with self._lock:
            cp = self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
            row = self.conn.execute(
                "SELECT seq, write_id FROM write_log ORDER BY seq DESC LIMIT 1"
            ).fetchone()
            seq = int(row["seq"]) if row else 0
            write_id = row["write_id"] if row else None
            marker = {
                "role": self.role,
                "service": self.service,
                "seq": seq,
                "write_id": write_id,
                "wall": wall_now(),
                "wal_checkpoint": f"busy={cp[0]} log={cp[1]} checkpointed={cp[2]}",
                "sqlite": sqlite3.sqlite_version,
            }
            self.meta_set("checkpoint_seq", seq)
            self.meta_set("checkpoint_write_id", write_id or "")
        if self.marker_path:
            _atomic_write_json(self.marker_path, marker)
        self.audit("publish_checkpoint", f"seq={seq} write_id={write_id}")
        return marker

    def read_marker(self) -> dict[str, Any] | None:
        if self.marker_path and self.marker_path.exists():
            return json.loads(self.marker_path.read_text(encoding="utf-8"))
        return None

    # ---------- cross-site replay (merge-safe) ----------
    def apply_remote_entry(self, entry: dict[str, Any]) -> dict[str, Any]:
        """幂等应用对端写日志条目；同键不同值不覆盖，转冲突表等待人工裁决。"""
        write_id = entry["write_id"]
        biz_key = entry["biz_key"]
        payload_json = json.dumps(entry.get("payload_obj", entry.get("payload")),
                                  ensure_ascii=False, sort_keys=True)
        phash = entry.get("payload_hash") or canonical_hash(
            entry.get("payload_obj", entry.get("payload"))
        )
        now = wall_now()
        with self._lock:
            exists = self.conn.execute(
                "SELECT 1 FROM write_log WHERE write_id=?", (write_id,)
            ).fetchone()
            if exists:
                return {"status": "duplicate", "write_id": write_id, "biz_key": biz_key}
            local_rec = self.conn.execute(
                "SELECT * FROM records WHERE biz_key=?", (biz_key,)
            ).fetchone()
            if local_rec is None:
                self.conn.execute(
                    """INSERT INTO write_log
                       (write_id,source_seq,biz_key,payload,payload_hash,source_site,service,
                        release_id,schema_version,created_wall,apply_state)
                       VALUES (?,?,?,?,?,?,?,?,?,?,'applied')""",
                    (
                        write_id,
                        entry.get("seq"),
                        biz_key,
                        payload_json,
                        phash,
                        entry.get("source_site", "recovery"),
                        self.service,
                        entry.get("release_id"),
                        entry.get("schema_version"),
                        entry.get("created_wall", now),
                    ),
                )
                self.conn.execute(
                    """INSERT INTO records(biz_key,write_id,payload,payload_hash,version,site,updated_wall,resolution)
                       VALUES (?,?,?,?,1,?,?, 'replayed')""",
                    (biz_key, write_id, payload_json, phash, self.role, now),
                )
                self.conn.commit()
                return {"status": "applied", "write_id": write_id, "biz_key": biz_key}

            local_hash = local_rec["payload_hash"]
            if local_hash == phash:
                self.conn.execute(
                    """INSERT INTO write_log
                       (write_id,source_seq,biz_key,payload,payload_hash,source_site,service,
                        release_id,schema_version,created_wall,apply_state)
                       VALUES (?,?,?,?,?,?,?,?,?,?,'applied')""",
                    (
                        write_id, entry.get("seq"), biz_key, payload_json, phash,
                        entry.get("source_site", "recovery"), self.service,
                        entry.get("release_id"), entry.get("schema_version"),
                        entry.get("created_wall", now),
                    ),
                )
                self.conn.commit()
                return {"status": "aligned", "write_id": write_id, "biz_key": biz_key}

            # 同键不同值：保留本地记录，登记冲突，绝不静默覆盖
            cur = self.conn.execute(
                """INSERT INTO conflicts(biz_key,local_write_id,remote_write_id,
                                         local_hash,remote_hash,detail,created_wall)
                   VALUES (?,?,?,?,?,?,?)""",
                (
                    biz_key,
                    local_rec["write_id"],
                    write_id,
                    local_hash,
                    phash,
                    json.dumps(
                        {
                            "local_payload": json.loads(local_rec["payload"]),
                            "remote_payload": json.loads(payload_json),
                        },
                        ensure_ascii=False,
                    ),
                    now,
                ),
            )
            conflict_id = cur.lastrowid
            self.conn.execute(
                """INSERT INTO write_log
                   (write_id,source_seq,biz_key,payload,payload_hash,source_site,service,
                    release_id,schema_version,created_wall,apply_state)
                   VALUES (?,?,?,?,?,?,?,?,?,?,'conflict')""",
                (
                    write_id, entry.get("seq"), biz_key, payload_json, phash,
                    entry.get("source_site", "recovery"), self.service,
                    entry.get("release_id"), entry.get("schema_version"),
                    entry.get("created_wall", now),
                ),
            )
            self.conn.commit()
            return {
                "status": "conflict",
                "conflict_id": conflict_id,
                "write_id": write_id,
                "biz_key": biz_key,
                "local_hash": local_hash,
                "remote_hash": phash,
            }

    def resolve_conflict(self, biz_key: str, choose: str) -> dict[str, Any]:
        """人工裁决落地：choose='remote' 以对端（恢复站）值为规范；'local' 保留本站值。"""
        with self._lock:
            conflict = self.conn.execute(
                "SELECT * FROM conflicts WHERE biz_key=? AND status='open' ORDER BY id DESC LIMIT 1",
                (biz_key,),
            ).fetchone()
            if conflict is None:
                raise KeyError(f"no open conflict for {biz_key}")
            now = wall_now()
            if choose == "remote":
                remote = self.conn.execute(
                    "SELECT * FROM write_log WHERE write_id=?", (conflict["remote_write_id"],)
                ).fetchone()
                self.conn.execute(
                    """UPDATE records SET write_id=?, payload=?, payload_hash=?,
                       version=version+1, updated_wall=?, resolution='adopted_remote'
                       WHERE biz_key=?""",
                    (remote["write_id"], remote["payload"], remote["payload_hash"], now, biz_key),
                )
                self.conn.execute(
                    "UPDATE write_log SET apply_state='resolved' WHERE write_id=?",
                    (conflict["remote_write_id"],),
                )
                decision = "keep_remote"
            elif choose == "local":
                self.conn.execute(
                    "UPDATE records SET resolution='kept_local', updated_wall=? WHERE biz_key=?",
                    (now, biz_key),
                )
                self.conn.execute(
                    "UPDATE write_log SET apply_state='superseded' WHERE write_id=?",
                    (conflict["remote_write_id"],),
                )
                decision = "keep_local"
            else:
                raise ValueError(f"choose must be local|remote, got {choose!r}")
            self.conn.execute(
                "UPDATE conflicts SET status='decided', decision=? WHERE id=?",
                (decision, conflict["id"]),
            )
            self.conn.execute(
                "INSERT INTO audit(wall,action,detail) VALUES(?,?,?)",
                (now, "manual_resolve", f"{biz_key}:{decision} conflict_id={conflict['id']}"),
            )
            self.conn.commit()
            rec = self.get_record(biz_key)
            return {"conflict_id": conflict["id"], "decision": decision, "record": rec}

    def evidence(self) -> dict[str, Any]:
        rel = self.release_info()
        return {
            "role": self.role,
            "service": self.service,
            **rel,
            "head_seq": self.head_seq(),
            "checkpoint_seq": int(self.meta_get("checkpoint_seq", "0") or 0),
            "marker": self.read_marker(),
            "records": [
                {
                    "biz_key": r["biz_key"],
                    "write_id": r["write_id"],
                    "payload_hash": r["payload_hash"],
                    "payload": json.loads(r["payload"]),
                    "version": r["version"],
                    "resolution": r["resolution"],
                }
                for r in self.list_records()
            ],
            "write_ids": sorted(self.all_write_ids()),
            "outbox": self.outbox_list(),
            "conflicts": [
                {
                    "id": c["id"],
                    "biz_key": c["biz_key"],
                    "local_write_id": c["local_write_id"],
                    "remote_write_id": c["remote_write_id"],
                    "local_hash": c["local_hash"],
                    "remote_hash": c["remote_hash"],
                    "status": c["status"],
                    "decision": c["decision"],
                }
                for c in self.open_conflicts()
            ],
        }

    def close(self) -> None:
        with self._lock:
            self.conn.close()


# ---------------- 下游投递存储 ----------------

class DownstreamStore:
    def __init__(self, db_path: str | Path):
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS effects (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                idem_key TEXT UNIQUE NOT NULL,
                biz_key TEXT NOT NULL,
                service TEXT NOT NULL,
                write_id TEXT,
                payload TEXT NOT NULL,
                payload_hash TEXT NOT NULL,
                received_wall TEXT NOT NULL,
                compensated INTEGER NOT NULL DEFAULT 0,
                compensated_wall TEXT
            );
            CREATE TABLE IF NOT EXISTS fired_rules (
                rule_id TEXT PRIMARY KEY,
                fired_wall TEXT NOT NULL
            );
            """
        )
        self.conn.commit()

    def already_fired(self, rule_id: str) -> bool:
        with self._lock:
            row = self.conn.execute("SELECT 1 FROM fired_rules WHERE rule_id=?", (rule_id,)).fetchone()
        return row is not None

    def mark_fired(self, rule_id: str) -> None:
        with self._lock:
            self.conn.execute(
                "INSERT OR IGNORE INTO fired_rules(rule_id,fired_wall) VALUES(?,?)",
                (rule_id, wall_now()),
            )
            self.conn.commit()

    def get_effect(self, idem_key: str) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute("SELECT * FROM effects WHERE idem_key=?", (idem_key,)).fetchone()
        return dict(row) if row else None

    def ingest_effect(
        self, *, idem_key: str, biz_key: str, service: str, write_id: str, payload: Any
    ) -> dict[str, Any]:
        payload_json = json.dumps(payload, ensure_ascii=False, sort_keys=True)
        phash = canonical_hash(payload)
        now = wall_now()
        with self._lock:
            self.conn.execute(
                """INSERT INTO effects(idem_key,biz_key,service,write_id,payload,payload_hash,received_wall)
                   VALUES (?,?,?,?,?,?,?)
                   ON CONFLICT(idem_key) DO UPDATE SET received_wall=excluded.received_wall""",
                (idem_key, biz_key, service, write_id, payload_json, phash, now),
            )
            self.conn.commit()
            row = self.conn.execute("SELECT * FROM effects WHERE idem_key=?", (idem_key,)).fetchone()
        return dict(row)

    def list_effects(self, service: str | None = None, biz_key: str | None = None) -> list[dict[str, Any]]:
        sql = "SELECT * FROM effects WHERE 1=1"
        args: list[Any] = []
        if service:
            sql += " AND service=?"
            args.append(service)
        if biz_key:
            sql += " AND biz_key=?"
            args.append(biz_key)
        sql += " ORDER BY id"
        with self._lock:
            rows = self.conn.execute(sql, args).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            d["payload_obj"] = json.loads(d["payload"])
            out.append(d)
        return out

    def compensate(self, idem_key: str) -> dict[str, Any] | None:
        now = wall_now()
        with self._lock:
            cur = self.conn.execute(
                "UPDATE effects SET compensated=1, compensated_wall=? WHERE idem_key=?",
                (now, idem_key),
            )
            self.conn.commit()
            if cur.rowcount == 0:
                return None
            row = self.conn.execute("SELECT * FROM effects WHERE idem_key=?", (idem_key,)).fetchone()
        return dict(row) if row else None

    def evidence(self) -> dict[str, Any]:
        return {"effects": self.list_effects()}

    def close(self) -> None:
        with self._lock:
            self.conn.close()


def load_script(path: str | Path | None) -> dict[str, Any]:
    if not path or not Path(path).exists():
        return {"rules": []}
    return json.loads(Path(path).read_text(encoding="utf-8"))
