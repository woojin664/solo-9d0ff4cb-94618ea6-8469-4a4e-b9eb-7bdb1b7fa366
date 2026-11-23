"""转码服务副本伸缩状态机，状态持久化在 SQLite。

规则：
- 每 VIDEOS_PER_REPLICA 个待转视频需一个副本，向上取整，至少 MIN_REPLICAS 个。
- 漏报扩容：某轮未报齐时，只要已知积压超出当前目标容量即按已知积压扩容。
- 缩容：就绪数等于目标，且轮号连续的两轮都报齐、都建议缩容，取两轮建议的较大值。
- 名单或目标变更后重新累计（连续低负载计数清零）。
- 过期名单 / 重报 / 迟到的旧轮（含并发到达）不改变目标和累计：
  全局锁 + BEGIN IMMEDIATE 事务串行化写入，UNIQUE(drill, version, round, pod) 兜底幂等。

演练（drill）生命周期：
- 一次 /admin/reset 开启一个新演练：旧演练标记 retired 原样保留，新演练从目标 1、
  空名单、空事件开始。reset 只写固定行数，不扫描、不删除历史表，写入量与历史无关。
- 名单版号为全局单调递增的整数（meta.roster_version_seq），因此旧演练的版号必然
  小于新演练版号；持重置前版号的迟到上报（即使 Pod、轮号与新演练相同）在版本校验
  处直接忽略。
- /admin/reclaim 分批回收 retired 演练的记录，每次调用在一个事务内最多删 100 行，
  返回已删行数和是否还有待回收；回收只认 status='retired' 的演练，与上报/再次重置
  交错也不会触及当前演练。所有进度由库中状态现场推导，进程重启后可接着清理。
- 旧版 SQLite 库（无 drills 表）在首次打开时于一个事务内原地迁移，未重置的演练
  沿用原版号和上报进度。
"""
from __future__ import annotations

import json
import math
import os
import sqlite3
import threading
from datetime import datetime, timezone

VIDEOS_PER_REPLICA = 10  # 每 10 个待转视频需一个副本
MIN_REPLICAS = 1         # 至少留一个

RECLAIM_BATCH = 100      # 回收入口单次事务最多删除的行数

# 新库 schema
_SCHEMA = """
CREATE TABLE IF NOT EXISTS drills (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    status     TEXT NOT NULL,              -- active | retired，任一时刻仅一个 active
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS rosters (
    drill_id   INTEGER NOT NULL,
    version    INTEGER NOT NULL,           -- 名单版号（全局单调递增整数）
    pods       TEXT NOT NULL,              -- JSON 数组，就绪 Pod 名单
    created_at TEXT NOT NULL,
    PRIMARY KEY (drill_id, version)
);
CREATE TABLE IF NOT EXISTS reports (
    drill_id       INTEGER NOT NULL,
    roster_version INTEGER NOT NULL,
    round          INTEGER NOT NULL,
    pod            TEXT NOT NULL,
    pending        INTEGER NOT NULL,
    received_at    TEXT NOT NULL,
    PRIMARY KEY (drill_id, roster_version, round, pod)   -- 重报幂等兜底
);
CREATE TABLE IF NOT EXISTS drill_state (
    drill_id            INTEGER PRIMARY KEY,
    target              INTEGER NOT NULL,
    roster_version      INTEGER NOT NULL,
    max_round_seen      INTEGER,        -- 当前演练下已见到的最大轮号
    last_complete_round INTEGER,        -- 连续低负载累计：上一报齐轮号
    last_suggestion     INTEGER,        -- 连续低负载累计：上一报齐轮建议副本数
    reason              TEXT NOT NULL,  -- 最近一次目标/名单调整原因
    updated_at          TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    drill_id       INTEGER NOT NULL,
    ts             TEXT NOT NULL,
    kind           TEXT NOT NULL,       -- scale_up | scale_down | roster_update
    old_target     INTEGER NOT NULL,
    new_target     INTEGER NOT NULL,
    roster_version INTEGER NOT NULL,
    round          INTEGER,
    reason         TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_reports_drill ON reports(drill_id);
CREATE INDEX IF NOT EXISTS idx_rosters_drill ON rosters(drill_id);
CREATE INDEX IF NOT EXISTS idx_events_drill ON events(drill_id);
CREATE INDEX IF NOT EXISTS idx_drills_status ON drills(status);
"""

# 旧库（v1，无 drill 概念）的迁移脚本。脚本自带 BEGIN/COMMIT：
# sqlite3 的 executescript 会先隐式提交，事务边界必须写在脚本内；
# 中途失败时事务保持打开，由调用方 ROLLBACK，库结构回到迁移前状态，可重试。
_MIGRATION = """
BEGIN IMMEDIATE;
ALTER TABLE rosters ADD COLUMN drill_id INTEGER NOT NULL DEFAULT 1;
ALTER TABLE reports ADD COLUMN drill_id INTEGER NOT NULL DEFAULT 1;
ALTER TABLE events  ADD COLUMN drill_id INTEGER NOT NULL DEFAULT 1;

ALTER TABLE rosters RENAME TO rosters_old;
CREATE TABLE rosters (
    drill_id   INTEGER NOT NULL,
    version    INTEGER NOT NULL,
    pods       TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (drill_id, version)
);
INSERT INTO rosters(drill_id, version, pods, created_at)
SELECT drill_id, version, pods, created_at FROM rosters_old;
DROP TABLE rosters_old;

ALTER TABLE reports RENAME TO reports_old;
CREATE TABLE reports (
    drill_id       INTEGER NOT NULL,
    roster_version INTEGER NOT NULL,
    round          INTEGER NOT NULL,
    pod            TEXT NOT NULL,
    pending        INTEGER NOT NULL,
    received_at    TEXT NOT NULL,
    PRIMARY KEY (drill_id, roster_version, round, pod)
);
INSERT INTO reports(drill_id, roster_version, round, pod, pending, received_at)
SELECT drill_id, roster_version, round, pod, pending, received_at FROM reports_old;
DROP TABLE reports_old;

CREATE TABLE drills (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    status     TEXT NOT NULL,
    created_at TEXT NOT NULL
);
INSERT INTO drills(id, status, created_at)
SELECT 1, 'active', updated_at FROM state WHERE id = 1;

CREATE TABLE drill_state (
    drill_id            INTEGER PRIMARY KEY,
    target              INTEGER NOT NULL,
    roster_version      INTEGER NOT NULL,
    max_round_seen      INTEGER,
    last_complete_round INTEGER,
    last_suggestion     INTEGER,
    reason              TEXT NOT NULL,
    updated_at          TEXT NOT NULL
);
INSERT INTO drill_state(drill_id, target, roster_version, max_round_seen,
                        last_complete_round, last_suggestion, reason, updated_at)
SELECT 1, target, roster_version, max_round_seen,
       last_complete_round, last_suggestion, reason, updated_at
FROM state WHERE id = 1;
DROP TABLE state;

CREATE TABLE meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
INSERT INTO meta(key, value)
SELECT 'roster_version_seq', CAST(COALESCE(MAX(version), 0) AS TEXT) FROM rosters;

CREATE INDEX idx_reports_drill ON reports(drill_id);
CREATE INDEX idx_rosters_drill ON rosters(drill_id);
CREATE INDEX idx_events_drill ON events(drill_id);
CREATE INDEX idx_drills_status ON drills(status);
COMMIT;
"""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _suggest(backlog: int) -> int:
    """按积压量计算建议副本数：每 10 个一个，向上取整，至少 1 个。"""
    return max(MIN_REPLICAS, math.ceil(backlog / VIDEOS_PER_REPLICA))


class Scaler:
    """副本伸缩状态机。所有写操作在全局锁 + BEGIN IMMEDIATE 事务内完成。"""

    def __init__(self, db_path: str):
        self._db_path = db_path
        self._lock = threading.Lock()
        directory = os.path.dirname(os.path.abspath(db_path))
        os.makedirs(directory, exist_ok=True)
        conn = self._connect()
        try:
            tables = {
                r["name"] for r in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'")
            }
            if "state" in tables and "drill_state" not in tables:
                # 旧版库：先在一个事务内原地迁移（迁移脚本自带事务边界）
                self._migrate_if_needed(conn)
            else:
                # 新库：幂等建表，再为完全空的库播种初始演练
                conn.executescript(_SCHEMA)
            if conn.execute("SELECT COUNT(*) AS c FROM drills").fetchone()["c"] == 0:
                # 全新库：建立 1 号演练与初始状态
                now = _now()
                conn.execute("BEGIN IMMEDIATE")
                try:
                    conn.execute(
                        "INSERT INTO drills(id, status, created_at) VALUES (1, 'active', ?)",
                        (now,))
                    conn.execute(
                        "INSERT INTO rosters(drill_id, version, pods, created_at) "
                        "VALUES (1, 0, '[]', ?)", (now,))
                    conn.execute(
                        "INSERT INTO drill_state(drill_id, target, roster_version, "
                        "max_round_seen, last_complete_round, last_suggestion, reason, "
                        "updated_at) VALUES (1, ?, 0, NULL, NULL, NULL, ?, ?)",
                        (MIN_REPLICAS, "初始状态：目标副本数 1", now))
                    conn.execute(
                        "INSERT INTO meta(key, value) VALUES ('roster_version_seq', '0')")
                    conn.execute("COMMIT")
                except Exception:
                    conn.execute("ROLLBACK")
                    raise
        finally:
            conn.close()

    # ---------------------------------------------------------------- 基础

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self._db_path, timeout=30, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        return conn

    def _migrate_if_needed(self, conn: sqlite3.Connection) -> None:
        """旧库（含 state 表、无 drill_state 表）原地迁移到演练模型。"""
        try:
            # 事务边界写在 _MIGRATION 脚本内（executescript 会隐式提交当前事务）
            conn.executescript(_MIGRATION)
        except Exception:
            # 脚本在 COMMIT 前失败：回滚未完成的迁移，库结构保持迁移前状态
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise

    @staticmethod
    def _active_drill_id(conn: sqlite3.Connection) -> int:
        row = conn.execute(
            "SELECT id FROM drills WHERE status='active'").fetchone()
        if row is None:  # 理论上不可达：不变量保证总有一个 active 演练
            raise sqlite3.DatabaseError("缺少 active 演练，库状态异常")
        return row["id"]

    def _load(self, conn: sqlite3.Connection) -> tuple[sqlite3.Row, list[str], int]:
        drill_id = self._active_drill_id(conn)
        st = conn.execute(
            "SELECT * FROM drill_state WHERE drill_id=?", (drill_id,)).fetchone()
        roster = conn.execute(
            "SELECT pods FROM rosters WHERE drill_id=? AND version=?",
            (drill_id, st["roster_version"])).fetchone()
        return st, json.loads(roster["pods"]), drill_id

    def _next_version(self, conn: sqlite3.Connection) -> int:
        """全局单调递增的整数名单版号（跨演练不回头）。"""
        row = conn.execute(
            "SELECT value FROM meta WHERE key='roster_version_seq'").fetchone()
        new_version = int(row["value"]) + 1
        conn.execute(
            "INSERT INTO meta(key, value) VALUES('roster_version_seq', ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (str(new_version),))
        return new_version

    def _apply(self, conn, kind: str, new_target: int,
               drill_id: int, version: int, round_no: int, reason: str) -> dict:
        """变更目标副本数，并按规则重置连续低负载累计（目标变更后重新累计）。"""
        old = conn.execute(
            "SELECT target FROM drill_state WHERE drill_id=?",
            (drill_id,)).fetchone()["target"]
        now = _now()
        conn.execute(
            "UPDATE drill_state SET target=?, reason=?, updated_at=?, "
            "last_complete_round=NULL, last_suggestion=NULL WHERE drill_id=?",
            (new_target, reason, now, drill_id))
        conn.execute(
            "INSERT INTO events(drill_id, ts, kind, old_target, new_target, "
            "roster_version, round, reason) VALUES (?,?,?,?,?,?,?,?)",
            (drill_id, now, kind, old, new_target, version, round_no, reason))
        return {"kind": kind, "old_target": old, "new_target": new_target, "reason": reason}

    # ------------------------------------------------------------ 名单管理

    def update_roster(self, pods: list[str]) -> dict:
        """值班员更新就绪 Pod 名单。名单变更产生新版号并重新累计。"""
        clean = list(dict.fromkeys(p.strip() for p in pods if p and p.strip()))
        if not clean:
            raise ValueError("pods 不能为空")
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                st, current, drill_id = self._load(conn)
                if set(clean) == set(current):
                    conn.execute("COMMIT")
                    return {
                        "changed": False,
                        "drill_id": drill_id,
                        "roster_version": st["roster_version"],
                        "pods": current,
                        "target": st["target"],
                        "message": "名单内容未变化，版号不变，累计保留",
                    }
                new_version = self._next_version(conn)
                now = _now()
                conn.execute(
                    "INSERT INTO rosters(drill_id, version, pods, created_at) "
                    "VALUES (?,?,?,?)",
                    (drill_id, new_version, json.dumps(clean, ensure_ascii=False), now))
                reason = (f"就绪名单更新（版本 {st['roster_version']}→{new_version}，"
                          f"{len(clean)} 个 Pod），连续低负载累计清零")
                conn.execute(
                    "UPDATE drill_state SET roster_version=?, max_round_seen=NULL, "
                    "last_complete_round=NULL, last_suggestion=NULL, reason=?, updated_at=? "
                    "WHERE drill_id=?",
                    (new_version, reason, now, drill_id))
                conn.execute(
                    "INSERT INTO events(drill_id, ts, kind, old_target, new_target, "
                    "roster_version, round, reason) VALUES (?,?,?,?,?,?,?,?)",
                    (drill_id, now, "roster_update", st["target"], st["target"],
                     new_version, None, reason))
                conn.execute("COMMIT")
                return {
                    "changed": True,
                    "drill_id": drill_id,
                    "roster_version": new_version,
                    "pods": clean,
                    "target": st["target"],
                    "message": reason,
                }
            except Exception:
                conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

    # ------------------------------------------------------------ 监控上报

    def submit_report(self, roster_version: int, round_no: int,
                      pod: str, pending: int) -> dict:
        """监控上报某 Pod 一轮的待转数。过期名单/重报/迟到旧轮一律忽略且无副作用。"""
        pod = pod.strip()
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                st, pods, drill_id = self._load(conn)
                target = st["target"]

                def ignored(reason: str) -> dict:
                    conn.execute("COMMIT")  # 未写入任何内容，纯读事务
                    return {
                        "outcome": "ignored",
                        "reason": reason,
                        "target": target,
                        "roster_version": st["roster_version"],
                        "scaling": None,
                    }

                # 1) 过期名单（重置前的旧版号在此被挡下，即使 Pod、轮号与新演练相同）
                if roster_version != st["roster_version"]:
                    return ignored(
                        f"过期名单版本 {roster_version}（当前版本 {st['roster_version']}），已忽略")
                # 2) 未知 Pod
                if pod not in pods:
                    return ignored(f"Pod '{pod}' 不在当前就绪名单中，已忽略")
                # 3) 迟到的旧轮
                if st["max_round_seen"] is not None and round_no < st["max_round_seen"]:
                    return ignored(
                        f"迟到的旧轮 {round_no}（当前名单已处理到第 {st['max_round_seen']} 轮），已忽略")
                # 4) 重报（SELECT 预检 + UNIQUE 约束兜底，并发下也只有一条生效）
                dup = conn.execute(
                    "SELECT 1 FROM reports WHERE drill_id=? AND roster_version=? "
                    "AND round=? AND pod=?",
                    (drill_id, roster_version, round_no, pod)).fetchone()
                if dup:
                    return ignored(
                        f"重复上报（版本 {roster_version} 第 {round_no} 轮 Pod '{pod}'），已忽略")
                conn.execute(
                    "INSERT INTO reports(drill_id, roster_version, round, pod, pending, "
                    "received_at) VALUES (?,?,?,?,?,?)",
                    (drill_id, roster_version, round_no, pod, pending, _now()))

                # 推进当前演练下的最大轮号；更旧的未报齐轮就此放弃
                if st["max_round_seen"] is None or round_no > st["max_round_seen"]:
                    conn.execute(
                        "UPDATE drill_state SET max_round_seen=? WHERE drill_id=?",
                        (round_no, drill_id))

                # 本轮已知积压
                known = conn.execute(
                    "SELECT COALESCE(SUM(pending),0) AS s FROM reports "
                    "WHERE drill_id=? AND roster_version=? AND round=?",
                    (drill_id, roster_version, round_no)).fetchone()["s"]

                scaling = None
                notes = []

                # 漏报扩容：不要求报齐，已知积压超出当前目标容量即扩容
                if known > target * VIDEOS_PER_REPLICA:
                    new_target = _suggest(known)
                    reason = (f"第 {round_no} 轮已知积压 {known} 超出目标 {target} 的容量 "
                              f"{target * VIDEOS_PER_REPLICA}（监控可能漏报，按已知积压提前扩容），"
                              f"扩容至 {new_target}")
                    scaling = self._apply(conn, "scale_up", new_target,
                                          drill_id, roster_version, round_no, reason)
                    target = new_target

                # 报齐判定
                reported = {r["pod"] for r in conn.execute(
                    "SELECT pod FROM reports WHERE drill_id=? AND roster_version=? AND round=?",
                    (drill_id, roster_version, round_no))}
                complete = reported == set(pods)
                if complete:
                    suggestion = _suggest(known)
                    st2 = conn.execute(
                        "SELECT * FROM drill_state WHERE drill_id=?",
                        (drill_id,)).fetchone()
                    cur_target = st2["target"]
                    if suggestion > cur_target:
                        reason = (f"第 {round_no} 轮报齐，总积压 {known} 需要 {suggestion} "
                                  f"个副本，扩容")
                        scaling = self._apply(conn, "scale_up", suggestion,
                                              drill_id, roster_version, round_no, reason)
                        target = suggestion
                    elif suggestion < cur_target:
                        prev_round = st2["last_complete_round"]
                        prev_sugg = st2["last_suggestion"]
                        ready = len(pods)
                        if (prev_round is not None and prev_round == round_no - 1
                                and prev_sugg is not None and prev_sugg < cur_target
                                and ready == cur_target):
                            new_target = max(suggestion, prev_sugg)
                            reason = (f"第 {prev_round}、{round_no} 轮连续报齐且均建议缩容"
                                      f"（建议 {prev_sugg}、{suggestion}），取两轮较大值，"
                                      f"缩容至 {new_target}")
                            scaling = self._apply(conn, "scale_down", new_target,
                                                  drill_id, roster_version, round_no, reason)
                            target = new_target
                        else:
                            conn.execute(
                                "UPDATE drill_state SET last_complete_round=?, "
                                "last_suggestion=? WHERE drill_id=?",
                                (round_no, suggestion, drill_id))
                            gate = ""
                            if ready != cur_target:
                                gate = f"；就绪数 {ready} ≠ 目标 {cur_target}，缩容被禁止"
                            elif prev_round is None or prev_round != round_no - 1:
                                gate = "；尚无连续上一轮，开始重新累计"
                            notes.append(
                                f"第 {round_no} 轮报齐，建议缩容至 {suggestion}，已计入累计{gate}")
                    else:
                        conn.execute(
                            "UPDATE drill_state SET last_complete_round=?, last_suggestion=? "
                            "WHERE drill_id=?",
                            (round_no, suggestion, drill_id))
                        notes.append(
                            f"第 {round_no} 轮报齐，建议 {suggestion} 与目标一致，不计入低负载累计")

                conn.execute("COMMIT")
                return {
                    "outcome": "accepted",
                    "reason": "; ".join(notes) if notes else "已受理",
                    "round_complete": complete,
                    "known_backlog": known,
                    "target": target,
                    "roster_version": roster_version,
                    "scaling": scaling,
                }
            except Exception:
                conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

    # ---------------------------------------------------------------- 查询

    def get_target(self) -> dict:
        with self._lock:
            conn = self._connect()
            try:
                st, pods, drill_id = self._load(conn)
                return {
                    "drill_id": drill_id,
                    "target": st["target"],
                    "reason": st["reason"],
                    "updated_at": st["updated_at"],
                    "roster_version": st["roster_version"],
                    "ready_count": len(pods),
                    "capacity": st["target"] * VIDEOS_PER_REPLICA,
                }
            finally:
                conn.close()

    def get_roster(self) -> dict:
        with self._lock:
            conn = self._connect()
            try:
                st, pods, drill_id = self._load(conn)
                return {"drill_id": drill_id,
                        "roster_version": st["roster_version"], "pods": pods}
            finally:
                conn.close()

    def get_state(self) -> dict:
        with self._lock:
            conn = self._connect()
            try:
                st, pods, drill_id = self._load(conn)
                active_round = st["max_round_seen"]
                reports = []
                if active_round is not None:
                    reports = [dict(r) for r in conn.execute(
                        "SELECT pod, pending, received_at FROM reports "
                        "WHERE drill_id=? AND roster_version=? AND round=? ORDER BY pod",
                        (drill_id, st["roster_version"], active_round))]
                return {
                    "drill_id": drill_id,
                    "target": st["target"],
                    "reason": st["reason"],
                    "roster_version": st["roster_version"],
                    "ready_pods": pods,
                    "max_round_seen": active_round,
                    "active_round_reports": reports,
                    "low_load_streak": {
                        "last_complete_round": st["last_complete_round"],
                        "last_suggestion": st["last_suggestion"],
                    },
                }
            finally:
                conn.close()

    def get_events(self, limit: int = 50) -> dict:
        with self._lock:
            conn = self._connect()
            try:
                drill_id = self._active_drill_id(conn)
                rows = [dict(r) for r in conn.execute(
                    "SELECT id, ts, kind, old_target, new_target, roster_version, "
                    "round, reason FROM events WHERE drill_id=? ORDER BY id DESC LIMIT ?",
                    (drill_id, limit))]
                return {"drill_id": drill_id, "events": rows}
            finally:
                conn.close()

    # ---------------------------------------------------------------- 维护

    def reset(self) -> dict:
        """开启新演练：旧演练退役保留，新演练回到目标 1、空名单、空事件。

        只写 drills/rosters/drill_state 固定 4 行，不访问 reports/events，
        事务内完成，失败回滚到操作前状态。写入量不随历史量增长。
        """
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                now = _now()
                # 先退役当前演练（仅命中 status 索引上的唯一 active 行）
                conn.execute(
                    "UPDATE drills SET status='retired' WHERE status='active'")
                cur = conn.execute(
                    "INSERT INTO drills(status, created_at) VALUES ('active', ?)", (now,))
                new_id = cur.lastrowid
                # 新演练初始名单版号为 0（空名单）；版号序列不回头，后续登记继续递增
                conn.execute(
                    "INSERT INTO rosters(drill_id, version, pods, created_at) "
                    "VALUES (?, 0, '[]', ?)", (new_id, now))
                conn.execute(
                    "INSERT INTO drill_state(drill_id, target, roster_version, "
                    "max_round_seen, last_complete_round, last_suggestion, reason, "
                    "updated_at) VALUES (?, ?, 0, NULL, NULL, NULL, ?, ?)",
                    (new_id, MIN_REPLICAS, "已重置：目标副本数 1，开启新演练", now))
                conn.execute("COMMIT")
                return {"reset": True, "drill_id": new_id,
                        "target": MIN_REPLICAS, "roster_version": 0}
            except Exception:
                conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

    def reclaim(self, batch_size: int = RECLAIM_BATCH) -> dict:
        """回收退役演练的旧记录。

        单次调用在一个事务内最多删除 batch_size（≤100）行，只处理
        status='retired' 的演练，按演练 id 从旧到新清理；任何写入失败整体
        回滚。待删对象由库中状态现场推导，进程重启后再次调用即可续清。
        """
        if not isinstance(batch_size, int) or not (1 <= batch_size <= RECLAIM_BATCH):
            raise ValueError(f"batch_size 必须是 1..{RECLAIM_BATCH} 的整数")
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                deleted = 0
                remaining = batch_size
                tables = ("reports", "events", "rosters", "drill_state")
                while remaining > 0:
                    row = conn.execute(
                        "SELECT id FROM drills WHERE status='retired' "
                        "ORDER BY id LIMIT 1").fetchone()
                    if row is None:
                        break
                    drill_id = row["id"]
                    for table in tables:
                        if remaining <= 0:
                            break
                        cur = conn.execute(
                            f"DELETE FROM {table} WHERE drill_id=? AND rowid IN "
                            f"(SELECT rowid FROM {table} WHERE drill_id=? "
                            f"ORDER BY rowid LIMIT ?)",
                            (drill_id, drill_id, remaining))
                        removed = cur.rowcount
                        deleted += removed
                        remaining -= removed
                    # 子表清空后再删演练壳行（计入同一预算）；预算耗尽则留待下次
                    if remaining > 0:
                        leftovers = conn.execute(
                            "SELECT "
                            "(SELECT COUNT(*) FROM reports WHERE drill_id=?) + "
                            "(SELECT COUNT(*) FROM events WHERE drill_id=?) + "
                            "(SELECT COUNT(*) FROM rosters WHERE drill_id=?) + "
                            "(SELECT COUNT(*) FROM drill_state WHERE drill_id=?) AS c",
                            (drill_id, drill_id, drill_id, drill_id)).fetchone()["c"]
                        if leftovers == 0:
                            cur = conn.execute(
                                "DELETE FROM drills WHERE id=? AND status='retired'",
                                (drill_id,))
                            deleted += cur.rowcount
                            remaining -= cur.rowcount
                more = conn.execute(
                    "SELECT EXISTS(SELECT 1 FROM drills WHERE status='retired') AS m"
                ).fetchone()["m"]
                conn.execute("COMMIT")
                return {"deleted": deleted, "has_more": bool(more)}
            except Exception:
                conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()
