#!/usr/bin/env python3
"""演练生命周期专项测试（进程内直连 SQLite，仅标准库）：

1. 旧版 SQLite 库原地迁移，未重置演练沿用原版号和上报进度
2. reset 写入量不随历史量增长（SQL 追踪 + 计时）
3. reclaim 每事务最多 100 行、重启续清、与上报/再重置交错只删退役记录
4. 持重置前版号的迟到上报（同 Pod 同轮号）一律忽略
5. 重置/回收写入失败时回滚，操作前状态完整保留
6. 迁移中途失败时旧库结构与数据保持不变，可重试

用法: python3 tests/drill_test.py
"""
import os
import sqlite3
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.scaler import RECLAIM_BATCH, Scaler  # noqa: E402

FAILURES = []


def check(name, cond, detail=""):
    mark = "PASS" if cond else "FAIL"
    print(f"  [{mark}] {name}" + (f"  | {detail}" if detail else ""))
    if not cond:
        FAILURES.append(name)


# 旧版（v1）库结构，复刻改造前的 app/scaler.py
_OLD_SCHEMA = """
CREATE TABLE rosters (
    version     INTEGER PRIMARY KEY,
    pods        TEXT NOT NULL,
    created_at  TEXT NOT NULL
);
CREATE TABLE reports (
    roster_version INTEGER NOT NULL,
    round          INTEGER NOT NULL,
    pod            TEXT NOT NULL,
    pending        INTEGER NOT NULL,
    received_at    TEXT NOT NULL,
    PRIMARY KEY (roster_version, round, pod)
);
CREATE TABLE state (
    id                  INTEGER PRIMARY KEY CHECK (id = 1),
    target              INTEGER NOT NULL,
    roster_version      INTEGER NOT NULL,
    max_round_seen      INTEGER,
    last_complete_round INTEGER,
    last_suggestion     INTEGER,
    reason              TEXT NOT NULL,
    updated_at          TEXT NOT NULL
);
CREATE TABLE events (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    ts             TEXT NOT NULL,
    kind           TEXT NOT NULL,
    old_target     INTEGER NOT NULL,
    new_target     INTEGER NOT NULL,
    roster_version INTEGER NOT NULL,
    round          INTEGER,
    reason         TEXT NOT NULL
);
"""


def new_db():
    d = tempfile.mkdtemp(prefix="scaler-drill-")
    return os.path.join(d, "scaler.db")


def raw_connect(path):
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    return conn


def table_count(conn, table, where="", params=()):
    return conn.execute(f"SELECT COUNT(*) AS c FROM {table} {where}", params).fetchone()["c"]


class SqlTracer:
    """记录连接上执行的写语句（INSERT/UPDATE/DELETE/REPLACE）。"""

    def __init__(self):
        self.statements = []

    def attach(self, conn):
        conn.set_trace_callback(self._cb)

    def _cb(self, sql):
        head = sql.lstrip().split(None, 1)[0].upper() if sql.strip() else ""
        if head in ("INSERT", "UPDATE", "DELETE", "REPLACE"):
            self.statements.append(" ".join(sql.split()))

    @property
    def write_count(self):
        return len(self.statements)

    def tables_touched(self):
        import re
        names = {"drills", "rosters", "reports", "drill_state", "events", "meta"}
        found = set()
        for stmt in self.statements:
            for name in names:
                if re.search(rf"\b{name}\b", stmt):
                    found.add(name)
        return found


class TracedScaler(Scaler):
    def __init__(self, path, tracer):
        self._tracer = tracer
        super().__init__(path)

    def _connect(self):
        conn = super()._connect()
        self._tracer.attach(conn)
        return conn


# ------------------------------------------------ 1. 旧库原地迁移
print("测试 1：旧版 SQLite 库原地迁移，未重置演练沿用原版号和上报进度")
path = new_db()
conn = raw_connect(path)
conn.executescript(_OLD_SCHEMA)
conn.execute("INSERT INTO rosters VALUES (0, '[]', 't0')")
conn.execute("INSERT INTO rosters VALUES (3, '[\"m1\",\"m2\"]', 't1')")
conn.execute("INSERT INTO state VALUES (1, 2, 3, 4, 3, 1, '旧库原因', 't1')")
conn.execute("INSERT INTO reports VALUES (3, 4, 'm1', 7, 't1'), (3, 4, 'm2', 3, 't1')")
conn.execute(
    "INSERT INTO events(ts, kind, old_target, new_target, roster_version, round, reason) "
    "VALUES ('t1','scale_up',1,2,3,4,'旧库事件'),('t1','scale_up',2,2,3,4,'旧库事件2')")
conn.commit()
conn.close()

scaler = Scaler(path)
r = scaler.get_roster()
check("迁移后当前版号沿用旧版号 3", r["roster_version"] == 3 and r["pods"] == ["m1", "m2"], str(r))
st = scaler.get_state()
check("迁移后上报进度沿用（max_round_seen=4、本轮 2 条明细）",
      st["max_round_seen"] == 4 and len(st["active_round_reports"]) == 2
      and st["target"] == 2 and st["reason"] == "旧库原因", str(st))
check("迁移后低负载累计沿用",
      st["low_load_streak"] == {"last_complete_round": 3, "last_suggestion": 1})
check("迁移后事件历史沿用", len(scaler.get_events()["events"]) == 2)
r = scaler.update_roster(["m1", "m2", "m3"])
check("迁移后新版号接续旧序列（3→4，不回头）", r["roster_version"] == 4, str(r["roster_version"]))
r = scaler.submit_report(4, 1, "m1", 1)
check("迁移后的演练继续受理上报", r["outcome"] == "accepted")
r = scaler.submit_report(3, 4, "m1", 100)
check("迁移后旧版号规则不变（过期版号忽略）", r["outcome"] == "ignored")

# 迁移 + 后续操作（1 次名单更新、1 条上报）后再重置：旧演练退役、数据仍在
before = scaler.reset()
conn = raw_connect(path)
check("重置后旧演练数据仍在库中（reports=3、events=3、rosters=3）",
      table_count(conn, "reports", "WHERE drill_id=1") == 3
      and table_count(conn, "events", "WHERE drill_id=1") == 3
      and table_count(conn, "rosters", "WHERE drill_id=1") == 3)
check("重置后旧演练标记 retired",
      conn.execute("SELECT status FROM drills WHERE id=1").fetchone()["status"] == "retired")
conn.close()
r = scaler.submit_report(3, 4, "m1", 100)
check("重置后持旧版号 3 的迟到上报被忽略", r["outcome"] == "ignored")
check("重置响应给出新演练 id 与初始值",
      before["target"] == 1 and before["roster_version"] == 0 and before["drill_id"] == 2)

# ------------------------------------------------ 2. reset 写入量固定
print("测试 2：reset 事务写入量不随历史量增长")


def build_history(path, n_reports):
    """造一个含 n_reports 条上报和若干事件的历史库（当前演练）。"""
    s = Scaler(path)
    s.update_roster([f"pod{i}" for i in range(10)])
    ver = s.get_roster()["roster_version"]
    conn = raw_connect(path)
    drill = conn.execute("SELECT id FROM drills WHERE status='active'").fetchone()["id"]
    conn.executemany(
        "INSERT INTO reports(drill_id, roster_version, round, pod, pending, received_at) "
        "VALUES (?,?,?,?,?,?)",
        [(drill, ver, i // 10 + 1, f"pod{i % 10}", i, "ts") for i in range(n_reports)])
    conn.executemany(
        "INSERT INTO events(drill_id, ts, kind, old_target, new_target, "
        "roster_version, round, reason) VALUES (?,?,?,?,?,?,?,?)",
        [(drill, "ts", "scale_up", 1, 2, ver, i, "历史事件") for i in range(n_reports // 50 + 1)])
    conn.commit()
    conn.close()
    return s


def traced_reset(path, n_reports):
    build_history(path, n_reports)
    tracer = SqlTracer()
    s = TracedScaler(path, tracer)  # 重开连接，模拟重启
    t0 = time.perf_counter()
    s.reset()
    elapsed = (time.perf_counter() - t0) * 1000
    return tracer, elapsed


path_small = new_db()
tracer_small, ms_small = traced_reset(path_small, 20)
path_big = new_db()
tracer_big, ms_big = traced_reset(path_big, 5000)
print(f"    小历史(20 上报): {tracer_small.write_count} 条写语句, {ms_small:.2f} ms")
print(f"    大历史(5000 上报): {tracer_big.write_count} 条写语句, {ms_big:.2f} ms")
check("两次 reset 写语句条数相同（与历史量无关）",
      tracer_small.write_count == tracer_big.write_count,
      f"{tracer_small.write_count} vs {tracer_big.write_count}")
check("reset 不写 reports/events 表",
      not any("reports" in s or "events" in s for s in tracer_big.statements),
      str(tracer_big.statements))
check("reset 只触及 drills/rosters/drill_state",
      tracer_big.tables_touched() <= {"drills", "rosters", "drill_state"},
      str(tracer_big.tables_touched()))
# 大历史 reset 后旧数据原封不动
conn = raw_connect(path_big)
check("大历史 reset 后 5000 条旧上报全部保留",
      table_count(conn, "reports") == 5000)
conn.close()

# ------------------------------------------------ 3. 回收分批 + 重启续清 + 交错
print("测试 3：reclaim 单事务最多 100 行，重启续清，与上报/再重置交错只删退役记录")
path = new_db()
s = Scaler(path)
# 退役演练 A：400 条上报 + 事件 + 名单 + state
s.update_roster(["a1", "a2"])
va = s.get_roster()["roster_version"]
conn = raw_connect(path)
drill_a = conn.execute("SELECT id FROM drills WHERE status='active'").fetchone()["id"]
conn.executemany(
    "INSERT INTO reports(drill_id, roster_version, round, pod, pending, received_at) "
    "VALUES (?,?,?,?,?,?)",
    [(drill_a, va, i // 2 + 1, f"a{i % 2 + 1}", i, "ts") for i in range(400)])
conn.commit()
conn.close()
s.submit_report(va, 1, "a1", 1)  # 产生事件
s.reset()                          # A 退役，B 开始
s.update_roster(["b1"])
vb = s.get_roster()["roster_version"]
s.submit_report(vb, 1, "b1", 2)   # 当前演练 B 的上报，回收不得触碰
s.reset()                          # B 退役，C 开始（当前演练）
s.update_roster(["c1"])
vc = s.get_roster()["roster_version"]
s.submit_report(vc, 1, "c1", 3)

calls = []
for i in range(3):
    r = s.reclaim()
    calls.append(r["deleted"])
    check(f"第 {i + 1} 次回收满额 100 行且仍有待回收",
          r["deleted"] == RECLAIM_BATCH and r["has_more"] is True, str(r))
    # 交错：当前演练持续上报
    rr = s.submit_report(vc, 2 + i, "c1", 1)
    check("回收间隙当前演练上报照常受理", rr["outcome"] == "accepted")

# 模拟进程重启：新实例打开同一个库，接着清理
s2 = Scaler(path)
total = sum(calls)
batches_after_restart = 0
while True:
    r = s2.reclaim()
    total += r["deleted"]
    batches_after_restart += 1
    check("续清每次仍不超过 100 行", r["deleted"] <= RECLAIM_BATCH)
    if not r["has_more"]:
        break
check("重启后至少又推进了一个回收批次（证明可接着清理）", batches_after_restart >= 1)
check("重启后回收最终清空全部退役记录", total > 3 * RECLAIM_BATCH, f"total={total}")
r = s2.reclaim()
check("清空后回收幂等返回 0/False", r == {"deleted": 0, "has_more": False}, str(r))

conn = raw_connect(path)
check("退役演练子表与壳行全部删除",
      table_count(conn, "drills", "WHERE status='retired'") == 0)
check("当前演练 C 的上报完整保留",
      table_count(conn, "reports", "WHERE drill_id=(SELECT id FROM drills WHERE status='active')") == 4)
check("当前演练 C 的名单与 state 保留",
      table_count(conn, "drill_state") == 1 and table_count(conn, "rosters") >= 1)
conn.close()
check("重启实例下当前演练状态可读、目标为 1", s2.get_target()["target"] == 1)
check("重启实例下当前演练上报进度保留", s2.get_state()["max_round_seen"] == 4)

# 再次重置后回收仍只认退役演练
s2.reset()
r = s2.reclaim()
check("再次重置后回收不影响新 active 演练",
      r["has_more"] in (True, False) and s2.get_target()["target"] == 1)
while s2.reclaim()["has_more"]:
    pass
check("全部回收后仍可正常登记新名单和上报",
      s2.update_roster(["d1"])["roster_version"] > 0
      and s2.submit_report(s2.get_roster()["roster_version"], 1, "d1", 0)["outcome"] == "accepted")

# ---------------------------------------- 4. 同 Pod 同轮号的迟到旧报
print("测试 4：持重置前版号的迟到上报，即使 Pod 和轮号与新演练相同也忽略")
path = new_db()
s = Scaler(path)
s.update_roster(["shared-pod"])
v_old = s.get_roster()["roster_version"]
s.submit_report(v_old, 7, "shared-pod", 40)
s.reset()
v_new = s.update_roster(["shared-pod"])["roster_version"]
check("新旧演练版号不同且新版号更大", v_new > v_old, f"{v_old} -> {v_new}")
r = s.submit_report(v_old, 7, "shared-pod", 999)
check("同 Pod 同轮号(7)的旧版号迟到上报被忽略", r["outcome"] == "ignored", r["reason"])
r = s.submit_report(v_new, 7, "shared-pod", 5)
check("新演练同轮号同 Pod 的上报正常受理", r["outcome"] == "accepted" and r["target"] == 1)
check("迟到旧报未改变目标", s.get_target()["target"] == 1)

# ---------------------------------------- 5. 写入失败回滚
print("测试 5：重置/回收写入失败时保留操作前状态")
path = new_db()
s = Scaler(path)
s.update_roster(["f1", "f2"])
vf = s.get_roster()["roster_version"]
s.submit_report(vf, 1, "f1", 30)
s.reset()  # 造一个退役演练
active_before = s.get_target()
roster_before = s.get_roster()

conn = raw_connect(path)
# 注入失败：reset 在插入 drill_state 时 ABORT
conn.execute(
    "CREATE TRIGGER inject_reset_fail BEFORE INSERT ON drill_state "
    "BEGIN SELECT RAISE(ABORT, 'injected reset failure'); END")
conn.commit()
conn.close()
try:
    s.reset()
    check("注入失败后 reset 抛出异常", False)
except sqlite3.Error as exc:
    check("注入失败后 reset 抛出异常", "injected reset failure" in str(exc), str(exc))
check("reset 失败后目标/名单不变",
      s.get_target()["target"] == active_before["target"]
      and s.get_roster()["roster_version"] == roster_before["roster_version"])
conn = raw_connect(path)
check("reset 失败后没有遗留新演练（仍只有一个 active、无多余行）",
      table_count(conn, "drills") == 2
      and table_count(conn, "drills", "WHERE status='active'") == 1)
conn.execute("DROP TRIGGER inject_reset_fail")
# 注入失败：reclaim 删除 reports 时 ABORT
conn.execute(
    "CREATE TRIGGER inject_reclaim_fail BEFORE DELETE ON reports "
    "BEGIN SELECT RAISE(ABORT, 'injected reclaim failure'); END")
conn.commit()
retired_reports_before = table_count(
    conn, "reports", "WHERE drill_id IN (SELECT id FROM drills WHERE status='retired')")
conn.close()
try:
    s.reclaim()
    check("注入失败后 reclaim 抛出异常", False)
except sqlite3.Error as exc:
    check("注入失败后 reclaim 抛出异常", "injected reclaim failure" in str(exc), str(exc))
conn = raw_connect(path)
check("reclaim 失败后退役记录一行未少",
      table_count(conn, "reports",
                  "WHERE drill_id IN (SELECT id FROM drills WHERE status='retired')")
      == retired_reports_before)
conn.execute("DROP TRIGGER inject_reclaim_fail")
conn.commit()
conn.close()
r = s.reclaim()
check("解除故障后回收正常推进", r["deleted"] >= 1 and isinstance(r["has_more"], bool), str(r))
while s.reclaim()["has_more"]:
    pass
check("故障演练最终可被完整回收", s.reclaim() == {"deleted": 0, "has_more": False})

# ---------------------------------------- 6. 迁移失败保持旧库可重试
print("测试 6：迁移中途失败时旧库结构与数据不变，修复后可重试")
path = new_db()
conn = raw_connect(path)
conn.executescript(_OLD_SCHEMA)
# 故意破坏：删掉 reports.received_at，使迁移脚本的 INSERT...SELECT 失败
conn.execute("ALTER TABLE reports RENAME TO reports_bad")
conn.execute(
    "CREATE TABLE reports (roster_version INTEGER, round INTEGER, pod TEXT, "
    "pending INTEGER, PRIMARY KEY (roster_version, round, pod))")
conn.execute("INSERT INTO rosters VALUES (0, '[]', 't0')")
conn.execute("INSERT INTO state VALUES (1, 1, 0, NULL, NULL, NULL, 'x', 't0')")
conn.commit()
conn.close()
try:
    Scaler(path)
    check("损坏旧库迁移抛异常", False)
except sqlite3.Error:
    check("损坏旧库迁移抛异常", True)
conn = raw_connect(path)
tables = {r[0] for r in conn.execute(
    "SELECT name FROM sqlite_master WHERE type='table'")}
check("失败后旧表仍在、新表未建立",
      "state" in tables and "rosters" in tables and "drill_state" not in tables
      and "drills" not in tables, str(sorted(tables)))
check("失败后旧数据行数不变",
      table_count(conn, "state") == 1 and table_count(conn, "rosters") == 1)
conn.close()
# 修复库结构后重新打开，迁移成功
conn = raw_connect(path)
conn.execute("ALTER TABLE reports RENAME TO reports_tmp")
conn.execute(
    "CREATE TABLE reports (roster_version INTEGER NOT NULL, round INTEGER NOT NULL, "
    "pod TEXT NOT NULL, pending INTEGER NOT NULL, received_at TEXT NOT NULL, "
    "PRIMARY KEY (roster_version, round, pod))")
conn.execute(
    "INSERT INTO reports SELECT roster_version, round, pod, pending, 't0' FROM reports_tmp")
conn.execute("DROP TABLE reports_tmp")
conn.commit()
conn.close()
s = Scaler(path)
check("修复后重试迁移成功，状态可读",
      s.get_target()["roster_version"] == 0 and s.get_target()["target"] == 1)
check("重试迁移后旧数据保留", s.get_state()["reason"] == "x")

print()
if FAILURES:
    print(f"失败 {len(FAILURES)} 项: {FAILURES}")
    sys.exit(1)
print("全部专项测试通过 ✔")
