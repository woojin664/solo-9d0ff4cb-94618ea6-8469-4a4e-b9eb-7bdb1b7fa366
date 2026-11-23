# 短视频转码副本伸缩模拟器

FastAPI 模拟 Kubernetes 转码服务的副本伸缩，状态存 SQLite。监控漏报时按已知积压判断扩容；
缩容需连续两轮报齐且均建议缩容。在 `/docs`（Swagger UI）上报、重置和回收。

## 演练生命周期（本次改造）

长期积累的上报会让“重置即清空”的写入量随历史线性增长。本版本把**开始新演练**和
**清理旧记录**拆成两个独立操作，引入 `drills`（演练）概念：

| 操作 | 行为 |
| --- | --- |
| `POST /admin/reset` | 当前演练标记 `retired` 并**原样保留**；开启新演练，目标回到 1，名单（版号 0、空名单）、当前轮、事件列表清空。事务只写固定 4 行（drills×2、rosters、drill_state），不访问 reports/events，**写入量不随历史量增长** |
| `POST /admin/reclaim` | 回收退役演练旧记录。一个事务内**最多删 100 行**，返回 `{deleted, has_more}`；只认 `status='retired'` 的演练，与上报/再次重置交错也不触碰当前演练；待删对象由库中状态现场推导，**重启后可接着清理** |

### 关键设计

- **名单版号为全局单调递增整数**（存于 `meta.roster_version_seq`，跨演练不回头）。
  重置后新演练从版号 0 的空名单开始，第一次登记名单拿到的版号必然大于任何旧演练版号。
  因此持重置前版号的迟到上报——**即使 Pod 名称和轮号与新演练完全相同**——都会在
  `submit_report` 的版本校验处直接 `ignored`。上报请求格式仍是
  `{roster_version(int), round, pod, pending}`，未引入新字段。
- **重置/回收均在全局锁 + `BEGIN IMMEDIATE` 单事务内完成**，任何一步失败整体 ROLLBACK，
  操作前状态完整保留。
- **旧 SQLite 库原地升级**：首次打开旧版库（有 `state` 表、无 `drill_state` 表）时，
  在一个事务内完成加列、重建主键、搬迁数据（`rosters/reports/drill_state/events` 均加
  `drill_id=1`）并初始化版号序列。未重置的演练沿用原版号和上报进度；迁移中途失败则
  回滚到旧结构，修复后可重试。

### 表结构（v2）

`drills(id, status, created_at)`、`rosters(drill_id, version, pods, created_at)`、
`reports(drill_id, roster_version, round, pod, pending, received_at)`、
`drill_state(drill_id, target, roster_version, max_round_seen, last_complete_round, last_suggestion, reason, updated_at)`、
`events(drill_id, ts, kind, ...)`、`meta(key, value)`。

## 伸缩规则（沿用）

| 规则 | 实现 |
| --- | --- |
| 每 10 个待转 1 副本，向上取整，至少 1 个 | `app/scaler.py` 中 `_suggest()` |
| 漏报扩容：已知积压 > 目标×10 即扩，不等报齐 | `submit_report()` 内部分积压检查 |
| 缩容：就绪数==目标，且轮号连续两轮报齐、均建议缩容，取两轮建议较大值 | `submit_report()` 报齐分支 |
| 名单或目标变更后重新累计 | 名单更新 / 目标变更时清空连续低负载累计 |
| 过期名单、重报、迟到旧轮（含并发）无副作用 | 全局锁 + `BEGIN IMMEDIATE`；复合 UNIQUE 兜底；忽略时不写库 |

## 接口（详见 /docs）

- `POST /roster` — 值班员更新就绪 Pod 名单（内容变化才升版号并清零累计）
- `POST /reports` — 监控上报 `{roster_version, round, pod, pending}`；过期/重报/迟到返回 `outcome=ignored`
- `GET /target` / `GET /state` / `GET /events` / `GET /roster` — 均只返回当前演练数据（响应附带 `drill_id`）
- `POST /admin/reset` — 开启新演练，旧演练退役保留
- `POST /admin/reclaim` — 分批回收退役演练记录，响应 `{deleted, has_more}`

## 启动

```bash
docker compose up --build   # 然后访问 http://localhost:8000/docs
```

本地开发：`pip install -r requirements.txt && uvicorn app.main:app --reload`
（DB 路径用环境变量 `SCALER_DB` 指定，默认 `./scaler.db`，compose 中为 `/data/scaler.db` 卷持久化）

测试：

```bash
python3 tests/scenario_test.py [base_url]   # HTTP 端到端（63 项断言，含重置/回收场景）
python3 tests/drill_test.py                 # 进程内专项：迁移、写入量、重启续清、失败回滚
```

## 改动清单

- `app/scaler.py` — 演练模型（drills/meta/drill_state，reports/rosters/events 加 drill_id）；
  `reset()` 改为固定写入量的开新演练；新增 `reclaim()` 分批回收；新增旧库原地迁移
- `app/main.py` — 新增 `POST /admin/reclaim`，更新 `/docs` 描述与版本号 2.0.0
- `tests/scenario_test.py` — 原 4 个场景适配全局单调版号，新增场景 5（重置/迟到旧报/回收）
- `tests/drill_test.py` — 新增 6 组专项测试
- `Dockerfile`、`docker-compose.yml`、`.dockerignore`、`requirements.txt` — 容器化交付（未改）

## 实测结果

环境：Python 3.11 + FastAPI 0.165 + uvicorn 0.54，本地 SQLite（WAL）。

1. **重置写入量不随历史增长**：SQL trace 显示 20 条与 5000 条历史上报下，`reset` 均执行
   **同样 4 条写语句**（UPDATE drills、INSERT drills、INSERT rosters、INSERT drill_state），
   不触及 reports/events；耗时 3.20ms vs 3.83ms。5000 条旧上报重置后逐行仍在。
2. **旧报迟到**：重置后用旧版号、与新演练相同的 Pod 和轮号上报 → `ignored`；
   新演练登记同 Pod 同轮号上报 → `accepted`，目标不受旧报影响（HTTP 与进程内双重验证）。
3. **分批回收与重启续清**：400+ 行退役数据按每批 100 删除（HTTP 实测 350 行 →
   `[100,100,100,58]`）；删除中途换新 `Scaler` 实例（模拟重启）后继续清理直至
   `has_more=false`；回收与当前演练上报交错时当前数据一行不丢；多个退役演练按 id
   从旧到新逐个清空。
4. **失败回滚**：用 SQLite 触发器分别向 reset/reclaim 注入 `RAISE(ABORT)`，异常抛出后
   目标/名单不变、无遗留半成品演练、退役记录一行未少；解除故障后操作正常推进。
5. **旧库迁移**：按 v1 schema 手工建库并写入数据，打开即迁移，版号/上报进度/低负载累计/
   事件历史全部沿用，后续版号接续旧序列（3→4）；故意破坏旧库使迁移失败，旧表旧数据保持
   原样，修复后重试迁移成功。
6. 原伸缩规则场景（漏报扩容、并发幂等、连续低负载缩容、就绪数门槛）63 项 HTTP 断言全部
   通过；服务日志无 error/warning；`/docs`、`/openapi.json` 正常。

## 余项

- 本沙箱无 Docker 守护进程，`docker compose up --build` 未实际构建；Dockerfile/compose
  内容未改动，建议在有 Docker 的环境跑一次冒烟（卷内旧版 DB 会自动迁移）。
- 版号改为全局单调后，重置不再回到版号 1（新演练初始为空名单、版号 0，首次登记即取序列
  下一个值）；这是“持旧版号迟到上报必须忽略”且不改上报格式的必然结果，旧客户端无需改造。
- 回收按演练 id 从旧到新、单表 `rowid` 顺序删除；单演练极大时前几次调用都花在同一张表上，
  属预期。预算 100 行含最终的 drills 壳行删除。
- 单进程 + 全局锁串行化；跨进程依赖 SQLite `BEGIN IMMEDIATE` 的写锁，未在多进程下实测。
