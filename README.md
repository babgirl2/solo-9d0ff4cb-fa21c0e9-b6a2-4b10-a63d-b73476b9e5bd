# 推理平台副本调度值班台

值班员用于在两台共享推理节点上安排模型副本，核心目标是**避免加载超时后重复占用显存**。
FastAPI + SQLite 实现，Docker Compose 一键启动 1 个调度平台 + 2 台可注入故障的本地节点。

## 一、快速启动

```bash
docker compose up --build
# 打开 http://localhost:8000
```

| 服务 | 端口 | 说明 |
| --- | --- | --- |
| platform | 8000 | 调度平台（网页 + REST API + 后台轮询/健康监测） |
| node-a | 9101 | 模拟节点 A，固定显存 8192MB |
| node-b | 9102 | 模拟节点 B，固定显存 8192MB |

不使用 Docker 时的本地运行方式：

```bash
pip install -r requirements.txt
# 终端 1/2：两个节点
NODE_ID=node-a NODE_NAME=模拟节点A CAPACITY_MB=8192 \
  uvicorn node.simulator:app --port 9101
NODE_ID=node-b NODE_NAME=模拟节点B CAPACITY_MB=8192 \
  uvicorn node.simulator:app --port 9102
# 终端 3：调度平台
PLATFORM_NODES="node-a|模拟节点A|http://127.0.0.1:9101|8192,node-b|模拟节点B|http://127.0.0.1:9102|8192" \
  uvicorn app.main:app --port 8000
```

## 二、网页操作

- **提交部署**：模型名、每副本显存（MB）、副本数（1～2）。
- **节点账本**：实时显示每台节点容量、已预留、剩余显存、在线状态与**隔离状态/最近清查结论**。
- **单节点清查**：每个节点一键清查，列出节点上 `loading/loaded/unloading`
  却未计入平台当前预留的**账外副本及其显存**；发现账外或清查失败立即隔离节点。
- **部署列表**：每个部署的副本分配（节点、epoch、状态、错误原因）与事件流水。
- **故障注入**：对每台节点一键切换 正常 / 延迟 / 失败(503) / 失联(挂起超时)，
  以及“下次加载失败”“迟到回执”“**模拟平台外加载（制造账外占用）**”“重置节点”。
- **手动对账 / 重试 / 清查**：部署行内与节点卡片内按钮；页面 2 秒自动刷新。

### 账外占用清查与节点隔离（值班场景）

平台外的作业可能绕过调度器直接在节点加载模型，显存账本却仍显示空闲。处置流程：

1. 值班员对可疑节点发起**单节点清查**：平台拉取节点全量副本清单，
   凡远端处于 `loading/loaded/unloading`（仍占显存）而平台当前预留
   （`PENDING/LOADING/LOADED/TIMEOUT/UNVERIFIED/RELEASING`）中没有对应 rid 的，
   判定为**账外副本**，逐条列出副本 ID、远端状态与显存。
2. 发现账外副本，或清查本身失败（节点失联/超时/显式 HTTP 故障，节点状态不可知），
   立即**隔离该节点**：新部署（含失败重试）不得再分配到它；
   **已有副本与显存预留保持不变**，在途加载/对账/释放流程不受影响。
3. 隔离只能由**再次清查**解除：必须确认节点可达且无任何账外占用，才会解除隔离恢复可分配。
4. **并发安全**：每次清查在写事务内领取单调递增的 `audit_seq`，结果落地前比对当前序号；
   较早清查的结论（哪怕是“干净/可解除”）一律作为过期结果丢弃，
   不能覆盖较新的隔离结论。部署提交与隔离检查在同一个串行 SQLite 写事务内，无法绕过已生效隔离。
5. 隔离期间可通过“通知卸载”让节点清理账外副本（仅作用于账外 rid，不触碰平台副本），
   清理后再次清查即可解除隔离。隔离状态持久化在 SQLite，进程重启不丢失。

## 三、核心调度规则（与需求逐条对应）

1. **副本分散**：同一部署的 2 个副本必须落在不同节点（按剩余显存降序选节点）。
2. **全部确认才可用**：所有副本都被节点确认 `loaded` 后部署才标记 `AVAILABLE`。
3. **并发不超额预留**：预留检查与插入在同一个 SQLite 写事务内串行执行，
   显存账本只统计仍占用的副本（`PENDING/LOADING/LOADED/TIMEOUT/UNVERIFIED/RELEASING`），
   不足时整个部署返回 409，不会产生半分配。
4. **超时/失联保留占用待核**：
   - 传输层错误（超时、连接失败）→ 节点真实状态不可知 → 副本转 `TIMEOUT`，**显存继续占用**；
   - 显式 HTTP 失败（4xx/5xx）→ 节点确认未占用 → 副本转 `LOAD_FAILED` 并释放预留。
5. **恢复对账**：节点恢复后由健康监测或业务调用成功联动触发自动对账，也可手动对账：
   - 节点无残留 → 副本确认 `RELEASED`，显存才可重新分配；
   - 节点其实已加载 → 同一 epoch 内补确认（合法，不算复活）；
   - 节点仍持有旧加载 → 重新下发卸载，直到确认释放；
   - 对账时节点仍失联 → 保持待核并在原因/备注中说明，绝不擅自释放。
6. **迟到回执不复活旧副本**：副本带 `epoch` 标识；重试开启新 epoch，
   节点侧与调度器侧都只接受当前 epoch 的状态，旧 epoch 回执被丢弃。
7. **失败可重试**：仅 `FAILED` 部署允许重试，重试前校验旧副本全部不再占显存，
   旧副本记录保留为终态用于审计。

## 四、状态机

部署：`PENDING（调度中）→ AVAILABLE（可用）/ FAILED（失败可重试）/ UNVERIFIED（待核）`

副本：
`PENDING → LOADING → LOADED`；异常分支 `TIMEOUT/UNVERIFIED → RELEASING → RELEASED`，
显式失败为 `LOAD_FAILED`（终态，不占显存）。

## 五、REST API 摘要

| 方法 | 路径 | 用途 |
| --- | --- | --- |
| POST | `/api/deployments` | 提交部署 `{model_name, mem_per_replica_mb, replica_count}`（隔离节点自动排除） |
| GET | `/api/deployments` / `/api/deployments/{id}` | 部署列表/详情（含副本与事件） |
| POST | `/api/deployments/{id}/retry` | 失败部署重试（新 epoch，同样排除隔离节点） |
| POST | `/api/deployments/{id}/reconcile` | 手动对账，返回逐条处置说明 |
| GET | `/api/nodes` | 节点显存账本、在线状态、隔离状态与最近清查结论（含账外副本清单） |
| POST | `/api/nodes/{id}/audit` | 单节点清查：账外/失败即隔离，再次清查通过才解除 |
| POST | `/api/nodes/{id}/external-load` | 演练：模拟平台外作业直接加载（制造账外占用） |
| POST | `/api/nodes/{id}/external-unload` | 演练：卸载指定账外副本（不影响平台副本与预留） |
| POST | `/api/nodes/{id}/control` | 故障注入（mode/延迟/load_fail 等） |
| POST | `/api/nodes/{id}/reset` | 重置节点模拟器 |
| GET | `/api/events` | 最近事件流水（含 AUDIT_*、NODE_QUARANTINED/LIFTED） |

清查返回体要点：`status` 为 `CLEAN/OFFBOOK/FAILED/STALE`，`stale=true` 表示该结果因
序号过期被丢弃；`quarantined` 为落地后的隔离状态；`off_book_replicas` 逐条给出
`{replica, model, mem_mb, epoch, status}`。

## 六、自测

```bash
pip install -r requirements.txt pytest pytest-asyncio
pytest -q
```

`tests/test_platform.py` 基于 ASGI 传输同时拉起调度器与两台独立节点，覆盖：
完整部署流程、并发超额预留、显式失败释放与重试、失联超时保留占用、
恢复对账撤销旧加载并确认释放、迟到回执不复活旧 epoch、对账失败保持待核并说明原因。

`tests/test_audit.py` 覆盖单节点清查与隔离：
账外 `loaded/loading/unloading` 副本识别并隔离、清查失败（503/失联）即隔离、
清理后再次清查才解除、隔离节点上新部署与重试均被拒（409）且已有副本/预留不变、
并发清查两类交错（旧“干净”结论不能解除较新隔离、旧“账外”结论不能覆盖较新干净结果）、
隔离不影响既有副本对账。

## 七、目录结构

```
app/            调度平台
  config.py     环境配置（节点、超时、轮询间隔）
  db.py         SQLite 访问层（WAL + 写锁事务，含 nodes 隔离字段的旧库自动迁移）
  models.py     状态常量与中文映射（含清查结论 CLEAN/OFFBOOK/FAILED/STALE）
  node_client.py 节点 HTTP 客户端（区分传输失败与显式 HTTP 失败，含 inventory 清查）
  service.py    调度核心：预留/加载/超时/对账/重试/健康监测/单节点清查隔离
  main.py       FastAPI 入口、后台任务、故障注入代理、清查与账外演练 API
  static/index.html 值班网页（隔离徽标、清查按钮、账外副本清单与通知卸载）
node/
  simulator.py  节点模拟器（应用工厂，支持延迟/失败/失联/迟到回执，
                含 /inventory 清单与平台外加载/卸载演练端点）
tests/          端到端自测（test_platform.py 调度规则；test_audit.py 清查隔离与并发交错）
docker-compose.yml / Dockerfile
```

## 八、关键环境变量

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `PLATFORM_NODES` | 两台 8192MB 节点 | `id|名称|url|容量MB`，逗号分隔 |
| `PLATFORM_DB` | `data/platform.db` | SQLite 路径 |
| `NODE_CALL_TIMEOUT` | `1.5` 秒 | 单次节点 HTTP 调用超时 |
| `LOAD_TIMEOUT` | `30` 秒 | 等待加载确认上限，超时转待核 |
| `POLL_INTERVAL` / `HEALTH_INTERVAL` | `1` / `10` 秒 | 轮询与健康探测间隔 |
