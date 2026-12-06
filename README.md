# pytest 续跑 API（订单库迁移回归）

订单库迁移回归会在样例 SQLite 库上**真实改表**（给 `orders` 加列、建索引、
建迁移记录表），并**提交**对样例订单状态的更新。服务提供 `pytest` 子进程
的启动 / 中止 / 续跑，以及**样例基准**的更换入口，全部可在
**Swagger UI（`/docs`）** 上操作。

核心语义：

- **基准**：一批「订单号 + 初始状态」构成一个基准，创建后得到 `baseline_id`。
  新建基准即“更换样例基准”，之后的**新轮次**使用它；**已在受理的轮次**保持
  受理时快照的基准号。
- **每轮独立可写库**：轮次每次真正执行（首跑 / 续跑）都从**本轮基准**的
  只读模板复制一份独占的 `orders-<seq>.db`。不同轮次可并行，互不覆盖。
- **中止后续跑**：仍从原基准重新备库，只补**尚无最终结果**的用例；
  已定稿结果历史保留。
- **备库失败**：返回可读原因，**测试不启动**；轮次状态为
  `provision_failed`，可直接再次调用续跑重试。
- **报告**：给出实际使用的 `baseline_id`、每次备库记录、库改动快照
  （列结构 / 索引 / 迁移日志 / 订单行）。

## 目录结构

```
app/                        # FastAPI 服务
├── config.py               # 环境变量配置（数据目录、回归目录、超时等）
├── store.py                # 轮次持久化：round.json / 结果分片 / 事件 / 标记
├── baselines.py            # 样例基准与每轮备库（模板 orders.db / 独占副本）
├── runner.py               # 子进程启动、监控、中止、续跑、备库失败处理
└── main.py                 # HTTP API + Swagger 文档（基准/轮次/运维分组）
regression/                 # 内置回归套件（在 pytest 子进程中实跑）
├── pytest_rerun_plugin.py  # 白名单过滤、teardown 后定稿、库改动快照
├── conftest.py             # 订单库迁移 fixture + 清理等待/清理失败 fixture
├── pytest.ini
└── tests/                  # 8 个内置用例（通过/失败/跳过/清理等待/清理失败）
tests/                      # 服务端到端自测（真实起 pytest 子进程、真实备库）
scripts/run_e2e.sh          # 跑端到端自测
scripts/run_local.sh        # 本地起服务（无 Docker）
Dockerfile
docker-compose.yml
requirements.txt
```

## 快速开始（Docker Compose）

```bash
docker compose up --build -d
# 打开 http://localhost:8000/docs 即可操作
curl http://localhost:8000/health
```

数据保存在命名卷 `rerun-data` 中；容器 / 服务重启后轮次与基准不丢，
启动时会把失去进程的 `running` 轮次自动标记为 `aborted` 等待续跑。

本地无 Docker 时：`scripts/run_local.sh`（需要 Python 3.11+）。

## 操作流程（均可在 /docs 点击）

### 样例基准（`样例基准` 分组）

| 步骤 | 接口 | 说明 |
| --- | --- | --- |
| A | `POST /api/baselines` | 用一批 `{order_id, initial_status}` **更换样例基准**，返回 `baseline_id`；默认设为当前基准 |
| B | `GET /api/baselines` | 列出全部基准与当前基准号 |
| C | `GET /api/baselines/active` | 查看当前基准及其订单批次 |
| D | `GET /api/baselines/{baseline_id}` | 查看指定基准（含订单列表与模板库路径） |
| E | `POST /api/baselines/{baseline_id}/activate` | 把已有基准设为当前基准（只影响之后受理的新轮次） |

### 轮次（`轮次` 分组）

| 步骤 | 接口 | 说明 |
| --- | --- | --- |
| 1 | `POST /api/rounds/start` | 受理时选定当前基准（可用 `?baseline_id=` 指定），collect-only 后按该基准备库并启动第 1 个子进程 |
| 2 | `GET /api/rounds/{id}/status` | 状态、基准号、备库信息、计数、`teardown_waiting`、进程信息 |
| 3 | `POST /api/rounds/{id}/abort`（或 `/suspend`） | 放行清理等待 + 整进程组 SIGTERM，超时升级 SIGKILL |
| 4 | `POST /api/rounds/{id}/resume` | **旧进程退出后**才允许；从原基准**重新备库**，只跑无最终结果的用例，进程序号 +1；备库失败时返回 409 可重试 |
| 5 | `POST /api/rounds/{id}/release-wait` | 放行停在清理阶段的用例 |
| 6 | `GET /api/rounds/{id}/report` | 实际基准号、历史结果、补跑清单、备库记录、库改动快照、累计进程数 |

另有 `GET /api/rounds`（轮次列表）、`GET /api/rounds/latest/status`、
`GET /health`。冲突操作（运行中续跑、无进程时中止等）返回 `409`。

## 关键设计

### 1. 基准在受理时选定，换基准只影响新轮次

`POST /api/rounds/start` 把当前基准（或查询参数指定的基准号）快照进轮次
元数据 `round.json` 的 `baseline_id` / `baseline`。之后任何新建 / 激活基准
都不会改写已受理轮次的基准，续跑也只用本轮记录的基准号备库。

### 2. 每次执行复制独占可写库

`runner._provision_and_spawn` 在每次真正启动 pytest 前调用
`BaselineStore.provision`：把基准模板 `orders.db` 复制成
`rounds/<rid>/orders-<seq>.db`，并校验 `integrity_check`、`orders` 表行数、
`baseline_id` 一致。子进程通过 `RERUN_ROUND_CONFIG` 拿到该库路径。不同轮次、
不同进程序号互不共享可写库，因此并行轮次安全。

### 3. 备库失败不启动测试，可重试

模板缺失 / 复制失败 / 校验不符时，`provision` 抛出带上下文的原因；轮次落
`provision_failed` 并记录 `provision.reason`、`provisions[]` 与事件。启动接口
返回 201 + 失败状态（测试未启动），续跑接口返回 409 且**不改变 pending**，
修复后同一 `resume` 即可重试；成功那次才计为一次真实进程。

### 4. 单项清理结束才定结果；清理报错算该项失败

插件 `pytest_rerun_plugin.py` 缓存每条用例的 setup/call/teardown 三段
`TestReport`，**只在 teardown 报告产生时**才向 `results-<seq>.jsonl`
写一条最终结果：

- teardown 失败（含 fixture finalizer 抛错）→ `outcome=failed,
  failure_phase=teardown`，即使本体断言通过；
- 本体断言失败 → `failure_phase=call`；setup 失败 → `failure_phase=setup`；
- 跳过 → `skipped`；否则 `passed`。每条结果带三阶段累计耗时与进程序号。

### 5. 清理阶段等候与查询

`waits_in_teardown` fixture 在用例 teardown 时写 `teardown_wait.flag`
（内容为 node id）并轮询 `teardown_release.flag`。status 接口的
`teardown_waiting` 字段可查“是否已到该阶段 / 是哪条用例”；
`release-wait` 接口创建放行标记。等待超时（默认 300s，
`RERUN_TEARDOWN_WAIT_TIMEOUT` 可调）按该用例失败处理。

### 6. 中断续跑只补跑无结果项

子进程被中止时，正在执行 / 清理未完成的用例**没有结果分片记录**。
续跑时用首轮 collect-only 保存的 `all_node_ids.json` 减去
`merged_results()` 的 key，得到 pending 清单，通过 `--only` 白名单
让 pytest 只执行这些用例。已通过 / 已失败的结果原样保留
（`process_seq` 标明来自哪个子进程）。

### 7. 进程模型与守护

- 每次 start/resume 起一个独立 pytest 子进程（独立进程组），
  `process_count` 单调累计（只计成功启动）；watchdog 线程 `wait()` 回收并落终态。
- abort：先 touch 放行标记（避免卡在清理等待），再 SIGTERM 整组，
  `RERUN_KILL_GRACE` 秒后 SIGKILL。
- 服务重启：`lifespan` 中 `recover_on_startup()` 把无句柄的 running
  轮次标记为 aborted。
- 轮次数据全部原子落盘（临时文件 + `os.replace`），结果按进程分文件
  追加，跨进程无写冲突。

## 内置用例（8 条，总耗时约 5s/进程）

| 用例 | 预期 |
| --- | --- |
| `test_ok_one/test_ok_two/test_ok_three/test_ok_four` | passed（驱动会话级 fixture 与订单库迁移） |
| `test_assertion_failure` | failed（call 阶段） |
| `test_waits_during_teardown` | teardown 阻塞至放行，放行后 passed |
| `test_body_passes_but_teardown_fails` | **failed（teardown 阶段）**，本体通过 |
| `test_skipped_case` | skipped |

订单迁移 fixture（`orders_migration`，会话级 autouse）在每个子进程独占库上
执行：给 `orders` 加 `migrated_at` 列、建 `idx_orders_status`、建
`migration_log` 表，并用事务提交样例订单状态更新；进程结束时插件把库的
真实结构与订单行写入 `db-after-<seq>.json`，报告据此展示。

## 自测

```bash
scripts/run_e2e.sh
```

包含 7 个真实子进程场景：

1. 完整轮次（清理等待/放行/清理失败定稿 + 库改动快照）；
2. abort 后续跑（只补 pending、历史保留、两次备库、进程数=2）；
3. 运行中续跑 409；
4. 服务重启孤儿轮次恢复后续跑；
5. 换基准 + 并行隔离（两轮不同基准各自独立库）；
6. 换基准后续跑仍用原基准；
7. 备库失败说明原因、不启动测试、续跑可重试。

本地无 Docker 时也可直接跑：`python3 -m pytest tests/ -q`（需已安装 requirements）。
若系统解释器即运行环境，子进程默认用 `sys.executable`，可用 `RERUN_PYTHON_BIN` 覆盖。

## 待补项 / 已知边界

- 单 uvicorn worker 设计：进程句柄保存在内存，多 worker 需外接任务队列。
- 暂无鉴权 / 多用户并发控制；同一轮次的写操作由进程内锁串行化。
- 报告目前为 JSON；如需 JUnit XML / HTML 可在插件侧追加 reporter。
- 基准库为单文件 SQLite 模板；接真实数据库迁移时替换 `regression/` 与
  备库实现即可，插件协议（`--round-dir/--process-seq/--only/--capfd`）不变。
