# pytest 续跑 API（FastAPI）

CI 测试进程中途退出后，发布人员在 **Swagger UI（`/docs`）** 上启动 / 中止
pytest 子进程，并按**原轮次**续跑同一轮回归。用例只在**清理（teardown）
结束后**才写最终结果；续跑只补跑尚无最终结果的用例；报告保留全部历史
通过 / 失败结果，并列出补跑项与累计启动的测试进程数。

## 目录结构

```
app/                        # FastAPI 服务
├── config.py               # 环境变量配置（数据目录、回归目录、超时等）
├── store.py                # 轮次持久化：round.json / 结果分片 / 事件 / 标记
├── runner.py               # 子进程启动、监控(watchdog)、中止(SIGTERM→SIGKILL)、续跑
└── main.py                 # HTTP API + Swagger 文档
regression/                 # 内置回归套件（在 pytest 子进程中实跑）
├── pytest_rerun_plugin.py  # 子进程侧插件：白名单过滤、teardown 后定稿、清理失败记失败
├── conftest.py             # 带耗时的会话级 fixture + 清理等待/清理失败 fixture
├── pytest.ini
└── tests/                  # 8 个内置用例（通过/失败/跳过/清理等待/清理失败）
tests/                      # 服务端到端自测（真实起 pytest 子进程）
scripts/run_local.sh        # 本地起服务
scripts/run_e2e.sh          # 跑端到端自测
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

数据保存在命名卷 `rerun-data` 中；容器 / 服务重启后轮次结果不丢，
启动时会把失去进程的 `running` 轮次自动标记为 `aborted` 等待续跑。

本地无 Docker 时：`scripts/run_local.sh`（需要 Python 3.11+）。

## 操作流程（均可在 /docs 点击）

| 步骤 | 接口 | 说明 |
| --- | --- | --- |
| 1 | `POST /api/rounds/start` | collect-only 收集全部 node id 后启动第 1 个 pytest 子进程 |
| 2 | `GET /api/rounds/{id}/status` | 查状态、已通过/失败数、pending、`teardown_waiting`、进程信息 |
| 3 | `POST /api/rounds/{id}/abort` | 放行清理等待 + 整进程组 SIGTERM，超时升级 SIGKILL |
| 4 | `POST /api/rounds/{id}/resume` | **旧进程退出后**才允许；只跑无最终结果的用例，进程序号 +1 |
| 5 | `POST /api/rounds/{id}/release-wait` | 放行停在清理阶段的用例 |
| 6 | `GET /api/rounds/{id}/report` | 历史结果、补跑清单、累计进程数 |

另有 `GET /api/rounds`（轮次列表）、`GET /api/rounds/latest/status`、
`GET /health`。所有冲突操作（运行中续跑、无进程时中止等）返回 `409`。

## 关键设计

### 1. 单项清理结束才定结果；清理报错算该项失败

插件 `pytest_rerun_plugin.py` 缓存每条用例的 setup/call/teardown 三段
`TestReport`，**只在 teardown 报告产生时**才向 `results-<seq>.jsonl`
写一条最终结果：

- teardown 失败（含 fixture finalizer 抛错）→ `outcome=failed,
  failure_phase=teardown`，即使本体断言通过；
- 本体断言失败 → `failure_phase=call`；setup 失败 → `failure_phase=setup`；
- 跳过 → `skipped`；否则 `passed`。每条结果带三阶段累计耗时与进程序号。

### 2. 清理阶段等候与查询

`waits_in_teardown` fixture 在用例 teardown 时写 `teardown_wait.flag`
（内容为 node id）并轮询 `teardown_release.flag`。status 接口的
`teardown_waiting` 字段可查“是否已到该阶段 / 是哪条用例”；
`release-wait` 接口创建放行标记。等待超时（默认 300s，
`RERUN_TEARDOWN_WAIT_TIMEOUT` 可调）按该用例失败处理。

### 3. 中断续跑只补跑无结果项

子进程被中止时，正在执行 / 清理未完成的用例**没有结果分片记录**。
续跑时用首轮 collect-only 保存的 `all_node_ids.json` 减去
`merged_results()` 的 key，得到 pending 清单，通过 `--only` 白名单
让 pytest 只执行这些用例。已通过 / 已失败的结果原样保留
（`process_seq` 标明来自哪个子进程）。

### 4. 进程模型与守护

- 每次 start/resume 起一个独立 pytest 子进程（独立进程组），
  `process_count` 单调累计；watchdog 线程 `wait()` 回收并落终态。
- abort：先 touch 放行标记（避免卡在清理等待），再 SIGTERM 整组，
  `RERUN_KILL_GRACE` 秒后 SIGKILL。
- 服务重启：`lifespan` 中 `recover_on_startup()` 把无句柄的 running
  轮次标记为 aborted。
- 轮次数据全部原子落盘（临时文件 + `os.replace`），结果按进程分文件
  追加，跨进程无写冲突。

## 内置用例（8 条，总耗时约 5s/进程）

| 用例 | 预期 |
| --- | --- |
| `test_ok_one/test_ok_two/test_ok_three/test_ok_four` | passed（驱动会话级 fixture） |
| `test_assertion_failure` | failed（call 阶段） |
| `test_waits_during_teardown` | teardown 阻塞至放行，放行后 passed |
| `test_body_passes_but_teardown_fails` | **failed（teardown 阶段）**，本体通过 |
| `test_skipped_case` | skipped |

## 自测

```bash
scripts/run_e2e.sh
```

包含 4 个真实子进程场景：完整轮次（清理等待/放行/清理失败定稿）、
abort 后续跑（只补 pending、历史结果保留、累计进程数=2）、
运行中续跑 409、服务重启孤儿轮次恢复后续跑。

## 待补项 / 已知边界

- 单 uvicorn worker 设计：进程句柄保存在内存，多 worker 需外接任务队列。
- 暂无鉴权 / 多用户并发控制；同一轮次的写操作由进程内锁串行化。
- 报告目前为 JSON；如需 JUnit XML / HTML 可在插件侧追加 reporter。
- 内置用例的耗时为 `sleep` 模拟；接真实项目时替换 `regression/` 即可，
  插件协议（`--round-dir/--process-seq/--only`）不变。
