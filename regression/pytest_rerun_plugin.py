"""pytest 插件：续跑服务的子进程侧协议。

职责：
1. 注册 ``--round-dir`` / ``--process-seq`` / ``--only`` / ``--capfd`` 选项；
2. ``--only`` 白名单外的用例在收集阶段直接 deselected，实现“只补跑
   尚无最终结果的用例”；
3. 每条用例必须等 **setup/call/teardown 三阶段全部结束** 才写最终结果，
   清理阶段报错（包括 fixture finalizer 抛错）记为该用例 failed；
4. 清理开始时落 teardown 事件，供 API 查询“是否已到清理阶段”；
5. 订单库迁移回归：每次进程结束时（三项清理都已结束）把本次独占 SQLite
   库的真实改动（表结构 + 样例订单行）写入 ``db-after-<seq>.json``，
   证明用例确实改表并提交了订单更新；子进程直接连该库。

样例库路径来自环境变量 ``RERUN_ROUND_CONFIG`` 指向的轮次运行配置。
"""
from __future__ import annotations

import json
import os
import sqlite3
from pathlib import Path
from typing import Any

import pytest


def pytest_addoption(parser: pytest.Parser) -> None:
    group = parser.getgroup("rerun")
    group.addoption(
        "--round-dir",
        default=None,
        help="轮次数据目录，结果分片/事件/标记都写在这里",
    )
    group.addoption(
        "--process-seq",
        type=int,
        default=0,
        help="当前 pytest 子进程在本轮中的累计序号",
    )
    group.addoption(
        "--only",
        action="append",
        default=[],
        help="只执行给定 node id（可重复传入，也可逗号分隔多个）",
    )
    group.addoption(
        "--capfd",
        default=None,
        help="进程结束时把样例库改动快照写入该路径（JSON）",
    )


def _load_round_config() -> dict[str, Any]:
    path = os.environ.get("RERUN_ROUND_CONFIG")
    if not path:
        return {}
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return {}


def _capture_db_snapshot(db_path: str, out_path: str) -> None:
    """把迁移后的库结构、样例订单与提交记录导出为 JSON 快照。

    这里只读，不修改库；调用发生在子进程退出阶段，所有用例结果都已定稿。
    """
    payload: dict[str, Any] = {"db_path": db_path}
    try:
        conn = sqlite3.connect(db_path)
        try:
            integrity = conn.execute("PRAGMA integrity_check").fetchone()[0]
            payload["integrity"] = integrity
            payload["baseline_id"] = conn.execute(
                "SELECT value FROM baseline_meta WHERE key='baseline_id'"
            ).fetchone()[0]
            payload["orders_table"] = sorted(
                name
                for (name,) in conn.execute(
                    "SELECT name FROM sqlite_master "
                    "WHERE type='table' AND name='orders'"
                )
            )
            columns = [
                {"name": row[1], "type": row[2], "notnull": row[3], "default": row[4]}
                for row in conn.execute("PRAGMA table_info(orders)")
            ]
            payload["orders_columns"] = columns
            payload["indexes"] = sorted(
                row[1]
                for row in conn.execute("PRAGMA index_list(orders)")
            )
            payload["orders"] = [
                dict(zip(("order_id", "status", "updated_at"), row))
                for row in conn.execute(
                    "SELECT order_id, status, updated_at FROM orders "
                    "ORDER BY order_id"
                )
            ]
            payload["migration_log"] = [
                {"order_id": row[0], "from_status": row[1], "to_status": row[2],
                 "committed": bool(row[3])}
                for row in conn.execute(
                    "SELECT order_id, from_status, to_status, committed "
                    "FROM migration_log ORDER BY rowid"
                )
            ]
        finally:
            conn.close()
        payload["captured"] = True
    except Exception as exc:  # noqa: BLE001 - 快照失败只记录原因
        payload["captured"] = False
        payload["error"] = str(exc)
    Path(out_path).parent.mkdir(parents=True, exist_ok=True)
    tmp = Path(out_path).with_suffix(".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, Path(out_path))


def pytest_sessionfinish(session: pytest.Session, exitstatus: int) -> None:
    capfd = session.config.getoption("--capfd")
    if not capfd:
        return
    config = _load_round_config()
    db_path = config.get("db_path")
    if not db_path:
        return
    _capture_db_snapshot(db_path, capfd)


class RerunState:
    def __init__(self, round_dir: Path, seq: int) -> None:
        self.round_dir = round_dir
        self.seq = seq
        self.shard = round_dir / f"results-{seq}.jsonl"
        self.events = round_dir / "events.log"
        # node id -> {"setup": report, "call": report, "teardown": report}
        self.phases: dict[str, dict[str, pytest.TestReport]] = {}

    def write_event(self, payload: dict[str, Any]) -> None:
        line = json.dumps(payload, ensure_ascii=False) + "\n"
        with self.events.open("a", encoding="utf-8") as fh:
            fh.write(line)

    def write_result(self, result: dict[str, Any]) -> None:
        with self.shard.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(result, ensure_ascii=False) + "\n")


_STATE: RerunState | None = None
_ALLOWED: set[str] | None = None


def pytest_configure(config: pytest.Config) -> None:
    global _STATE, _ALLOWED
    round_dir = config.getoption("--round-dir")
    if not round_dir:
        return
    seq = int(config.getoption("--process-seq"))
    Path(round_dir).mkdir(parents=True, exist_ok=True)
    _STATE = RerunState(Path(round_dir), seq)

    raw = config.getoption("--only") or []
    allowed: set[str] = set()
    for chunk in raw:
        for nid in chunk.split(","):
            nid = nid.strip()
            if nid:
                allowed.add(nid)
    _ALLOWED = allowed or None


def pytest_collection_modifyitems(
    config: pytest.Config, items: list[pytest.Item]
) -> None:
    if _ALLOWED is None:
        return
    kept = [item for item in items if item.nodeid in _ALLOWED]
    deselected = [item for item in items if item.nodeid not in _ALLOWED]
    if deselected:
        config.hook.pytest_deselected(items=deselected)
    items[:] = kept


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_protocol(item: pytest.Item, nextitem: pytest.Item | None):
    # 在三阶段协议开始前记录；若 teardown 期间被中止，本用例不会写结果，
    # 续跑时自然重新执行。
    if _STATE is not None:
        _STATE.write_event(
            {"event": "item_started", "seq": _STATE.seq, "node_id": item.nodeid}
        )
    yield


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_teardown(item: pytest.Item, nextitem: pytest.Item | None):
    # 该 wrapper 的 yield 之前部分保证先于默认实现里的 fixture
    # finalizer 执行，用于“已进入清理阶段”的查询
    if _STATE is not None:
        _STATE.write_event(
            {"event": "teardown_started", "seq": _STATE.seq, "node_id": item.nodeid}
        )
    yield


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item: pytest.Item, call: pytest.CallInfo):
    outcome = yield
    if _STATE is None:
        return
    report = outcome.get_result()
    phases = _STATE.phases.setdefault(
        item.nodeid, {"setup": None, "call": None, "teardown": None}
    )
    if report.when in phases:
        phases[report.when] = report

    # 关键：只在 teardown 阶段报告出现时定稿结果，保证“单项清理结束才定结果”
    if report.when != "teardown":
        return

    setup_r = phases.get("setup")
    call_r = phases.get("call")
    teardown_r = report

    longrepr = ""
    if teardown_r.failed:
        # 清理报错算该项失败，且优先展示清理错误
        final_outcome = "failed"
        longrepr = str(teardown_r.longrepr or "")
        failure_phase = "teardown"
    elif setup_r is not None and setup_r.failed:
        final_outcome = "failed"
        longrepr = str(setup_r.longrepr or "")
        failure_phase = "setup"
    elif call_r is not None and call_r.failed:
        final_outcome = "failed"
        longrepr = str(call_r.longrepr or "")
        failure_phase = "call"
    elif setup_r is not None and setup_r.skipped:
        final_outcome = "skipped"
        failure_phase = None
    else:
        final_outcome = "passed"
        failure_phase = None

    duration = sum(
        (r.duration for r in phases.values() if r is not None), 0.0
    )
    result = {
        "node_id": item.nodeid,
        "outcome": final_outcome,
        "failure_phase": failure_phase,
        "duration_seconds": round(duration, 4),
        "process_seq": _STATE.seq,
        "longrepr": longrepr,
    }
    _STATE.write_result(result)
    _STATE.write_event(
        {
            "event": "item_finalized",
            "seq": _STATE.seq,
            "node_id": item.nodeid,
            "outcome": final_outcome,
            "failure_phase": failure_phase,
        }
    )
