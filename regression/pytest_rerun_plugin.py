"""pytest 插件：续跑服务的子进程侧协议。

职责：
1. 注册 ``--round-dir`` / ``--process-seq`` / ``--only`` 选项；
2. ``--only`` 白名单外的用例在收集阶段直接 deselected，实现“只补跑
   尚无最终结果的用例”；
3. 每条用例必须等 **setup/call/teardown 三阶段全部结束** 才写最终结果，
   清理阶段报错（包括 fixture finalizer 抛错）记为该用例 failed；
4. 清理开始时落 teardown 事件，供 API 查询“是否已到清理阶段”。
"""
from __future__ import annotations

import json
import os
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
