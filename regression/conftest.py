"""内置回归套件的公共 fixture。

- ``session_resource``：带耗时的会话级 fixture，setup/teardown 都有真实耗时，
  且用 yield 风格，能演示“会话级资源在全部用例结束后才清理”。
- ``waits_in_teardown``：用例自身的清理阶段会阻塞，直到 API 侧创建
  ``teardown_release.flag`` 放行（或超时），用于验证“可查询是否已到清理阶段”。
- ``failing_teardown``：清理阶段必然抛错，用于验证“清理报错算该项失败”。
- ``orders_db``：在**子进程独占**的样例 SQLite 库上真实执行订单库迁移
  （新建 ``migration_log``、给 ``orders`` 加列/索引）并提交样例订单状态
  更新。路径来自 ``RERUN_ROUND_CONFIG``，不同轮次/不同进程互不共享。
"""
from __future__ import annotations

import json
import os
import sqlite3
import time
from pathlib import Path
from typing import Any

import pytest

TEARDOWN_WAIT_TIMEOUT = float(os.getenv("RERUN_TEARDOWN_WAIT_TIMEOUT", "300"))
POLL_INTERVAL = 0.2


def _round_dir(pytestconfig: pytest.Config) -> Path | None:
    value = pytestconfig.getoption("--round-dir", skip=True)
    return Path(value) if value else None


def _round_config() -> dict[str, Any]:
    path = os.environ.get("RERUN_ROUND_CONFIG")
    if not path:
        return {}
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return {}


def _migrate_and_update(db_path: str) -> dict[str, Any]:
    """真实迁移：加列 + 建索引 + 建迁移记录表，并提交样例订单状态更新。

    使用独立连接与显式事务；commit() 后重新读取校验，证明更新已提交。
    """
    conn = sqlite3.connect(db_path, timeout=30)
    try:
        conn.execute("BEGIN IMMEDIATE")
        # 1) 加列（SQLite 的 ALTER TABLE ADD COLUMN）
        columns = {
            row[1]
            for row in conn.execute("PRAGMA table_info(orders)")
        }
        if "migrated_at" not in columns:
            conn.execute("ALTER TABLE orders ADD COLUMN migrated_at TEXT")
        # 2) 建索引
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_orders_status ON orders(status)"
        )
        # 3) 迁移记录表
        conn.execute(
            "CREATE TABLE IF NOT EXISTS migration_log ("
            "  order_id TEXT PRIMARY KEY,"
            "  from_status TEXT NOT NULL,"
            "  to_status TEXT NOT NULL,"
            "  committed INTEGER NOT NULL"
            ")"
        )
        # 4) 样例订单状态更新：pending/paid -> processing，其余 -> migrated
        rows = conn.execute(
            "SELECT order_id, status FROM orders ORDER BY order_id"
        ).fetchall()
        updates: list[dict[str, str]] = []
        for order_id, status in rows:
            if status in {"pending", "paid"}:
                new_status = "processing"
            else:
                new_status = "migrated"
            conn.execute(
                "UPDATE orders SET status = ?, updated_at = ? WHERE order_id = ?",
                (new_status, time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), order_id),
            )
            conn.execute(
                "INSERT OR REPLACE INTO migration_log"
                "(order_id, from_status, to_status, committed) VALUES (?,?,?,1)",
                (order_id, status, new_status),
            )
            updates.append(
                {"order_id": order_id, "from_status": status, "to_status": new_status}
            )
        conn.execute(
            "UPDATE orders SET migrated_at = ? WHERE migrated_at IS NULL",
            (time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),),
        )
        # 5) 提交（必须真正落库，供报告核对）
        conn.commit()
        # 6) commit 后重新读取校验
        persisted = conn.execute(
            "SELECT COUNT(*) FROM orders WHERE status IN ('processing','migrated')"
        ).fetchone()[0]
        if persisted != len(updates) or not updates:
            raise AssertionError(
                f"订单更新未提交：期望 {len(updates)} 条，实际 {persisted} 条"
            )
        columns_after = sorted(
            row[1] for row in conn.execute("PRAGMA table_info(orders)")
        )
        indexes_after = sorted(
            row[1] for row in conn.execute("PRAGMA index_list(orders)")
        )
        return {
            "db_path": db_path,
            "column_added": "migrated_at" in columns_after,
            "columns_after": columns_after,
            "indexes_after": indexes_after,
            "updated_orders": updates,
            "committed_order_count": persisted,
        }
    finally:
        conn.close()


@pytest.fixture(scope="session")
def session_resource(pytestconfig: pytest.Config):
    """带耗时的会话级 fixture：只初始化一次，全部用例结束后统一清理。"""
    setup_start = time.monotonic()
    time.sleep(0.3)  # 模拟建立昂贵资源（数据库/集群连接等）
    round_dir = _round_dir(pytestconfig)
    if round_dir is not None:
        with (round_dir / "events.log").open("a", encoding="utf-8") as fh:
            fh.write(
                '{"event": "session_fixture_setup_done", '
                f'"duration": {round(time.monotonic() - setup_start, 4)}}}\n'
            )
    yield {"name": "session-resource", "setup_at": setup_start}

    # 会话级清理：所有用例（含其自身 teardown）结束后才执行
    time.sleep(0.3)  # 模拟释放资源的耗时
    if round_dir is not None:
        with (round_dir / "events.log").open("a", encoding="utf-8") as fh:
            fh.write('{"event": "session_fixture_teardown_done"}\n')


DEFAULT_ORDERS = [
    ("ORD-1001", "pending"),
    ("ORD-1002", "paid"),
    ("ORD-1003", "packed"),
    ("ORD-1004", "shipped"),
    ("ORD-1005", "cancelled"),
]


def _standalone_db() -> str:
    """未由 API 启动时（直接跑 ``pytest regression``）自建一个样例库。"""
    import tempfile

    fd, path = tempfile.mkstemp(prefix="orders-standalone-", suffix=".db")
    os.close(fd)
    conn = sqlite3.connect(path)
    try:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS baseline_meta ("
            "key TEXT PRIMARY KEY, value TEXT NOT NULL)"
        )
        conn.execute(
            "CREATE TABLE IF NOT EXISTS orders ("
            "order_id TEXT PRIMARY KEY, status TEXT NOT NULL,"
            "updated_at TEXT NOT NULL)"
        )
        now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        conn.executemany(
            "INSERT INTO orders(order_id, status, updated_at) VALUES (?,?,?)",
            [(oid, status, now) for oid, status in DEFAULT_ORDERS],
        )
        conn.execute(
            "INSERT INTO baseline_meta(key, value) VALUES ('baseline_id', 'standalone')"
        )
        conn.commit()
    finally:
        conn.close()
    return path


@pytest.fixture(scope="session", autouse=True)
def orders_migration(pytestconfig: pytest.Config):
    """会话级：在本次执行独占的库上真实改表 + 提交订单更新（只做一次）。

    自动启用，保证每轮 / 每次续跑都真实执行迁移；API 启动的进程通过
    ``RERUN_ROUND_CONFIG`` 指定本轮备库，直接跑套件时回退到自建样例库。
    """
    config = _round_config()
    db_path = config.get("db_path")
    if not db_path:
        # API 启动（插件已通过 -p 注册，option 上会有 round_dir）却缺本轮
        # 库路径，说明配置异常；直接跑套件（未注册插件）时回退自建样例库。
        if hasattr(pytestconfig.option, "round_dir"):
            raise AssertionError(
                "API 启动但未提供本轮样例库（RERUN_ROUND_CONFIG 缺失）"
            )
        db_path = _standalone_db()
    return _migrate_and_update(db_path)


@pytest.fixture()
def orders_db(orders_migration):
    """用例可见的迁移结果；报告据此展示实际使用的基准与改动。"""
    return orders_migration


@pytest.fixture()
def waits_in_teardown(request: pytest.FixtureRequest, pytestconfig: pytest.Config):
    yield
    # ---- 清理阶段：落标记后等待 API 放行 ----
    round_dir = _round_dir(pytestconfig)
    if round_dir is None:
        return
    wait_flag = round_dir / "teardown_wait.flag"
    release_flag = round_dir / "teardown_release.flag"
    node_id = request.node.nodeid
    # 每次等待都先清掉上一轮/上一次执行遗留的放行标记，避免直接复用
    release_flag.unlink(missing_ok=True)
    wait_flag.write_text(node_id, encoding="utf-8")
    with (round_dir / "events.log").open("a", encoding="utf-8") as fh:
        fh.write(
            '{"event": "teardown_waiting", '
            f'"node_id": "{node_id}"}}\n'
        )

    deadline = time.monotonic() + TEARDOWN_WAIT_TIMEOUT
    while time.monotonic() < deadline:
        if release_flag.exists():
            break
        time.sleep(POLL_INTERVAL)

    wait_flag.unlink(missing_ok=True)
    with (round_dir / "events.log").open("a", encoding="utf-8") as fh:
        fh.write(
            '{"event": "teardown_resumed", '
            f'"node_id": "{node_id}", '
            f'"timed_out": {str(not release_flag.exists()).lower()}}}\n'
        )
    if not release_flag.exists():
        raise AssertionError(
            f"{node_id} 清理阶段等待超时（{TEARDOWN_WAIT_TIMEOUT}s）"
        )


@pytest.fixture()
def failing_teardown():
    yield
    # 清理阶段报错：按需求应记为该用例失败，即便用例本体断言通过
    raise RuntimeError("模拟清理阶段失败：资源释放出错")
