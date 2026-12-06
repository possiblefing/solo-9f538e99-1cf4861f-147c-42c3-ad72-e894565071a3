"""样例订单基准与每轮 SQLite 备库。

概念：
- **基准（baseline）**：一批「订单号 + 初始状态」，持久化成一个只读模板
  SQLite 库 ``orders.db``，并得到一个 ``baseline_id``。创建新基准即“更换
  样例基准”，当前基准指针 ``active_baseline`` 随之切换。
- **备库（provision）**：轮次被受理时记录当时选定的 ``baseline_id``；该轮
  每次真正启动 pytest（首跑或续跑）前，都把模板库复制成该次执行独占的
  ``orders-<seq>.db``。不同轮次 / 不同进程序号互不共享可写库。

备库失败抛 ``ProvisionError``，调用方不启动测试并把原因落到轮次元数据，
后续 ``resume`` 可重试。
"""
from __future__ import annotations

import json
import os
import shutil
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

from . import config

# 默认样例：服务首次启动、尚无任何基准时自动生成
DEFAULT_ORDERS: list[dict[str, str]] = [
    {"order_id": "ORD-1001", "initial_status": "pending"},
    {"order_id": "ORD-1002", "initial_status": "paid"},
    {"order_id": "ORD-1003", "initial_status": "packed"},
    {"order_id": "ORD-1004", "initial_status": "shipped"},
    {"order_id": "ORD-1005", "initial_status": "cancelled"},
]

# baseline_meta 保存基准号等元信息；orders 是迁移/更新回归直接操作的表
_SCHEMA = """
CREATE TABLE IF NOT EXISTS baseline_meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS orders (
    order_id  TEXT PRIMARY KEY,
    status    TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
"""

MAX_ORDERS = 10_000


class BaselineError(Exception):
    """基准创建 / 选择错误。"""


class ProvisionError(Exception):
    """备库失败（原因会原样返回给调用方）。"""


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


def _normalize_orders(orders: Iterable[dict[str, Any]]) -> list[dict[str, str]]:
    normalized: list[dict[str, str]] = []
    seen: set[str] = set()
    for raw in orders:
        if not isinstance(raw, dict):
            raise BaselineError("每条订单必须是包含 order_id / initial_status 的对象")
        order_id = str(raw.get("order_id") or "").strip()
        initial_status = str(raw.get("initial_status") or "").strip()
        if not order_id:
            raise BaselineError("订单号不能为空")
        if not initial_status:
            raise BaselineError(f"订单 {order_id} 的初始状态不能为空")
        if len(order_id) > 128:
            raise BaselineError(f"订单号过长：{order_id[:20]}…")
        if len(initial_status) > 64:
            raise BaselineError(f"订单 {order_id} 的初始状态过长")
        if order_id in seen:
            raise BaselineError(f"订单号重复：{order_id}")
        seen.add(order_id)
        normalized.append(
            {"order_id": order_id, "initial_status": initial_status}
        )
    if not normalized:
        raise BaselineError("订单批次不能为空")
    if len(normalized) > MAX_ORDERS:
        raise BaselineError(f"单批订单不能超过 {MAX_ORDERS} 条")
    return normalized


def _build_template(
    path: Path,
    baseline_id: str,
    orders: list[dict[str, str]],
    created_at: str,
) -> None:
    """在 path 处创建基准模板 SQLite 库（调用方负责失败清理）。"""
    conn = sqlite3.connect(path)
    try:
        conn.executescript(_SCHEMA)
        conn.executemany(
            "INSERT INTO orders(order_id, status, updated_at) VALUES (?, ?, ?)",
            [
                (o["order_id"], o["initial_status"], created_at)
                for o in orders
            ],
        )
        conn.executemany(
            "INSERT INTO baseline_meta(key, value) VALUES (?, ?)",
            [
                ("baseline_id", baseline_id),
                ("created_at", created_at),
                ("order_count", str(len(orders))),
            ],
        )
        conn.commit()
        check = conn.execute("PRAGMA integrity_check").fetchone()[0]
        if check != "ok":
            raise BaselineError(f"生成基准库完整性检查未通过：{check}")
    finally:
        conn.close()


class BaselineStore:
    """基准目录与当前基准指针的管理。"""

    def __init__(self, data_dir: Path | None = None) -> None:
        self.data_dir = data_dir or config.DATA_DIR
        self.baselines_dir = self.data_dir / "baselines"
        self.baselines_dir.mkdir(parents=True, exist_ok=True)
        self._active_file = self.data_dir / config.ACTIVE_BASELINE_FILE
        self._lock = threading.RLock()

    # ---------- 路径 ----------
    def baseline_dir(self, baseline_id: str) -> Path:
        return self.baselines_dir / baseline_id

    def metadata_file(self, baseline_id: str) -> Path:
        return self.baseline_dir(baseline_id) / config.BASELINE_FILE

    def template_file(self, baseline_id: str) -> Path:
        return self.baseline_dir(baseline_id) / config.BASELINE_DB_FILE

    # ---------- 查询 ----------
    def list_baselines(self) -> list[dict[str, Any]]:
        active = self.active_id()
        items: list[dict[str, Any]] = []
        if not self.baselines_dir.exists():
            return items
        for path in sorted(self.baselines_dir.iterdir()):
            if not path.is_dir():
                continue
            try:
                meta = self.load_metadata(path.name)
            except Exception:
                continue
            items.append(
                {
                    "baseline_id": meta["baseline_id"],
                    "created_at": meta.get("created_at"),
                    "order_count": meta.get("order_count", len(meta.get("orders", []))),
                    "name": meta.get("name"),
                    "source": meta.get("source"),
                    "active": path.name == active,
                }
            )
        return items

    def load_metadata(self, baseline_id: str) -> dict[str, Any]:
        path = self.metadata_file(baseline_id)
        if not path.exists():
            raise BaselineError(f"基准不存在：{baseline_id}")
        try:
            meta = json.loads(path.read_text(encoding="utf-8"))
        except Exception as exc:  # noqa: BLE001 - 统一转成可读原因
            raise BaselineError(f"基准元数据无法读取：{path}（{exc}）") from exc
        return meta

    def active_id(self) -> str | None:
        if not self._active_file.exists():
            return None
        value = self._active_file.read_text(encoding="utf-8").strip()
        return value or None

    def active_metadata(self) -> dict[str, Any] | None:
        baseline_id = self.active_id()
        if not baseline_id:
            return None
        try:
            return self.load_metadata(baseline_id)
        except BaselineError:
            return None

    # ---------- 写入 ----------
    def set_active(self, baseline_id: str) -> None:
        # 先确认基准存在，避免把指针指向坏目录
        meta = self.load_metadata(baseline_id)
        with self._lock:
            _atomic_write_text(self._active_file, meta["baseline_id"])

    def create(
        self,
        orders: Iterable[dict[str, Any]],
        *,
        name: str | None = None,
        source: str = "api",
        activate: bool = True,
    ) -> dict[str, Any]:
        normalized = _normalize_orders(orders)
        with self._lock:
            baseline_id = self._new_baseline_id()
            bdir = self.baseline_dir(baseline_id)
            bdir.mkdir(parents=True)
            created_at = _utc_now()
            template = self.template_file(baseline_id)
            try:
                _build_template(template, baseline_id, normalized, created_at)
                meta = {
                    "baseline_id": baseline_id,
                    "created_at": created_at,
                    "name": (name or "").strip() or None,
                    "source": source,
                    "order_count": len(normalized),
                    "orders": normalized,
                }
                _atomic_write_text(
                    self.metadata_file(baseline_id),
                    json.dumps(meta, ensure_ascii=False, indent=2),
                )
            except Exception as exc:
                # 建库/写元数据失败：清掉半成品，避免留下不可用基准
                shutil.rmtree(bdir, ignore_errors=True)
                if isinstance(exc, BaselineError):
                    raise
                raise BaselineError(f"创建基准失败：{exc}") from exc
            if activate:
                _atomic_write_text(self._active_file, baseline_id)
            return meta

    def ensure_active(self) -> dict[str, Any]:
        """返回当前基准；没有指针时选最新基准，一个都没有则建默认基准。"""
        with self._lock:
            active = self.active_metadata()
            if active is not None:
                return active
            existing = self.list_baselines()
            if existing:
                latest = existing[-1]["baseline_id"]
                self.set_active(latest)
                return self.load_metadata(latest)
            return self.create(
                DEFAULT_ORDERS,
                name="内置样例订单",
                source="bootstrap",
                activate=True,
            )

    def _new_baseline_id(self) -> str:
        # 微秒 + 冲突重试，保证 ID 可排序且唯一
        for _ in range(100):
            candidate = "base-" + datetime.now(timezone.utc).strftime(
                "%Y%m%d-%H%M%S-%f"
            )
            if not self.baseline_dir(candidate).exists():
                return candidate
        raise BaselineError("无法生成唯一基准号")

    # ---------- 备库 ----------
    def provision(
        self,
        round_id: str,
        seq: int,
        round_dir: Path,
        baseline_id: str,
    ) -> dict[str, Any]:
        """从指定基准复制一份本轮本进程独占的可写 SQLite 库。

        ``seq`` 对应本轮第几次启动 pytest；每次启动都重新复制，保证中止后
        续跑拿到的仍是原基准的干净副本。
        """
        dest = round_dir / f"orders-{seq}.db"
        tmp = dest.with_name(dest.name + ".tmp")
        reason_prefix = (
            f"备库失败（轮次 {round_id}，第 {seq} 次执行，"
            f"基准 {baseline_id}）"
        )
        try:
            meta = self.load_metadata(baseline_id)
            template = self.template_file(baseline_id)
            if not template.exists():
                raise ProvisionError(
                    f"{reason_prefix}：基准模板不存在：{template}"
                )
            if not template.is_file() or template.stat().st_size == 0:
                raise ProvisionError(
                    f"{reason_prefix}：基准模板为空或不可读：{template}"
                )
            expected_count = int(
                meta.get("order_count", len(meta.get("orders", [])))
            )
            round_dir.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(template, tmp)
            os.replace(tmp, dest)
        except ProvisionError:
            tmp.unlink(missing_ok=True)
            raise
        except Exception as exc:  # noqa: BLE001 - 复制/磁盘错误都转成可读原因
            tmp.unlink(missing_ok=True)
            raise ProvisionError(f"{reason_prefix}：{exc}") from exc

        try:
            check = self._validate_copy(dest, baseline_id, expected_count)
        except Exception as exc:  # noqa: BLE001
            dest.unlink(missing_ok=True)
            if isinstance(exc, ProvisionError):
                raise
            raise ProvisionError(f"{reason_prefix}：{exc}") from exc

        return {
            "seq": seq,
            "baseline_id": baseline_id,
            "db_path": str(dest),
            "order_count": check["order_count"],
            "provisioned_at": _utc_now(),
            "status": "ready",
        }

    @staticmethod
    def _validate_copy(
        path: Path, baseline_id: str, expected_count: int
    ) -> dict[str, Any]:
        conn = sqlite3.connect(path)
        try:
            integrity = conn.execute("PRAGMA integrity_check").fetchone()[0]
            if integrity != "ok":
                raise ProvisionError(f"SQLite 完整性检查未通过：{integrity}")
            tables = {
                row[0]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )
            }
            if "orders" not in tables or "baseline_meta" not in tables:
                raise ProvisionError("备库缺少 orders / baseline_meta 表")
            count = conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0]
            if count != expected_count:
                raise ProvisionError(
                    f"备库订单数不符：期望 {expected_count}，实际 {count}"
                )
            row = conn.execute(
                "SELECT value FROM baseline_meta WHERE key='baseline_id'"
            ).fetchone()
            if not row or row[0] != baseline_id:
                raise ProvisionError(
                    "备库 baseline_id 与轮次基准不符："
                    f"期望 {baseline_id}，实际 {row[0] if row else '缺失'}"
                )
            return {"order_count": count}
        except sqlite3.DatabaseError as exc:
            raise ProvisionError(f"无法读取备库：{exc}") from exc
        finally:
            conn.close()
