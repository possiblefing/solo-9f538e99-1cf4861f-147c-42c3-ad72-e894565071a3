"""普通通过用例（同时驱动会话级 fixture 与订单库迁移）。"""
import sqlite3
import time


def test_ok_one(session_resource, orders_db):
    time.sleep(0.4)
    assert session_resource["name"] == "session-resource"
    # 迁移已提交：每条订单状态被改写，且迁移记录与库内容一致
    assert orders_db["column_added"] is True
    assert orders_db["committed_order_count"] == len(orders_db["updated_orders"])
    with sqlite3.connect(orders_db["db_path"]) as conn:
        row = conn.execute(
            "SELECT COUNT(*) FROM orders WHERE status IN ('processing','migrated')"
        ).fetchone()
    assert row is not None and row[0] == orders_db["committed_order_count"]


def test_ok_two(session_resource, orders_db):
    time.sleep(0.4)
    assert 1 + 1 == 2
    # 迁移确已改表：orders 上出现 migrated_at 列与状态索引
    assert "migrated_at" in orders_db["columns_after"]
    assert "idx_orders_status" in orders_db["indexes_after"]
