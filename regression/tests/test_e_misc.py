"""补充用例：通过与跳过，保证续跑时存在多个无结果项可补。"""
import time

import pytest


def test_ok_three(session_resource, orders_db):
    time.sleep(0.4)
    assert "resource" in session_resource["name"]
    # 迁移提交后每条样例订单都有对应的迁移记录
    assert len(orders_db["updated_orders"]) == orders_db["committed_order_count"]


def test_ok_four(session_resource, orders_db):
    time.sleep(0.4)
    assert isinstance(session_resource["setup_at"], float)
    assert orders_db["updated_orders"], "样例订单更新不能为空"


@pytest.mark.skip(reason="演示 skipped 也在清理结束后定稿")
def test_skipped_case(session_resource):
    assert False
