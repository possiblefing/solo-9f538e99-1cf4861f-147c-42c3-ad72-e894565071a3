"""补充用例：通过与跳过，保证续跑时存在多个无结果项可补。"""
import time

import pytest


def test_ok_three(session_resource):
    time.sleep(0.4)
    assert "resource" in session_resource["name"]


def test_ok_four(session_resource):
    time.sleep(0.4)
    assert isinstance(session_resource["setup_at"], float)


@pytest.mark.skip(reason="演示 skipped 也在清理结束后定稿")
def test_skipped_case(session_resource):
    assert False
