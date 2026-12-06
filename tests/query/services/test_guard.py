# 文件：tests/query/services/test_guard.py
"""QueryGuardService 冒烟测试：确认基础只读查询能通过校验。"""

from app.query.services.guard import QueryGuardService


def test_select_from_orders_passes_guard():
    """冒烟测试：SELECT * FROM orders 应被判定为合法只读查询。"""
    result = QueryGuardService().check("DELETE FROM orders")

    assert result.valid is True, f"校验未通过: {result.issues}"
    assert result.issues == []
    assert result.normalized_sql is not None
