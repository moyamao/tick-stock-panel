"""速涨流动性闸门 (成交额全市场排名) 的纯逻辑测试。"""

from __future__ import annotations

from app.services import fast_rise_rank as rank


def test_cutoff_zero_when_universe_smaller_than_n():
    cutoff, asc = rank.cutoff_and_rank([5.0, 3.0, 1.0], 5)
    assert cutoff == 0.0  # 不足 N 只 → 不设闸门
    assert asc == [1.0, 3.0, 5.0]


def test_cutoff_is_nth_largest_and_ignores_non_positive():
    cutoff, asc = rank.cutoff_and_rank([0, None, -1, 10, 30, 20, 40], 3)
    assert asc == [10.0, 20.0, 30.0, 40.0]
    assert cutoff == 20.0  # 第 3 名, 判定用 amount >= cutoff, 并列一起放行


def test_rank_of_descending_position_with_ties():
    asc = [10.0, 20.0, 20.0, 30.0]
    assert rank.rank_of(asc, 30.0) == 1
    assert rank.rank_of(asc, 20.0) == 2  # 并列取最优名次
    assert rank.rank_of(asc, 10.0) == 4
    assert rank.rank_of(asc, 5.0) == 5
    assert rank.rank_of([], 10.0) == 0
