"""速涨流动性闸门: 当日累计成交额的全市场排名 (A 股/港股/美股共用)。

目的: 避免小票/细价股靠几笔小单拉出 1 分钟 2% 的「伪异动」。判据不是拍一个固定
金额, 而是要求触发时该股当日累计成交额排在全市场前 N 名 —— 门槛随行情自动伸缩:
早盘/清淡日门槛自然低, 放量日/尾盘门槛自动抬高。

用成交额而不是成交量(股数): 成交量把细价股、拆细股排到前面, 不同价位的股本量纲
不可比; 资金关注度要看成交额。

实现上只在「信号时点」算一次排名: 成交额是全天累计值, 最后 1 分钟的拉升只会让它
平移几个名次, 与几分钟前的排名基本一致, 不需要回溯历史快照。
"""

from __future__ import annotations

from bisect import bisect_right
from collections.abc import Iterable


def cutoff_and_rank(amounts: Iterable[float], top_n: int) -> tuple[float, list[float]]:
    """返回 (Top N 门槛, 升序成交额序列)。

    - 全市场有效(>0)成交额不足 top_n 只时门槛为 0 (不过滤, 等价于样本太小不设闸门);
    - 门槛取第 top_n 名的成交额, 判定用 `amount >= cutoff`, 并列一并放行。
    """
    asc = sorted(float(a) for a in amounts if a and float(a) > 0)
    cutoff = asc[-top_n] if top_n > 0 and len(asc) >= top_n else 0.0
    return cutoff, asc


def rank_of(asc: list[float], amount: float) -> int:
    """amount 在升序成交额序列里的降序名次 (1=最大; 并列取最优名次)。"""
    if not asc:
        return 0
    return 1 + len(asc) - bisect_right(asc, float(amount))
