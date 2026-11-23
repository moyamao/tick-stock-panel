"""盘中成交额折算 —— 用日内 U 型累积曲线把「未完成的当日成交额」还原成全天等效额。

## 为什么不能用线性折算

A 股日内成交量是 U 型：09:31-10:00 这 30 分钟（占 240 分钟的 12.5%）就成交了全天的
约 33%，而 14:58-14:59 几乎没有连续成交。若按「已过分钟 / 240」线性外推：

| 时刻 | 线性折算 | 实际 | 线性高估 |
|---|---|---|---|
| 09:40 | 4.2% | 17.5% | +316% |
| 10:00 | 12.5% | 33.3% | +167% |
| 10:30 | 25.0% | 47.6% | +90% |
| 14:30 | 100%+ | 87.7% | ~0 |

留出法实测（120 日窗口、28,680 个「日×分钟」样本）：

    线性折算   中位绝对误差 28.9%   P90 192%
    U 型曲线   中位绝对误差  2.2%   P90 7.7%   平均偏差 -0.04%

也就是说线性折算在早盘会把成交额放大 2~4 倍，把「缩量」渲染成「巨量」，
比不折算更误导。真实案例（2026-11-20，实际全天 1.4311 万亿）：

| 查询时刻 | 当日累计 | 线性折算 | 曲线折算 |
|---|---|---|---|
| 09:40 | 0.2342 万亿 | 5.6207 万亿（**+293%**） | 1.3577 万亿（-5.1%） |
| 10:00 | 0.4396 万亿 | 3.5172 万亿（**+146%**） | 1.3199 万亿（-7.8%） |
| 10:30 | 0.6242 万亿 | 2.4968 万亿（+74.5%） | 1.3119 万亿（-8.3%） |
| 14:00 | 1.0775 万亿 | 1.4367 万亿（+0.4%） | 1.3255 万亿（-7.4%） |

同样是 10:00 的 0.4396 万亿：线性会判成「历史极值放量、100% 分位」，
曲线判成「缩量、约 5% 分位」——结论完全相反。

## 曲线从哪来

`_intraday_curve_data.py`（由 `tools/rebuild_intraday_curve.py` 生成）存 241 个
累积占比点，索引为交易分钟序号 n（09:30 竞价=0，09:31..11:30=1..120，
13:01..15:00=121..240，午休不占序号）。

该曲线会随市场结构漂移（早盘 30 分钟占比 2016 年 21.7% → 2026 年 33.5%），
所以只取近 120 日构建，建议每半年重算。

## 已知限制

- 只修正「时间进度」，不修正「数据是否已到位」。若上游成交额快照本身滞后，
  折算结果仍然偏低。
- 曲线是「平均形状」，缩量日的早盘占比通常略低于均值，此时会**低估约 5~8%**
  （如上表 2026-11-20 全天稳定在 -7% 附近）。方向偏保守，不会误报放量。
- 早盘前几分钟折算因子很大（09:31 为 25x），任何小误差都会被放大，
  因此 n < 3 直接拒绝估算。
- 收盘集合竞价（15:00 那根，占 1.16%）在 14:57 之后才落袋，14:57~15:00 期间
  折算值会低估约 1%。
"""
from __future__ import annotations

from datetime import datetime, time as dt_time

from app.services._intraday_curve_data import BUILT_FROM, BUILT_TO, CUM_SHARE, N_DAYS

# 早于这个序号不给估算：09:31 折算因子 25x、09:32 约 16x，噪声会被放大到无意义
MIN_SEQ = 3
# 今日已成交额占全天比例低于此值时不折算（对应约 09:32 前）
MIN_SHARE = 0.03

_MORNING_START = dt_time(9, 30)
_MORNING_END = dt_time(11, 30)
_AFTERNOON_START = dt_time(13, 0)
_AFTERNOON_END = dt_time(15, 0)


def trading_seq(dt: datetime) -> float:
    """给定北京时间，返回「已完成的交易分钟序号」连续值（0 ~ 240）。

    与 `market_time.trading_minutes_elapsed_from_dt` 同口径，额外保留秒级小数，
    使盘中折算随时间平滑推进。非交易时段按最近边界处理：
    开盘前 = 0，午休 = 120，收盘后 = 240。
    """
    if dt.weekday() >= 5:
        return 240.0
    t = dt.time()
    if t < _MORNING_START:
        return 0.0
    if t < _MORNING_END:
        return (dt.hour * 60 + dt.minute - 570) + dt.second / 60.0
    if t < _AFTERNOON_START:
        return 120.0
    if t < _AFTERNOON_END:
        return 120.0 + (dt.hour * 60 + dt.minute - 780) + dt.second / 60.0
    return 240.0


def cum_share(n: float) -> float:
    """交易分钟序号 n 对应的历史累计成交额占比（0~1），线性插值。"""
    if n <= 0:
        return CUM_SHARE[0]
    if n >= 240:
        return 1.0
    lo = int(n)
    frac = n - lo
    if frac <= 0:
        return CUM_SHARE[lo]
    return CUM_SHARE[lo] + (CUM_SHARE[lo + 1] - CUM_SHARE[lo]) * frac


def estimate_full_day(cum_amount: float, n: float) -> dict:
    """用当前累计成交额与曲线占比，估算全天成交额。

    Returns:
        {"implied_total", "share", "factor", "reliable", "reason"}
        - implied_total: 全天等效成交额（None 表示不估算）
        - share: 当前时刻历史累计占比
        - factor: 折算倍数 1/share
        - reliable: 早盘前几分钟因子过大，标 False
    """
    share = cum_share(n)
    if cum_amount <= 0 or share <= 0:
        return {"implied_total": None, "share": share, "factor": None,
                "reliable": False, "reason": "no_data"}
    if n < MIN_SEQ:
        return {"implied_total": None, "share": share, "factor": 1 / share,
                "reliable": False, "reason": "too_early"}
    if share < MIN_SHARE:
        return {"implied_total": None, "share": share, "factor": 1 / share,
                "reliable": False, "reason": "low_share"}
    return {"implied_total": cum_amount / share, "share": share,
            "factor": 1 / share, "reliable": True, "reason": "ok"}


def curve_meta() -> dict:
    """曲线出处，供接口/前端展示口径。"""
    return {"window_start": BUILT_FROM, "window_end": BUILT_TO, "n_days": N_DAYS}


if __name__ == "__main__":  # pragma: no cover - 人工自检
    print(f"曲线 {BUILT_FROM} ~ {BUILT_TO}（{N_DAYS} 日）")
    print(f"点数 {len(CUM_SHARE)}")
    for n in (0, 1, 3, 15, 30, 60, 120, 180, 240):
        t = 570 + n if n <= 120 else 780 + (n - 120)
        print(f"  n={n:3d} ({t//60:02d}:{t%60:02d})  累计 {cum_share(n)*100:6.2f}%  "
              f"因子 {1/cum_share(n):7.3f}x")
    print("\n示例：10:00 时当日累计 5000 亿")
    print("  线性折算 ->", f"{5000/ (30/240):.0f} 亿")
    print("  曲线折算 ->", f"{estimate_full_day(5000e8, 30)['implied_total']/1e8:.0f} 亿")
