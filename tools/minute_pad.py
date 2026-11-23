"""分钟线补齐到标准时间轴（1m=240 根 / 5m=48 根 / 15m=16 根 …）。

为什么需要
----------
两个数据源对"零成交分钟"的处理方式不同：

    东财 em_minute_sync   每天固定输出满根数，没有成交的分钟输出空 bar（量额=0）
    新浪 sina_minute_sync 只输出有成交的分钟，零成交的分钟直接省略

结果是新浪抓回来的数据每只票根数都不一样（238、239、235…），
而且缺失位置是随机的（13:42、11:28 都可能是零成交）。这会让任何
"按根数 / 按索引 / reshape"的代码错位，也让两个来源的数据
无法放在同一张表里比较。

标准时间轴
----------
A 股连续竞价 09:30-11:30、13:00-15:00，K 线用区间**结束**时间戳，
首根 = 开盘时刻 + scale 分钟：

    scale=1   09:31 ... 11:30   +   13:01 ... 15:00   = 240 根
    scale=5   09:35 ... 11:30   +   13:05 ... 15:00   =  48 根
    scale=15  09:45 ... 11:30   +   13:15 ... 15:00   =  16 根
    scale=30  10:00 ... 11:30   +   13:30 ... 15:00   =   8 根
    scale=60  10:30 ... 11:30   +   14:00 ... 15:00   =   4 根

14:57-15:00 为收盘集合竞价，其中 14:58 / 14:59 通常零成交，
15:00 一根承载集合竞价成交。

填充规则
--------
缺失的 bar 一律：O=H=L=C=前一根收盘价，volume=0，amount=0。

因为是零量 bar，对成交额 / 成交量 / VWAP / 5 分钟聚合全部无损；
价格沿用前收，不会制造虚假涨跌。停牌股票会被补成整段零量横盘，
与东财口径一致（东财对停牌股同样给满根数零量 bar）。
"""
from __future__ import annotations

import datetime as dt

import polars as pl

EXPECT_BARS = 240          # 1 分钟口径, 保留给老调用方
_OPEN = (dt.time(9, 30), dt.time(13, 0))    # 两段连续竞价的**开始**时刻
_CLOSE = (dt.time(11, 30), dt.time(15, 0))
_GRID = {1: 240, 5: 48, 15: 16, 30: 8, 60: 4}


def expect_bars(scale: int = 1) -> int:
    """该粒度一天的满根数。"""
    if scale in _GRID:
        return _GRID[scale]
    # 非标准粒度按交易分钟数算 (1m 全天 240 分钟)
    return 240 // scale


def axis_of(day: dt.date, scale: int = 1) -> list[dt.datetime]:
    """一天的满根标准时间戳（1m=240 / 5m=48 / …）。"""
    step = dt.timedelta(minutes=scale)
    out: list[dt.datetime] = []
    for op, cl in zip(_OPEN, _CLOSE):
        cur = dt.datetime.combine(day, op) + step
        stop = dt.datetime.combine(day, cl)
        while cur <= stop:
            out.append(cur)
            cur += step
    return out


def pad(df: pl.DataFrame, scale: int = 1) -> pl.DataFrame:
    """把分钟数据补齐到 expect_bars(scale) 根/只（按交易日分组）。"""
    if df.height == 0:
        return df

    has_date = "date" in df.columns
    work = df.with_columns(pl.col("datetime").dt.date().alias("_d"))
    days = work["_d"].unique().sort().to_list()

    parts: list[pl.DataFrame] = []
    for day in days:
        sub = work.filter(pl.col("_d") == day).drop("_d")
        syms = sub["symbol"].unique().sort()

        full = (
            pl.DataFrame({"symbol": syms})
            .join(pl.DataFrame({"datetime": axis_of(day, scale)}), how="cross")
            .with_columns(pl.col("symbol").cast(sub["symbol"].dtype))
        )
        merged = (
            full.join(
                sub.select(["symbol", "datetime", "open", "high", "low", "close", "volume", "amount"]),
                on=["symbol", "datetime"],
                how="left",
            )
            .sort(["symbol", "datetime"])
        )

        prev_close = pl.col("close").forward_fill().backward_fill().over("symbol")
        merged = merged.with_columns([
            prev_close.alias("_c"),
            pl.col("volume").is_null().alias("_fillable"),
        ]).with_columns([
            pl.when(pl.col("close").is_null()).then(pl.col("_c")).otherwise(pl.col("close")).alias("close"),
            pl.when(pl.col("open").is_null()).then(pl.col("_c")).otherwise(pl.col("open")).alias("open"),
            pl.when(pl.col("high").is_null()).then(pl.col("_c")).otherwise(pl.col("high")).alias("high"),
            pl.when(pl.col("low").is_null()).then(pl.col("_c")).otherwise(pl.col("low")).alias("low"),
            pl.col("volume").fill_null(0.0),
            pl.col("amount").fill_null(0.0),
        ]).drop(["_c", "_fillable"])

        if has_date:
            merged = merged.with_columns(pl.lit(day).cast(pl.Date).alias("date"))
        parts.append(merged)

    out = pl.concat(parts, how="vertical_relaxed")
    keep = [c for c in df.columns if c in out.columns]
    return out.select(keep).sort(["symbol", "datetime"])


def count_missing(df: pl.DataFrame, scale: int = 1) -> dict[int, int]:
    """返回 {缺失根数: 股票数}。"""
    if df.height == 0:
        return {}
    per = df.group_by("symbol").len()["len"]
    full = expect_bars(scale)
    out: dict[int, int] = {}
    for n in per.to_list():
        miss = full - n
        if miss > 0:
            out[miss] = out.get(miss, 0) + 1
    return out
