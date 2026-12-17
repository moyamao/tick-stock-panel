"""历史股本解析。

股本按**变动日**生效。历史缺失时才回退到 instruments 的最新流通股本。
"""
from __future__ import annotations

from datetime import date
from pathlib import Path

import polars as pl


def load_share_history(data_dir: Path) -> pl.DataFrame:
    """读取本地财务股本表；未同步或损坏时返回空表。"""
    path = data_dir / "financials" / "shares" / "part.parquet"
    if not path.exists():
        return pl.DataFrame()
    try:
        shares = pl.read_parquet(path, glob=False)
        if not {"symbol", "period_end", "float_shares"} <= set(shares.columns):
            return pl.DataFrame()
        return shares
    except Exception:
        return pl.DataFrame()


def apply_historical_float_shares(
    rows: pl.DataFrame,
    shares: pl.DataFrame | None,
    *,
    today: date,
) -> pl.DataFrame:
    """为行情行解析有效流通股本。

    使用「变动日不晚于交易日」的最新一条股本记录；没有任何历史记录时才用
    `rows.float_shares`（instruments 快照）。

    为什么当天行也走历史表（2026-11 修改）:
        原来对 `date == today` 特判用 `rows.float_shares`, 理由是「当日实时行情
        配 instruments 刚拉的最新股本」。但 instruments 由日更管道在**早间**抓取,
        而东财 F10 的股本变动常在盘中/盘后才更新 —— 于是「送转股上市 / 首发限售
        解禁 / 定增上市」当天的换手率会按**变更前**的股本算, 偏大几倍, 且写进
        parquet 后永久留存。实测 2026-11-20 当天有 31 只受影响(10 只偏差>20%)。
        股本表按变动日打点、每天收盘后同步, 比单次快照可靠, 因此统一走历史表。
    """
    required = {"symbol", "date", "float_shares"}
    if (
        rows.is_empty()
        or not required <= set(rows.columns)
        or shares is None
        or shares.is_empty()
        or not {"symbol", "period_end", "float_shares"} <= set(shares.columns)
    ):
        return rows

    def as_date_expr(column: str) -> pl.Expr:
        dtype = shares.schema[column]
        if dtype == pl.Utf8:
            return pl.col(column).str.to_date(strict=False)
        return pl.col(column).cast(pl.Date, strict=False)

    # 严格按公告日生效 (CONTRIBUTING §3.4): 缺失 announce_date 不可回退到 period_end,
    # 否则年报 12-31 会在次年 3-4 月公告前提前生效造成未来函数。
    if "announce_date" not in shares.columns:
        return rows
    available_date = as_date_expr("announce_date")

    history = (
        shares
        .select(
            pl.col("symbol").cast(pl.Utf8),
            available_date.alias("_share_available_date"),
            pl.col("period_end").cast(pl.Utf8).alias("_share_period_end"),
            pl.col("float_shares").cast(pl.Float64, strict=False).alias("_historical_float_shares"),
        )
        .filter(
            pl.col("symbol").is_not_null()
            & pl.col("_share_available_date").is_not_null()
            & (pl.col("_historical_float_shares") > 0)
        )
        .sort(["symbol", "_share_available_date", "_share_period_end"])
        .unique(subset=["symbol", "_share_available_date"], keep="last")
        .sort(["symbol", "_share_available_date"])
    )
    if history.is_empty():
        return rows

    resolved = (
        rows
        .with_row_index("_share_row_order")
        .with_columns(
            pl.col("symbol").cast(pl.Utf8),
            pl.col("date").cast(pl.Date, strict=False).alias("_share_trade_date"),
        )
        .sort(["symbol", "_share_trade_date"])
        .join_asof(
            history,
            left_on="_share_trade_date",
            right_on="_share_available_date",
            by="symbol",
            strategy="backward",
            check_sortedness=False,
        )
        .with_columns(
            pl.coalesce("_historical_float_shares", "float_shares").alias("float_shares")
        )
        .sort("_share_row_order")
    )
    return resolved.drop(
        "_share_row_order",
        "_share_trade_date",
        "_share_available_date",
        "_share_period_end",
        "_historical_float_shares",
    )
