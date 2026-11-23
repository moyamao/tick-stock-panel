"""全市场成交额历史基准（近 N 个交易日的日均/中位/分位）。

用于看板「成交额」卡片回答「今天的量能处在什么水位」：
单看 1.56 万亿没有参照，与近一年日均对比后才有意义。

口径：
  - 基准只取 `end_date` 之前的分区，不含当日，避免用今天自己当自己的基准。
  - 每日成交额 = 当日所有标的 amount 之和（含全市场，含北交所）。
  - 盘中当日累计成交额是未完成的，按日内 U 型累积曲线折算成「全天等效额」后再比较，
    折算逻辑见 `app.services.intraday_curve`（线性折算会把早盘高估 2~4 倍）。

结果按 (end_date, days) 做进程内缓存：基准只依赖历史数据，
当日盘中成交额的变化不影响它，因此一天只需算一次。
"""
from __future__ import annotations

import logging
import threading
from datetime import date, datetime
from pathlib import Path

import polars as pl

from app.services import minute_baseline
from app.services.intraday_curve import curve_meta, estimate_full_day, trading_seq

logger = logging.getLogger(__name__)

_CACHE: dict[tuple[str, str, int], dict] = {}
_LOCK = threading.Lock()


def load_daily_turnover(data_dir: Path, end_date: date, days: int = 250) -> pl.DataFrame:
    """返回 end_date 之前最近 days 个交易日的全市场成交额。

    列为 date / total_amount，按日期升序。分区缺失的日子直接跳过。
    """
    root = data_dir / "kline_daily"
    if not root.exists():
        return pl.DataFrame(schema={"date": pl.Date, "total_amount": pl.Float64})

    cutoff = end_date.isoformat()
    # 分区名形如 date=2026-11-23，按字符串比较即可保证日期序
    parts = sorted(p for p in root.glob("date=*") if p.name[5:] < cutoff)[-days:]
    files: list[str] = []
    for p in parts:
        files.extend(str(f) for f in p.glob("*.parquet"))
    if not files:
        return pl.DataFrame(schema={"date": pl.Date, "total_amount": pl.Float64})

    # 旧分区混有 part-hist-N / part-merged-N 且含多余额外列（quote_ts），
    # 不能按固定 schema 直读，否则 SchemaError。
    return (
        pl.scan_parquet(files, hive_partitioning=True, extra_columns="ignore")
        .select(["date", "amount"])
        .group_by("date")
        .agg(pl.col("amount").sum().alias("total_amount"))
        .sort("date")
        .collect()
    )


def baseline_stats(data_dir: Path, end_date: date, days: int = 250) -> dict:
    """近 days 个交易日的成交额基准统计（不含 end_date 当日）。"""
    key = (str(data_dir), end_date.isoformat(), days)
    with _LOCK:
        cached = _CACHE.get(key)
    if cached is not None:
        return cached

    df = load_daily_turnover(data_dir, end_date, days)
    if df.is_empty():
        stats = {"days": 0, "avg": 0.0, "median": 0.0, "p25": 0.0, "p75": 0.0,
                 "start": None, "end": None}
    else:
        amt = df["total_amount"].fill_null(0)
        stats = {
            "days": df.height,
            "avg": float(amt.mean() or 0),
            "median": float(amt.median() or 0),
            "p25": float(amt.quantile(0.25) or 0),
            "p75": float(amt.quantile(0.75) or 0),
            "start": str(df["date"][0]),
            "end": str(df["date"][-1]),
            # 保留原始序列, 供分位计算
            "_series": amt.to_list(),
        }

    with _LOCK:
        _CACHE[key] = stats
    return stats


def compare(
    total_amount: float,
    stats: dict,
    *,
    now: datetime | None = None,
    elapsed_minutes: float | None = None,
) -> dict:
    """把当日成交额与基准比较。

    盘中（当日累计尚未完成）用日内 U 型累积曲线折算成「全天等效额」再比较。
    不能用「已过分钟 / 240」线性折算：A 股早盘 30 分钟就成交全天约 33%，
    线性外推在 10:00 会高估 167%，把缩量渲染成放量（详见 `intraday_curve`）。

    参数优先级：`now`（可精确到秒）> `elapsed_minutes`（旧接口，视为交易分钟序号）。
    早盘前几分钟折算因子过大，结果标 `pace_reliable=False` 且不给 `vs_avg_pct`。
    """
    avg = float(stats.get("avg") or 0)
    series: list[float] = stats.get("_series") or []
    meta = curve_meta()
    if avg <= 0 or total_amount <= 0:
        return {"vs_avg_pct": None, "percentile": None, "intraday": False,
                "paced_amount": None, "elapsed_minutes": None,
                "pace_share": None, "pace_reliable": False, "pace_reason": "no_data",
                **meta}

    n: float | None = None
    if now is not None:
        n = trading_seq(now)
    elif elapsed_minutes is not None:
        n = float(elapsed_minutes)

    # 只处理「盘中」：开盘后、收盘前。收盘后 n=240 不折算。
    intraday = bool(n is not None and 0 < n < 240)
    paced = total_amount
    pace = {"implied_total": total_amount, "share": 1.0, "factor": 1.0,
            "reliable": True, "reason": "closed"}
    if intraday:
        pace = estimate_full_day(total_amount, n)  # type: ignore[arg-type]
        paced = pace["implied_total"] if pace["reliable"] else total_amount

    reliable = bool(pace["reliable"])
    vs_pct = (paced / avg - 1) * 100 if reliable else None
    percentile = (
        sum(1 for v in series if v < paced) / len(series) * 100
        if series and reliable else None
    )
    return {
        "vs_avg_pct": vs_pct,
        "percentile": percentile,
        "intraday": intraday,
        "paced_amount": paced if (intraday and reliable) else None,
        "elapsed_minutes": n if intraday else None,
        "pace_share": pace["share"],
        "pace_reliable": reliable,
        "pace_reason": pace["reason"],
        **meta,
    }


def build_baseline(
    data_dir: Path,
    end_date: date,
    total_amount: float,
    *,
    days: int = 250,
    now: datetime | None = None,
    elapsed_minutes: float | None = None,
) -> dict:
    """对外统一入口：基准统计 + 当日对比 + 同期对比，去掉内部序列字段。"""
    stats = baseline_stats(data_dir, end_date, days)
    cmp = compare(total_amount, stats, now=now, elapsed_minutes=elapsed_minutes)
    out = {k: v for k, v in stats.items() if not k.startswith("_")}
    out.update(cmp)
    out["window_days"] = days

    # 同期对比：当日累计 vs 近一年「同一交易分钟」的累计额分布。
    # 不做外推，09:31 起即可用；收盘后退化为全天基准（交给 vs_avg_pct 表达）。
    n: float | None = None
    if now is not None:
        n = trading_seq(now)
    elif elapsed_minutes is not None:
        n = float(elapsed_minutes)
    try:
        same = minute_baseline.compare_same_minute(
            total_amount, n, minute_baseline.build(data_dir, end_date, days)
        )
    except Exception as e:  # noqa: BLE001
        logger.warning("同期成交额对比失败: %s", e)
        same = {"available": False, "reason": "error"}
    out["same_minute"] = same
    return out
