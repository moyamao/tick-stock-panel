"""盘中信号特征帧 — 当日已完成分钟 K → 数值特征序列(每根已完成 bar 一行)。

单一口径源: 监控评估(quote_service) / 分钟策略执行(引擎注入) / 分钟回测 / 回放验证
共用本模块构造特征, 保证四条路径对同一段分钟数据产出完全一致的特征值。

设计:
  - 会话对齐: 滚动窗口只在本时段(09:30-11:30 / 13:00-15:00)内回看,
    不跨午休、不跨日; 日累计类特征(vwap/当日高低)按交易日分组。
  - null 语义: 窗口不足、基准为零、缺昨收、开盘未满 30 分钟 → 特征为 null,
    任何条件对 null 判 false, 绝不把数据不足伪装成 0。
  - 纯函数: 不做 IO, 分钟帧由调用方传入(cutoff 过滤也由调用方决定)。
"""
from __future__ import annotations

from datetime import datetime

import polars as pl

from app.market_time import CN_TZ

# ── 特征白名单(供 custom_signals 校验与 /options 展示) ──────────
# 字段 → 中文标签。数值均为「每根已完成 bar 一个值」的序列。
INTRADAY_FEATURES: dict[str, str] = {
    "price": "现价",
    "vwap": "分时均价",
    "pct_vs_prev_close": "相对昨收涨跌幅",
    "pct_from_open": "相对开盘涨跌幅",
    "vol_ratio_1m_today": "1分钟放量比(今日基准)",
    "vol_ratio_3m_today": "3分钟放量比(今日基准)",
    "vol_ratio_5m_today": "5分钟放量比(今日基准)",
    "day_high_dist": "距当日最高价",
    "day_low_dist": "距当日最低价",
    "open_30m_high_dist": "距开盘30分钟最高价",
    "open_30m_low_dist": "距开盘30分钟最低价",
}

# 滚动窗口特征的窗口长度(字段名后缀 → bar 数), 以「分钟」为单位:
# 落盘周期非 1m 时(如 5m 降级回放)按 bar_minutes 折算成 bar 数。
_VOL_WINDOWS = {1: "vol_ratio_1m_today", 3: "vol_ratio_3m_today", 5: "vol_ratio_5m_today"}

# 开盘 30 分钟高低点的观察窗长度(分钟)。
_OPEN_WINDOW_MIN = 30.0

_REQUIRED_COLS = ("symbol", "datetime", "close", "volume", "amount")
_DAY_KEY = ["symbol", "date"]
# 滚动窗口的分组键。除「交易日 + 上午/下午」外还多一层 _seg: 1m 帧里的 09:30
# 是集合竞价撮合根(单一价、非连续竞价), 单独成组后它既不进别人的回看窗口,
# 自己的 vol_ratio 也自然为 null —— 否则 09:31 的「1 分钟放量比」会变成
# 「首分钟量 / 竞价量」, 名字和语义对不上。5m 等粗周期帧没有 09:30 根,
# _seg 恒等于 session, 行为与改动前逐字节一致。
_ROLL_KEY = ["symbol", "date", "_seg"]

# 1 分钟帧里集合竞价根的落盘时刻。QDC 导出为独立一根, 新浪兜底源没有。
_AUCTION_HHMM = "09:30"

# 周期标识 → bar 周期(分钟), 供调用方把 context.bar_freq 直接换算后传入。
_FREQ_MINUTES = {"1m": 1.0, "5m": 5.0, "15m": 15.0, "30m": 30.0, "60m": 60.0}


def freq_to_minutes(freq: str | None) -> float:
    """周期标识 → bar 周期(分钟); 未知/空值按 1m 处理(存量路径行为不变)。"""
    return _FREQ_MINUTES.get(str(freq or ""), 1.0)


def _naive(dt: datetime) -> datetime | None:
    """统一为北京墙钟 naive(与分钟存储契约一致)。"""
    if not isinstance(dt, datetime):
        return None
    if dt.tzinfo is not None:
        return dt.astimezone(CN_TZ).replace(tzinfo=None)
    return dt


def build_feature_frame(
    minute_df: pl.DataFrame,
    *,
    prev_close: dict[str, float] | None = None,
    cutoff: datetime | None = None,
    bar_minutes: float = 1.0,
) -> pl.DataFrame:
    """把分钟 K 帧编译为特征帧。

    参数:
      minute_df: 列含 symbol/datetime/open/high/low/close/volume/amount(后四列必需,
                 OHLC 缺失时相关特征降级为 null)。可包含多个交易日, 特征按日分组。
      prev_close: 映射 symbol → 昨收(已复权口径需与分钟价一致); 缺失标的的
                 pct_vs_prev_close 为 null。
      cutoff: 只使用严格早于 cutoff 的 bar(盘中传入当前分钟; 回放/回测传 None)。
      bar_minutes: 帧内 bar 的周期(分钟)。默认 1.0 即 1 分钟档; 5m 降级回放传 5.0 —
                 所有「按分钟定义」的窗口(放量比 / 开盘 30 分钟高低点)按此折算成
                 bar 数, 否则 5m 帧会退化成"5 分钟放量比"且 open_30m 恒为 null
                 (上午 5m 只有 24 根, 取不到第 30 根)。
                 注意: 放量比在粗周期上无法还原细周期口径 —— 5m 帧的
                 vol_ratio_1m_today 实质是"5m 放量比", 结果需按此解读。

    返回: symbol/datetime + INTRADAY_FEATURES 全部特征列(Float64, 可 null)。
    """
    empty = pl.DataFrame(
        schema={"symbol": pl.Utf8, "datetime": pl.Datetime, "date": pl.Date}
        | {name: pl.Float64 for name in INTRADAY_FEATURES}
    )
    if minute_df is None or minute_df.is_empty() or not set(_REQUIRED_COLS).issubset(minute_df.columns):
        return empty

    df = minute_df
    # bar 周期换算: 以分钟定义的窗口 → 帧内 bar 数(至少 1 根)。1m 时结果与原实现一致。
    try:
        bar_min = float(bar_minutes) if bar_minutes else 1.0
    except (TypeError, ValueError):
        bar_min = 1.0
    if bar_min <= 0:
        bar_min = 1.0
    # (name, bar 数) 列表而非 dict —— 粗周期下多个分钟窗口会折算成同一 bar 数
    # (5m 时 1/3/5 分钟窗口都是 1 根), 用 dict 会互相覆盖丢列。
    vol_windows = [
        (name, max(1, int(round(n / bar_min)))) for n, name in _VOL_WINDOWS.items()
    ]
    open_idx = max(0, int(round(_OPEN_WINDOW_MIN / bar_min)) - 1)
    if "symbol" in df.columns:
        df = df.with_columns(pl.col("symbol").cast(pl.Utf8))
    dt_expr = pl.col("datetime")
    if df.schema["datetime"].time_zone is not None:
        dt_expr = dt_expr.dt.convert_time_zone(CN_TZ.key).dt.replace_time_zone(None)
    df = df.with_columns(dt_expr.alias("datetime"))
    if cutoff is not None:
        cut = _naive(cutoff)
        if cut is not None:
            df = df.filter(pl.col("datetime") < cut)
    df = df.drop_nulls("datetime").sort(["symbol", "datetime"])
    if df.is_empty():
        return empty

    df = df.with_columns(
        pl.col("datetime").dt.date().alias("date"),
        # 会话归属: 13:00 及以后为午后续时段, 滚动窗口不与上午合并
        pl.when(pl.col("datetime").dt.hour() >= 13).then(1).otherwise(0).alias("session"),
        (pl.col("datetime").dt.strftime("%H:%M") == _AUCTION_HHMM).alias("_auction"),
    )
    # _seg: 上午连续竞价=0 / 下午连续竞价=2 / 竞价根=1(上午) 或 3(下午, 实际不会出现)。
    # 竞价根组内只有它自己一根, 于是 rolling 的 shift 在它身上取不到历史、
    # 在 09:31 身上也取不到它 —— 两条都正好是想要的行为。
    df = df.with_columns(
        (pl.col("session") * 2 + pl.col("_auction").cast(pl.Int8)).alias("_seg")
    )
    df = df.with_columns(pl.int_range(pl.len()).over(_ROLL_KEY).alias("session_idx"))

    cols = {"price": pl.col("close").cast(pl.Float64)}

    # ── 日累计特征(跨上午/下午累计) ──
    if {"volume", "amount"}.issubset(df.columns):
        cum_vol = pl.col("volume").cast(pl.Float64).cum_sum().over(_DAY_KEY)
        cum_amt = pl.col("amount").cast(pl.Float64).cum_sum().over(_DAY_KEY)
        cols["vwap"] = pl.when(cum_vol > 0).then(cum_amt / (cum_vol * 100.0))
    else:
        cols["vwap"] = pl.lit(None, dtype=pl.Float64)

    if prev_close:
        pc = pl.DataFrame(
            {"symbol": list(prev_close.keys()), "_prev_close": [float(v) for v in prev_close.values()]}
        )
        df = df.join(pc, on="symbol", how="left")
        cols["pct_vs_prev_close"] = pl.when(
            pl.col("_prev_close").is_not_null() & (pl.col("_prev_close") > 0)
        ).then(pl.col("close") / pl.col("_prev_close") - 1.0)
    else:
        cols["pct_vs_prev_close"] = pl.lit(None, dtype=pl.Float64)

    if "open" in df.columns:
        day_open = pl.col("open").cast(pl.Float64).first().over(_DAY_KEY)
        cols["pct_from_open"] = pl.when(day_open > 0).then(pl.col("close") / day_open - 1.0)
    else:
        cols["pct_from_open"] = pl.lit(None, dtype=pl.Float64)

    if "high" in df.columns:
        day_high = pl.col("high").cast(pl.Float64).cum_max().over(_DAY_KEY)
        cols["day_high_dist"] = pl.when(day_high > 0).then(pl.col("close") / day_high - 1.0)
    else:
        cols["day_high_dist"] = pl.lit(None, dtype=pl.Float64)

    if "low" in df.columns:
        day_low = pl.col("low").cast(pl.Float64).cum_min().over(_DAY_KEY)
        cols["day_low_dist"] = pl.when(day_low > 0).then(pl.col("close") / day_low - 1.0)
    else:
        cols["day_low_dist"] = pl.lit(None, dtype=pl.Float64)

    # ── 滚动放量比(今日基准): 当前 N 根 bar 量和 / 此前 N 根 bar 量和 ──
    # 滚动窗口按(symbol, date, _seg)分组 → 不跨午休、不跨日、不把竞价根算进
    # 连续竞价的回看序列; 窗口不满自然为 null。
    if "volume" in df.columns:
        vol = pl.col("volume").cast(pl.Float64)
        for name, n in vol_windows:
            win = vol.rolling_sum(n).over(_ROLL_KEY)
            prev_win = win.shift(n).over(_ROLL_KEY)
            cols[name] = pl.when(prev_win > 0).then(win / prev_win)
    else:
        for name in _VOL_WINDOWS.values():
            cols[name] = pl.lit(None, dtype=pl.Float64)

    # ── 开盘 30 分钟高低点: 上午时段第 N 根 bar 的累计高/低, 全日广播 ──
    # N = 30 分钟 / bar 周期 → 索引 N-1, 落在「10:00 那一根」上。
    # 1m 有竞价根时 session_idx 在 _seg 组内重排(竞价根单独成组), 09:31 仍是 idx0,
    # 所以 idx29 依然是 10:00; 无竞价根的 240 口径与 5m 口径同样落在 10:00。
    # 累计高/低用 _DAY_KEY(含竞价根) —— 10:00 前的最高成交价本就包含竞价价。
    if "high" in df.columns:
        marker_h = (
            pl.when((pl.col("session") == 0) & (pl.col("session_idx") == open_idx))
            .then(pl.col("high").cast(pl.Float64).cum_max().over(_DAY_KEY))
            .otherwise(None)
            .forward_fill()
            .over(_DAY_KEY)
        )
        cols["open_30m_high_dist"] = pl.when(marker_h > 0).then(pl.col("close") / marker_h - 1.0)
    else:
        cols["open_30m_high_dist"] = pl.lit(None, dtype=pl.Float64)

    if "low" in df.columns:
        marker_l = (
            pl.when((pl.col("session") == 0) & (pl.col("session_idx") == open_idx))
            .then(pl.col("low").cast(pl.Float64).cum_min().over(_DAY_KEY))
            .otherwise(None)
            .forward_fill()
            .over(_DAY_KEY)
        )
        cols["open_30m_low_dist"] = pl.when(marker_l > 0).then(pl.col("close") / marker_l - 1.0)
    else:
        cols["open_30m_low_dist"] = pl.lit(None, dtype=pl.Float64)

    return df.with_columns([expr.cast(pl.Float64).alias(name) for name, expr in cols.items()]).select(
        ["symbol", "date", "datetime", *INTRADAY_FEATURES.keys()]
    )
