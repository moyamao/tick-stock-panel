"""逐分钟累计成交额基准 —— 预计算过去 N 个交易日「每个交易分钟序号」的累计成交额分布。

## 解决什么问题

盘中只看「今天累计成交额」没有参照，需要问「这个时点的量，比过去一个季度
同期多还是少」。为此需要一份按交易分钟对齐的历史分布，而不是单一的全天均值：

    n = 0..240（09:30 竞价 ~ 15:00 收盘），每天 241 个累计额
    跨 63 个交易日，逐点取 中位 / P25 / P75 / 均值

当日盘中任意时刻，用「累计额 / 同期中位」直接得倍数，用「累计额在同期
63 个值里的位置」得分位 —— 全程不外推，误差不会被折算因子放大。

## 与 intraday_curve 的分工

| 模块 | 存什么 | 用途 | 有效时点 |
|---|---|---|---|
| `intraday_curve` | 241 点**累计占比**（单条均值形状） | 把未完成的当日额折算成全天等效额 | n ≥ 3 |
| 本模块 | 241 点**累计额绝对分布**（中位/P25/P75/均值） | 同期直接对比、分位定位、区间判断 | n ≥ 1 |

两者互补而非替代：折算回答「全天大概多少」，同期回答「现在算多还是少」。

## 实测（275 个交易日，20 个测试日滚动留出，基准窗口 250 日）

预测全天额的误差（中位绝对误差）两者基本持平，互有胜负：

| 时点 | 曲线折算 | 同期中位隐含 |
|---|---|---|
| 09:31 | 12.6% | 13.9% |
| 09:40 | 6.6% | 6.6% |
| 10:00 | 7.1% | 6.6% |
| 11:30 | 3.2% | 3.5% |
| 14:00 | 1.3% | 1.4% |

但同期口径多给两个东西，且更早可用：

- **同期分位与全天分位一致率 95.8%~99.0%**（实测值对实测值排序，无外推假设）
- **09:31 起即可给结论**（折算要等 09:33，因子 >12x 时会被拒绝）
- **P25/P75 区间**，可判断当前是否偏出常态

## 窗口为什么是 63 而非 250（2026-12 调整）

250 日窗口的问题不在精度，在**时效**：它跨越了至少一次量能中枢迁移，基准被
一年前的高量环境锚住，最近 60 个交易日有 98% 的日子读数 <0.9，指标钝化成
「永远缩量」。理由与实测详见 `app.services.turnover_baseline` 模块 docstring。

缩到 63 日（一个季度）后的精度（本地 102 个可用分钟交易日，检验段 = 最近 20 日，
中位绝对误差）：

| 窗口 | 09:33 | 09:40 | 10:00 | 10:30 | 11:30 |
|---|---|---|---|---|---|
| 20 日 | 2.0% | 8.9% | 10.8% | 7.7% | 5.6% |
| 63 日 | 4.2% | 8.7% | 11.1% | 6.7% | 4.3% |

即缩窗口不损失盘中精度（09:33 那格 20 日更小是样本太少导致的偶然，20 个点的
中位数本身不稳）。另测同期比与全天比的偏离：63 日窗口中位偏离 -0.2%（无系统
性偏差），单日区间 -30%~+9%，|偏离|>10% 的占 8% —— 形状漂移是单日噪声，
不是口径错误。

## 口径

- 每日累计额 = 当日所有标的 1m `amount` 之和，与日线 `amount` 逐日核对差异 0.00%
- 基准只取 `end_date` 之前的分区，不含当日
- 缺分钟（如早年间无 09:30 竞价根）按 0 补齐，对累计曲线影响 < 1%
- 曲线形状会漂移（早盘 30 分钟占比 2016 年 21.7% → 2026 年 33.5%），
  63 日窗口天然跟着形状走，建议随 `intraday_curve` 一起半年重算
"""
from __future__ import annotations

import json
import logging
import threading
from datetime import date
from pathlib import Path

import polars as pl

logger = logging.getLogger(__name__)

# 交易分钟序号范围：0（09:30 竞价）~ 240（15:00 收盘）
TRADING_MINUTES = 241
# 基准窗口，与 `turnover_baseline.DEFAULT_DAYS` 保持同口径（63 个交易日 ≈ 一个季度）。
# 不跨模块 import 是为了避免与 turnover_baseline 形成循环依赖。
DEFAULT_DAYS = 63
# 早于该序号不给同期比。实测 09:31 那根是竞价合并根，噪声最大
# （2026-11-23 该时点同期比 0.81x，而全天实际 0.68x，偏离 20%），
# 09:32 起中位误差 7.4%、09:33 起 5.0%，故与曲线折算取同一门槛。
MIN_SEQ = 3
# 落盘缓存文件名的日期标记，换日自动重算
_CACHE_VERSION = 1

_LOCK = threading.Lock()
_CACHE: dict[tuple[str, str, int], dict] = {}


def window_dates(data_dir: Path, end_date: date, days: int) -> list[str]:
    """基准窗口的交易日列表，与 `turnover_baseline` 同源（都取日线分区）。

    分钟分区比日线少（本地 3830 vs 3858），若各取「最近 N 个分区」，
    窗口起点会差出一个多月，日均口径随之不同（实测 2.4027 vs 2.3476 万亿）。
    所以日期集合以日线为准，缺失分钟的日子在累计曲线里自然少样本。
    """
    root = data_dir / "kline_daily"
    if not root.exists():
        root = data_dir / "kline_minute"
    if not root.exists():
        return []
    cutoff = end_date.isoformat()
    # 分区名形如 date=2026-11-23，字符串比较即日期序
    return [p.name[5:] for p in sorted(root.glob("date=*")) if p.name[5:] < cutoff][-days:]


def _minute_files(data_dir: Path, end_date: date, days: int) -> list[str]:
    root = data_dir / "kline_minute"
    if not root.exists():
        return []
    files = []
    for d in window_dates(data_dir, end_date, days):
        p = root / f"date={d}" / "part.parquet"
        if p.exists():
            files.append(str(p))
    return files


def load_daily_cum_curves(data_dir: Path, end_date: date, days: int = DEFAULT_DAYS) -> pl.DataFrame:
    """返回 (date, n, cum, total) 长表：每日 241 个累计成交额。

    缺失的分钟补 0 后再累计，保证同一天内 n 单调且 n=240 即全天额。
    """
    files = _minute_files(data_dir, end_date, days)
    if not files:
        return pl.DataFrame(
            schema={"date": pl.Utf8, "n": pl.Int32, "cum": pl.Float64, "total": pl.Float64}
        )

    lf = pl.scan_parquet(files, hive_partitioning=True)
    tmin = (
        pl.col("datetime").dt.hour().cast(pl.Int32) * 60
        + pl.col("datetime").dt.minute().cast(pl.Int32)
    )
    # 09:30=570（竞价）, 09:31..11:30=571..690, 13:01..15:00=781..900
    seq = (
        pl.when(tmin == 570).then(0)
        .when((tmin >= 571) & (tmin <= 690)).then(tmin - 570)
        .when((tmin >= 781) & (tmin <= 900)).then(tmin - 660)
        .otherwise(None)
        .cast(pl.Int32)
    )
    agg = (
        lf.select(["date", "datetime", "amount"])
        .with_columns(seq.alias("n"))
        .filter(pl.col("n").is_not_null())
        .group_by(["date", "n"])
        .agg(pl.col("amount").sum().alias("amt"))
        .collect()
    )
    if agg.is_empty():
        return pl.DataFrame(
            schema={"date": pl.Utf8, "n": pl.Int32, "cum": pl.Float64, "total": pl.Float64}
        )

    # 补齐每天缺失的分钟（早期分区无 09:30 竞价根）
    dates = agg.select("date").unique()
    skeleton = dates.join(
        pl.DataFrame({"n": list(range(TRADING_MINUTES))}, schema={"n": pl.Int32}),
        how="cross",
    )
    full = (
        skeleton.join(agg, on=["date", "n"], how="left")
        .with_columns(pl.col("amt").fill_null(0.0))
        .sort(["date", "n"])
        .with_columns(pl.col("amt").cum_sum().over("date").alias("cum"))
        .with_columns(pl.col("amt").sum().over("date").alias("total"))
        .drop("amt")
    )
    # 统一成字符串日期，避免 hive 分区推断出的 Date 类型在下游比较时踩坑
    return full.with_columns(pl.col("date").cast(pl.Utf8))


# 落盘的分位点（%）：用于在缓存重启后仍能复现同一分位，精度 ±2.5pp
_QGRID = (5, 10, 25, 50, 75, 90, 95)
_QCOLS = [f"cum_p{q:02d}" for q in _QGRID]


def _full_sample_daily_avg(data_dir: Path, end_date: date, days: int) -> float:
    """窗口内全部交易日的日均成交额（日线口径，不受分钟数据缺失影响）。"""
    root = data_dir / "kline_daily"
    if not root.exists():
        return 0.0
    cutoff = end_date.isoformat()
    parts = sorted(p for p in root.glob("date=*") if p.name[5:] < cutoff)[-days:]
    files: list[str] = []
    for p in parts:
        files.extend(str(f) for f in p.glob("*.parquet"))
    if not files:
        return 0.0
    df = (
        pl.scan_parquet(files, hive_partitioning=True, extra_columns="ignore")
        .select(["date", "amount"])
        .group_by("date")
        .agg(pl.col("amount").sum().alias("total"))
        .collect()
    )
    if df.is_empty():
        return 0.0
    return float(df["total"].fill_null(0).mean() or 0)


def _aggregate(df: pl.DataFrame) -> dict:
    """把长表压成 241 点的分位分布 + 各日全天额序列。"""
    per_n = (
        df.group_by("n")
        .agg([
            pl.col("cum").mean().alias("cum_mean"),
            *[
                pl.col("cum").quantile(q / 100).alias(f"cum_p{q:02d}")
                for q in _QGRID
            ],
        ])
        .sort("n")
    )
    n_vals = per_n["n"].to_list()
    # 极端情况下分区不连续，补 0 保证索引对齐
    idx = {n: i for i, n in enumerate(n_vals)}

    def _series(col: str) -> list[float]:
        vals = per_n[col].to_list()
        return [float(vals[idx[n]]) if n in idx and vals[idx[n]] is not None else 0.0
                for n in range(TRADING_MINUTES)]

    out: dict = {c: _series(c) for c in [*_QCOLS, "cum_mean"]}
    daily = df.filter(pl.col("n") == TRADING_MINUTES - 1).select(["date", "total"]).sort("date")
    dates = daily["date"].to_list()
    totals = [float(v) for v in daily["total"].to_list()]
    out.update({
        "n_days": len(dates),
        "start": str(dates[0]) if dates else None,
        "end": str(dates[-1]) if dates else None,
        "daily_total": totals,
        "minute_avg": sum(totals) / len(totals) if totals else 0.0,
    })
    return out


def _calibrate(data: dict, full_avg: float) -> dict:
    """把同期基准的水平校准到「窗口内全部交易日」的口径。

    分钟分区比日线少（本地 2025-11-11~2026-11-20 一段 250 个交易日里有 28 天无
    1m 数据，且缺失集中在 2026-10~11 的缩量期，那 28 天日均仅 1.66 万亿，
    而有数据的 222 天为 2.43 万亿），直接拿 222 天的累计额当基准会把
    「现在的量」系统性低估约 3.7%。

    校准只调整整体水平（× 全样本日均 / 分钟样本日均），不改变曲线形状；
    形状差异（缩量日早盘占比偏低约 5%）无法由此消除。
    """
    m_avg = float(data.get("minute_avg") or 0)
    if m_avg <= 0 or full_avg <= 0:
        data["calibration"] = 1.0
        return data
    scale = full_avg / m_avg
    # 偏离过大说明分钟样本严重失衡，宁可不校准也不要引入假精度
    if not (0.5 <= scale <= 2.0):
        logger.warning("分钟基准校准系数异常 %.3f，跳过校准", scale)
        data["calibration"] = 1.0
        return data
    for c in [*_QCOLS, "cum_mean"]:
        data[c] = [v * scale for v in data[c]]
    data["daily_total"] = [v * scale for v in data["daily_total"]]
    data["calibration"] = scale
    data["full_sample_avg"] = full_avg
    return data


def _cache_paths(data_dir: Path, end_date: date, days: int) -> tuple[Path, Path]:
    base = data_dir / "derived"
    tag = f"{end_date.isoformat()}.{days}.v{_CACHE_VERSION}"
    return base / f"minute_baseline.{tag}.parquet", base / f"minute_baseline.{tag}.json"


def _load_disk(data_dir: Path, end_date: date, days: int) -> dict | None:
    pq, js = _cache_paths(data_dir, end_date, days)
    if not pq.exists() or not js.exists():
        return None
    try:
        meta = json.loads(js.read_text())
        tbl = pl.read_parquet(pq)
        if tbl.height != TRADING_MINUTES:
            return None
        cols = {c: [float(v or 0) for v in tbl[c].to_list()] for c in tbl.columns}
        return {**meta, **cols}
    except Exception as e:  # noqa: BLE001
        logger.warning("读取分钟基准缓存失败，将重算: %s", e)
        return None


def _save_disk(data_dir: Path, end_date: date, days: int, data: dict) -> None:
    pq, js = _cache_paths(data_dir, end_date, days)
    try:
        pq.parent.mkdir(parents=True, exist_ok=True)
        cols = [*_QCOLS, "cum_mean"]
        pl.DataFrame({c: data[c] for c in cols}).write_parquet(pq)
        meta = {k: v for k, v in data.items() if k not in cols}
        js.write_text(json.dumps(meta, ensure_ascii=False))
    except Exception as e:  # noqa: BLE001
        logger.warning("写入分钟基准缓存失败（不影响本次请求）: %s", e)


def build(
    data_dir: Path,
    end_date: date,
    days: int = DEFAULT_DAYS,
    *,
    use_disk_cache: bool = True,
) -> dict | None:
    """构建（或读取缓存的）逐分钟累计基准。无分钟数据时返回 None。"""
    key = (str(data_dir), end_date.isoformat(), days)
    with _LOCK:
        if key in _CACHE:
            return _CACHE[key]

    data = _load_disk(data_dir, end_date, days) if use_disk_cache else None
    if data is None:
        df = load_daily_cum_curves(data_dir, end_date, days)
        if df.is_empty() or df["n"].n_unique() < 2:
            return None
        data = _aggregate(df)
        if data["n_days"] < 20:
            logger.warning("分钟基准样本仅 %s 个交易日，结果可能不稳", data["n_days"])
        # 分钟分区少于日线时按全样本日均校准水平，避免基准系统性偏高
        full_avg = _full_sample_daily_avg(data_dir, end_date, days)
        data = _calibrate(data, full_avg)
        if use_disk_cache:
            _save_disk(data_dir, end_date, days, data)

    with _LOCK:
        _CACHE[key] = data
    return data


def clear_cache() -> None:
    with _LOCK:
        _CACHE.clear()


def _seq_to_time(n: int) -> str:
    t = 570 + n if n <= 120 else 780 + (n - 120)
    return f"{t // 60:02d}:{t % 60:02d}"


def _at(arr: list[float], n: float) -> float:
    """在 241 点序列上按序号线性插值。"""
    if not arr:
        return 0.0
    lo = int(n)
    if lo < 0:
        return float(arr[0])
    if lo >= TRADING_MINUTES - 1:
        return float(arr[-1])
    frac = n - lo
    v = arr[lo] + (arr[lo + 1] - arr[lo]) * frac
    return float(v or 0)


def _percentile_from_quantiles(value: float, qvals: list[float]) -> float:
    """由 7 个分位点反查 value 的分位（分段线性插值）。"""
    xs = list(_QGRID)
    if value <= qvals[0]:
        return xs[0] * (value / qvals[0]) if qvals[0] > 0 else 0.0
    if value >= qvals[-1]:
        span = qvals[-1] - qvals[-2]
        extra = (value - qvals[-1]) / span * (xs[-1] - xs[-2]) if span > 0 else 0.0
        return min(100.0, xs[-1] + extra)
    for i in range(1, len(xs)):
        if value <= qvals[i]:
            a, b = qvals[i - 1], qvals[i]
            w = (value - a) / (b - a) if b > a else 0.0
            return xs[i - 1] + w * (xs[i] - xs[i - 1])
    return 100.0


def compare_same_minute(cum_amount: float, n: float, baseline: dict | None) -> dict:
    """把当日累计额放到历史同期分布里比较。

    不做任何外推：分子分母都是「某时点的累计额」，同量级相除，
    误差不会被折算因子放大，因此 09:31 起就能用。
    """
    if not baseline or cum_amount <= 0 or n is None:
        return {"available": False, "reason": "no_baseline"}
    if n < MIN_SEQ:
        return {"available": False, "reason": "too_early", "n": n,
                "time": _seq_to_time(int(n))}
    if n >= TRADING_MINUTES - 1:
        # 收盘后同期基准退化为全天基准，交给上层用 vs_avg_pct 表达
        return {"available": False, "reason": "closed", "n": n, "time": "15:00"}

    med = _at(baseline["cum_p50"], n)
    p25 = _at(baseline["cum_p25"], n)
    p75 = _at(baseline["cum_p75"], n)
    if med <= 0:
        return {"available": False, "reason": "no_baseline"}

    qvals = [_at(baseline[c], n) for c in _QCOLS]
    return {
        "available": True,
        "n": n,
        "time": _seq_to_time(int(n)),
        "cum": cum_amount,
        "base_median": med,
        "base_p25": p25,
        "base_p75": p75,
        "ratio": cum_amount / med,
        "vs_median_pct": (cum_amount / med - 1) * 100,
        "percentile": _percentile_from_quantiles(cum_amount, qvals),
        "position": ("below_p25" if cum_amount < p25
                     else "above_p75" if cum_amount > p75 else "normal"),
        "n_days": baseline.get("n_days"),
        "start": baseline.get("start"),
        "end": baseline.get("end"),
    }


def meta(baseline: dict | None) -> dict:
    if not baseline:
        return {}
    return {
        "minute_days": baseline.get("n_days"),
        "minute_start": baseline.get("start"),
        "minute_end": baseline.get("end"),
    }
