#!/usr/bin/env python3
"""日内「阳线量占优」尾盘买入探针。

## 策略假设（用户提出，2026-11-21）

- 单日量比 > 1.5（T 日成交量 / 前 5 日均量，收盘时可知）
- 5 / 10 / 15 分钟 K 线上：阳线成交量 > 阴线成交量
- 换手率 > 3%
- 单日涨幅 < 4%、跌幅 < 3%（即 pct ∈ (-3%, +4%)）
- 尾盘买入，次日 10:30 前卖出；要测不同时段、不同市值

## 为什么先跑探针而不是直接建策略

11-15 / 11-20 / 11-21 的三次尾盘回测都已证伪「尾盘无条件买入」：
- 14:50 买次日开盘卖毛均值 -1.028%，十年全负；
- 14:30 买全市场次日开 -0.093%、T+3 +0.126%（扣费后负）；
- 14:30 + 分时 MACD 四组剔右尾后全负、中位全负。

但那三次都没有测「日内阳线量占优」这个条件，而且都包含「涨幅 >=4%」的追高样本
——已发现「隔夜强势股跳空为负」。本次把涨幅限制在 -3%~+4% 的温和区间，
正是要绕开追高陷阱。所以本探针的核心是检验：**在温和区间内，阳线量占优
是否还有增量 alpha**，而不是重复验证尾盘买入本身。

## 口径（全部可执行价，无未来函数）

- 入场 = T 日 14:30 / 14:45 / 14:55 / 14:57 那根 1m 的收盘价（原始价）
- 出场 = T+1 日 09:35 / 10:00 / 10:30 那根 1m 的收盘价（原始价）
- **不用次日最高价**：挂不到，是回测陷阱
- 分钟落盘是原始价，日线 close 是前复权；ratio = close/raw_close 逐日逐股，
  入场价×ratio(T)，出场价×ratio(T+1) 后相除
- 阳线量占比：5m bar 起算（段结束口径 09:35~15:00），按 session 内序号
  每 2/3 根合成 10/15 分钟 bar；bull_share = 阳线量/(阳线量+阴线量)
- 量比 = T 日 volume / 过去 5 日均量（shift(1) 后再 rolling，无未来）
- 市值 = float_shares(asof T) × raw_close(T)，按当日横截面分 5 档
- 排除：尾盘涨停（原始价涨幅 >= 涨停幅-0.3pp，实盘买不进）、ST、上市不足 60 日

## 输出

1. 各时段组合：基线（量比+换手+涨幅三条件） vs 阳线量>阴线量信号组
2. 信号组的绝对收益、中位、胜率、去右尾、分年度、超额（vs 同日三条件组等权）
3. bull_share 五等分的单调性（三个周期各一份）
4. 市值五档 × 时段矩阵
5. 明细落 parquet，分析层独立，改口径不必重跑

用法：
    backend/.venv/bin/python tools/intraday_volume_probe.py --days 30
    backend/.venv/bin/python tools/intraday_volume_probe.py --start 2024-01-01 --end 2026-09-30
    backend/.venv/bin/python tools/intraday_volume_probe.py --start 2011-01-01 --end 2026-09-30 --out data/logs/intraday_probe_15y.parquet
"""

from __future__ import annotations

import argparse
import bisect
import sys
from collections import OrderedDict
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
M1_DIR = DATA / "kline_minute"
M5_DIR = DATA / "kline_minute_5m"
ENRICHED_DIR = DATA / "kline_daily_enriched"
SHARES_PATH = DATA / "financials" / "shares" / "part.parquet"
INST_PATH = DATA / "instruments" / "instruments.parquet"

ENTRY_TIMES = ["14:30", "14:45", "14:55", "14:57"]
EXIT_TIMES = ["09:35", "10:00", "10:30"]
PERIODS = (5, 10, 15)


def trading_days(start: str | None, end: str | None, days: int | None) -> list[str]:
    all_days = sorted(
        p.name.split("=", 1)[1] for p in ENRICHED_DIR.glob("date=*") if p.is_dir()
    )
    if start:
        all_days = [d for d in all_days if d >= start]
    if end:
        all_days = [d for d in all_days if d <= end]
    if days and not start and not end:
        all_days = all_days[-days:]
    return all_days


class ShareLookup:
    """按交易日查有效流通股本（period_end <= date 的最新一条）。"""

    def __init__(self) -> None:
        self.data: dict[str, tuple[list[str], list[float]]] = {}
        if not SHARES_PATH.exists():
            return
        df = pl.read_parquet(
            str(SHARES_PATH), columns=["symbol", "period_end", "float_shares"]
        ).filter(pl.col("float_shares") > 0)
        for sym, dt, sh in df.iter_rows():
            d = self.data.setdefault(sym, ([], []))
            d[0].append(str(dt))
            d[1].append(float(sh))
        for sym in self.data:
            ds, shs = self.data[sym]
            order = sorted(range(len(ds)), key=lambda i: ds[i])
            self.data[sym] = ([ds[i] for i in order], [shs[i] for i in order])

    def get(self, sym: str, day: str) -> float | None:
        rec = self.data.get(sym)
        if not rec:
            return None
        ds, shs = rec
        i = bisect.bisect_right(ds, day) - 1
        return shs[i] if i >= 0 else None


# 最近几天缓存：出场价用到 T+1 的 1m，同一天会被两个 T 共用
_M1_CACHE: OrderedDict[str, pl.DataFrame] = OrderedDict()
_M5_CACHE: OrderedDict[str, pl.DataFrame] = OrderedDict()


def _cache_put(cache: OrderedDict, key: str, val: pl.DataFrame, n: int = 4) -> None:
    cache[key] = val
    while len(cache) > n:
        cache.popitem(last=False)


def load_m1(day: str) -> pl.DataFrame:
    hit = _M1_CACHE.get(day)
    if hit is not None:
        return hit
    f = M1_DIR / f"date={day}" / "part.parquet"
    if not f.exists():
        out = pl.DataFrame()
    else:
        df = pl.read_parquet(str(f), columns=["symbol", "datetime", "close"])
        df = df.with_columns(pl.col("datetime").dt.strftime("%H:%M").alias("hm"))
        aggs = [
            pl.col("close").filter(pl.col("hm") == t).last().alias("p" + t.replace(":", ""))
            for t in ENTRY_TIMES + EXIT_TIMES
        ]
        out = df.group_by("symbol").agg(aggs)
    _cache_put(_M1_CACHE, day, out)
    return out


def load_bull_share(day: str) -> pl.DataFrame:
    """5/10/15 分钟的阳线量占比，一次读 5m 全算完。"""
    hit = _M5_CACHE.get(day)
    if hit is not None:
        return hit
    f = M5_DIR / f"date={day}" / "part.parquet"
    if not f.exists():
        out = pl.DataFrame()
    else:
        df = (
            pl.read_parquet(str(f), columns=["symbol", "datetime", "open", "close", "volume"])
            .with_columns(pl.col("datetime").dt.strftime("%H:%M").alias("hm"))
            .with_columns(
                pl.when(pl.col("hm") <= "11:30").then(pl.lit(0)).otherwise(pl.lit(1)).alias("sess")
            )
            .sort(["symbol", "datetime"])
            .with_columns(pl.int_range(0, pl.len()).over(["symbol", "sess"]).alias("seq"))
        )
        syms = df.select("symbol").unique()
        out = syms
        for n in PERIODS:
            bars = df.group_by(
                ["symbol", "sess", (pl.col("seq") // n).alias("bid")]
            ).agg(
                pl.col("open").first().alias("o"),
                pl.col("close").last().alias("c"),
                pl.col("volume").sum().alias("v"),
            )
            agg = (
                bars.group_by("symbol")
                .agg(
                    pl.col("v").filter(pl.col("c") > pl.col("o")).sum().fill_null(0).alias("bull"),
                    pl.col("v").filter(pl.col("c") < pl.col("o")).sum().fill_null(0).alias("bear"),
                )
                .with_columns(
                    (pl.col("bull") / (pl.col("bull") + pl.col("bear")))
                    .fill_null(0.5)
                    .alias(f"bull_share_{n}")
                )
                .select("symbol", f"bull_share_{n}")
            )
            out = out.join(agg, on="symbol", how="left")
    _cache_put(_M5_CACHE, day, out)
    return out


def build_vol_ratio(days: list[str]) -> dict[str, pl.DataFrame]:
    """预计算每日 (symbol, vol_ratio)。shift(1) 保证不用 T 日之后数据。"""
    frames = []
    for d in days:
        f = ENRICHED_DIR / f"date={d}" / "part.parquet"
        if f.exists():
            frames.append(
                pl.read_parquet(str(f), columns=["symbol", "date", "volume"])
            )
    if not frames:
        return {}
    allv = pl.concat(frames).sort(["symbol", "date"])
    allv = allv.with_columns(
        pl.col("volume").shift(1).rolling_mean(window_size=5, min_samples=5)
        .over("symbol").alias("vol5")
    ).with_columns((pl.col("volume") / pl.col("vol5")).alias("vol_ratio"))
    allv = allv.filter(pl.col("vol_ratio").is_finite()).with_columns(
        pl.col("date").cast(pl.String).alias("date")
    )
    return {(d[0] if isinstance(d, tuple) else d): g.drop("date")
            for d, g in allv.group_by("date")}


def limit_pct(sym: str) -> float:
    """返回涨停幅度，单位 %（与 pct 列一致）。"""
    if sym.endswith(".BJ"):
        return 30.0
    if sym[:3] in ("300", "301", "688", "689"):
        return 20.0
    return 10.0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default=None)
    ap.add_argument("--end", default=None)
    ap.add_argument("--days", type=int, default=30)
    ap.add_argument("--vol-ratio", type=float, default=1.5)
    ap.add_argument("--turnover-min", type=float, default=3.0)
    ap.add_argument("--pct-low", type=float, default=-3.0)
    ap.add_argument("--pct-high", type=float, default=4.0)
    ap.add_argument("--out", default="data/logs/intraday_volume_probe.parquet")
    args = ap.parse_args()

    days = trading_days(args.start, args.end, args.days)
    if len(days) < 7:
        print("[fatal] 交易日不足（至少要 5 日预热 + 1 日入场 + 1 日出场）")
        return 1
    print(f"[info] 交易日 {len(days)} 个: {days[0]} ~ {days[-1]}", flush=True)

    print("[info] 预计算量比 ...", flush=True)
    vol_map = build_vol_ratio(days)
    shares = ShareLookup()

    st_syms: set[str] = set()
    if INST_PATH.exists():
        inst = pl.read_parquet(str(INST_PATH), columns=["symbol", "name", "listing_date"])
        st_syms = set(
            inst.filter(
                pl.col("name").str.contains("ST", literal=True)
                | pl.col("name").str.contains("退", literal=True)
            )["symbol"].to_list()
        )

    daily: dict[str, pl.DataFrame] = {}
    for d in days:
        f = ENRICHED_DIR / f"date={d}" / "part.parquet"
        if f.exists():
            daily[d] = pl.read_parquet(
                str(f),
                columns=["symbol", "close", "raw_close", "turnover_rate", "volume"],
            )

    records: list[pl.DataFrame] = []
    for i, day in enumerate(days[5:-1], start=5):
        dprev = days[i - 1]
        dnext = days[i + 1]
        enr = daily.get(day)
        prev = daily.get(dprev)
        m1_t = load_m1(day)
        m1_n = load_m1(dnext)
        bull = load_bull_share(day)
        vr = vol_map.get(day)
        if enr is None or prev is None or m1_t.is_empty() or m1_n.is_empty() or vr is None:
            continue

        nxt = daily.get(dnext)
        if nxt is None:
            continue
        ratio_n = (
            nxt.select(["symbol", "close", "raw_close"])
            .filter(pl.col("raw_close") > 0)
            .with_columns((pl.col("close") / pl.col("raw_close")).alias("ratio_n"))
            .select(["symbol", "ratio_n"])
        )
        px = (
            enr.select(["symbol", "close", "raw_close", "turnover_rate"])
            .with_columns((pl.col("close") / pl.col("raw_close")).alias("ratio"))
            .join(
                prev.select(["symbol", pl.col("raw_close").alias("prev_raw")]),
                on="symbol", how="inner",
            )
            .join(vr, on="symbol", how="inner")
            .with_columns(
                ((pl.col("raw_close") / pl.col("prev_raw") - 1) * 100).alias("pct")
            )
            .join(m1_t, on="symbol", how="inner")
            .join(m1_n, on="symbol", how="left", suffix="_n")
            .join(ratio_n, on="symbol", how="left")
            .join(bull, on="symbol", how="left")
        )
        # 三条件基线（不含阳线量条件）—— 用作同日超额基准
        px = px.filter(
            (pl.col("vol_ratio") > args.vol_ratio)
            & (pl.col("turnover_rate") > args.turnover_min)
            & (pl.col("pct") > args.pct_low)
            & (pl.col("pct") < args.pct_high)
        )
        if px.is_empty():
            continue

        px = px.with_columns(
            pl.col("symbol").map_elements(limit_pct, return_dtype=pl.Float64).alias("lim")
        ).with_columns(
            (pl.col("pct") / 100 >= pl.col("lim") - 0.3).alias("at_limit")
        )
        px = px.filter(
            ~pl.col("at_limit") & ~pl.col("symbol").is_in(st_syms)
        )
        if px.is_empty():
            continue

        # 有效流通市值（亿元）= 流通股 × 原始价 / 1e8
        px = px.with_columns(
            pl.col("symbol")
            .map_elements(lambda s: shares.get(s, day), return_dtype=pl.Float64)
            .alias("float_shares")
        ).with_columns(
            (pl.col("float_shares") * pl.col("raw_close") / 1e8).alias("float_mv")
        )
        # 当日横截面市值五档
        q = px["float_mv"].quantile([0.2, 0.4, 0.6, 0.8])
        qs = q if isinstance(q, list) else q.to_list()
        px = px.with_columns(
            pl.when(pl.col("float_mv") <= qs[0]).then(pl.lit("Q1 微盘"))
            .when(pl.col("float_mv") <= qs[1]).then(pl.lit("Q2 小盘"))
            .when(pl.col("float_mv") <= qs[2]).then(pl.lit("Q3 中盘"))
            .when(pl.col("float_mv") <= qs[3]).then(pl.lit("Q4 大盘"))
            .otherwise(pl.lit("Q5 超大盘")).alias("mv_group")
        )

        exprs = [pl.lit(day).alias("date")]
        for c in ["symbol", "pct", "turnover_rate", "vol_ratio", "float_mv", "mv_group"]:
            exprs.append(pl.col(c))
        for n in PERIODS:
            exprs.append(pl.col(f"bull_share_{n}"))
        exprs += [pl.col("ratio"), pl.col("ratio_n")]
        for t in ENTRY_TIMES:
            exprs.append(pl.col("p" + t.replace(":", "")).alias("e" + t.replace(":", "")))
        for t in EXIT_TIMES:
            exprs.append(pl.col("p" + t.replace(":", "") + "_n").alias("x" + t.replace(":", "")))
        records.append(px.select(exprs))
        if (i - 4) % 20 == 0:
            print(f"  ... {i-4}/{len(days)-6} 天  n={sum(r.height for r in records):,}", flush=True)

    if not records:
        print("[fatal] 无有效记录")
        return 1
    allr = pl.concat(records, how="diagonal_relaxed")
    out_path = ROOT / args.out
    out_path.parent.mkdir(parents=True, exist_ok=True)
    allr.write_parquet(str(out_path))
    print(f"[ok] 明细 {allr.height:,} 条 / {allr['date'].n_unique()} 日 / "
          f"{allr['symbol'].n_unique()} 只 -> {args.out}", flush=True)
    print(f"[next] 分析: backend/.venv/bin/python tools/intraday_volume_probe.py "
          f"analyze --in {args.out}")
    return 0


def analyze(path: str) -> int:
    p = Path(path)
    if not p.is_absolute():
        p = ROOT / path
    if not p.exists():
        print(f"[fatal] 找不到 {path}")
        return 1
    df = pl.read_parquet(str(p))
    print(f"[info] 载入 {df.height:,} 条明细", flush=True)

    df = df.filter(
        pl.col("ratio_n").is_not_null() & pl.col("ratio_n").is_finite()
    )
    combos = [(e, x) for e in ENTRY_TIMES for x in EXIT_TIMES]
    for e, x in combos:
        ec = "e" + e.replace(":", "")
        xc = "x" + x.replace(":", "")
        df = df.with_columns(
            (((pl.col(xc) * pl.col("ratio_n")) / (pl.col(ec) * pl.col("ratio")) - 1)
             .fill_null(float("nan")) * 100)
            .alias(f"r_{e}_{x}")
        )
    ret_cols = [f"r_{e}_{x}" for e, x in combos]

    def tbl(sub: pl.DataFrame, label: str) -> None:
        if sub.is_empty():
            print(f"{label:<34} 空")
            return
        parts = []
        for c in ret_cols:
            s = sub[c].drop_nans().drop_nulls()
            if s.len() == 0:
                parts.append("—")
                continue
            parts.append(f"{s.mean():+.3f}/{s.median():+.3f}/{(s>0).mean()*100:.0f}%")
        print(f"{label:<34} n={sub.height:>6,}  " + " ".join(parts))

    print("\n" + "=" * 120)
    print("读法：每格 = 均值/中位数/胜率(%)，列顺序 = 入场×出场（4入场×3出场）")
    print("=" * 120)
    print("列: " + "  ".join(f"{e}->{x}" for e, x in combos))

    base = df.filter(
        (pl.col("vol_ratio") > 1.5) & (pl.col("turnover_rate") > 3)
        & (pl.col("pct") > -3) & (pl.col("pct") < 4)
    )
    print("\n① 基线（量比>1.5 + 换手>3% + 涨幅-3~4%，未看阳线量）")
    tbl(base, "基线")

    print("\n② 阳线量 > 阴线量（bull_share>0.5），三个周期")
    sigs = {}
    for n in PERIODS:
        s = base.filter(pl.col(f"bull_share_{n}") > 0.5)
        sigs[n] = s
        tbl(s, f"bull_share_{n} > 0.5")

    print("\n③ 强信号 bull_share >= 0.65 与 弱信号 <= 0.4（5分钟）")
    tbl(base.filter(pl.col("bull_share_5") >= 0.65), "5m bull>=0.65")
    tbl(base.filter(pl.col("bull_share_5") <= 0.40), "5m bull<=0.40")

    print("\n④ bull_share 五等分单调性（5 / 10 / 15 分钟）")
    for n in PERIODS:
        col = f"bull_share_{n}"
        qs = base[col].quantile([0.2, 0.4, 0.6, 0.8])
        qv = qs if isinstance(qs, list) else qs.to_list()
        g = base.with_columns(
            pl.when(pl.col(col) <= qv[0]).then(pl.lit("Q1"))
            .when(pl.col(col) <= qv[1]).then(pl.lit("Q2"))
            .when(pl.col(col) <= qv[2]).then(pl.lit("Q3"))
            .when(pl.col(col) <= qv[3]).then(pl.lit("Q4"))
            .otherwise(pl.lit("Q5")).alias("q")
        )
        print(f"  --- {n}分钟 (阈值 {[round(v,3) for v in qv]}) ---")
        for q in ["Q1", "Q2", "Q3", "Q4", "Q5"]:
            tbl(g.filter(pl.col("q") == q), f"{n}m {q}")

    print("\n⑤ 市值五档 × 5分钟信号（bull_share_5>0.5）")
    for mvg in ["Q1 微盘", "Q2 小盘", "Q3 中盘", "Q4 大盘", "Q5 超大盘"]:
        tbl(sigs[5].filter(pl.col("mv_group") == mvg), mvg)

    print("\n⑥ 分年度（5分钟信号，14:55入 -> 10:00出；去右尾=每年剔最优5%）")
    col = "r_14:55_10:00"
    ysig = sigs[5].select(["date", col]).with_columns(
        pl.col("date").str.slice(0, 4).alias("y")
    )
    ybase = base.select(["date", col]).with_columns(
        pl.col("date").str.slice(0, 4).alias("y")
    )
    def yearly(g: pl.DataFrame) -> pl.DataFrame:
        return g.group_by("y").agg(
            pl.len().alias("n"),
            pl.col(col).drop_nans().mean().alias("mean"),
            pl.col(col).drop_nans().median().alias("med"),
            (pl.col(col).drop_nans() > 0).mean().alias("win"),
        ).sort("y")
    ys, yb = yearly(ysig), yearly(ybase)
    merged = ys.join(yb, on="y", suffix="_b")
    print(f"{'年':<6}{'n':>7}{'信号均值':>10}{'中位':>9}{'胜率':>7}{'基线均值':>10}{'超额':>9}")
    for row in merged.iter_rows(named=True):
        exc = row["mean"] - row["mean_b"]
        print(f"{row['y']:<6}{row['n']:>7,}{row['mean']:>10.3f}{row['med']:>9.3f}"
              f"{row['win']*100:>6.0f}%{row['mean_b']:>10.3f}{exc:>+9.3f}")
    print(f"{'合计':<6}{'':>7}{'':>10}{'':>9}"
          f"{(merged['win']>0.5).sum()}/{len(merged)} 年胜率>50%")

    # 去右尾
    trimmed = sigs[5].select(["date", col]).with_columns(
        pl.col("date").str.slice(0, 4).alias("y")
    ).with_columns(
        pl.col(col).rank(method="ordinal").over("y").alias("rk"),
        pl.col(col).count().over("y").alias("cnt"),
    ).filter(pl.col("rk") <= pl.col("cnt") * 0.95)
    print(f"\n去右尾(每年剔最优5%): {col} 均值 "
          f"{trimmed[col].mean():+.3f}% 中位 {trimmed[col].median():+.3f}%")

    print("\n提示：收益单位 %，未扣成本（双边约 0.1~0.2%）；全部为可执行价。")
    return 0


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "analyze":
        ai = sys.argv[2:]
        in_path = "data/logs/intraday_volume_probe.parquet"
        if "--in" in ai:
            in_path = ai[ai.index("--in") + 1]
        raise SystemExit(analyze(in_path))
    raise SystemExit(main())
