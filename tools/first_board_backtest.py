#!/usr/bin/env python3
"""低位首板回测：领涨概念内，挑「低位 + 当日首板」的票，统计 T+N 收益。

口径：
    - 触发与线上跟涨策略一致：概念内 >=2 只涨幅 >6%、概念等权涨幅 >=1%；
    - 候选 = 该概念内 当日首板（consecutive_limit_ups == 1）
             且 距近 60 日最高收盘回撤 >= --drawdown（默认 15%）；
    - 按回撤深度排序取 Top2（越低越优先），也可 --rank amount 按成交额；
    - 买入价 = 信号时点快照价；首板当日多数已封板，明细带 limit_locked 供评估可买性。

用法（在 tick-stock-panel 下）：
    backend/.venv/bin/python tools/first_board_backtest.py --days 120 --time 14:30
    backend/.venv/bin/python tools/first_board_backtest.py --days 120 --time 14:30 --drawdown 0.25
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "backend"))

import app.services.follow_rise as follow_rise  # noqa: E402
from app.price_limits import board_limit_pct  # noqa: E402
from app.services.follow_rise import FollowRiseMonitor  # noqa: E402

TZ = timezone(timedelta(hours=8))


def _trading_dates(data: Path, n: int) -> list[date]:
    parts = sorted((data / "kline_minute_5m").glob("date=*/part.parquet"))
    return [date.fromisoformat(p.parent.name.split("=", 1)[1]) for p in parts][-n:]


def _load_position(data: Path, days_back: int = 70) -> dict[tuple[str, date], tuple[float, float]]:
    """每只票每个交易日的 (T-1 距60日高点回撤, T-1 的20日均成交额)。只看历史，无前视。"""
    parts = sorted((data / "kline_daily_enriched").glob("date=*/part.parquet"))[-days_back:]
    if not parts:
        return {}
    df = pl.concat([
        pl.read_parquet(p, columns=["symbol", "date", "close", "amount"]) for p in parts
    ]).sort(["symbol", "date"])
    df = df.with_columns(
        pl.col("close").rolling_max(60, min_samples=20).over("symbol").alias("hi60"),
        pl.col("amount").rolling_mean(20, min_samples=5).over("symbol").alias("amt20"),
    ).with_columns(
        (pl.col("close") / pl.col("hi60") - 1).alias("dd60")
    ).with_columns(
        # shift(1)：信号日只能用「上一交易日收盘」算出的位置/均额，避免用当日数据前视
        pl.col("dd60").shift(1).over("symbol").alias("dd60_prev"),
        pl.col("amt20").shift(1).over("symbol").alias("amt20_prev"),
    )
    return {
        (str(r["symbol"]), r["date"]): (float(r["dd60_prev"]), float(r["amt20_prev"]))
        for r in df.filter(
            pl.col("dd60_prev").is_not_null() & pl.col("amt20_prev").is_not_null()
        ).iter_rows(named=True)
    }


def _snapshot(data: Path, d: date, hh: int, mm: int) -> pl.DataFrame | None:
    p = data / "kline_minute_5m" / f"date={d.isoformat()}" / "part.parquet"
    if not p.exists():
        return None
    bars = pl.read_parquet(p, columns=["symbol", "datetime", "close", "amount"])
    bars = bars.filter(pl.col("datetime") <= datetime(d.year, d.month, d.day, hh, mm))
    if bars.is_empty():
        return None
    snap = bars.group_by("symbol").agg([
        pl.col("close").last().alias("close"),
        pl.col("amount").sum().alias("amount"),
    ])
    prev_parts = sorted(
        q for q in (data / "kline_daily_enriched").glob("date=*/part.parquet")
        if date.fromisoformat(q.parent.name.split("=", 1)[1]) < d
    )
    if not prev_parts:
        return None
    prev = pl.read_parquet(prev_parts[-1], columns=["symbol", "close"]).rename(
        {"close": "prev_close"}
    )
    snap = snap.join(prev, on="symbol", how="inner").with_columns(
        (pl.col("close") / pl.col("prev_close") - 1).alias("change_pct")
    )
    # 首板判定只用 T-1 的连板数（昨收后已知），当日是否封板由快照涨幅判，
    # 不能用当日 consecutive_limit_ups（收盘后才算好，14:30 属前视）。
    prev_lu = pl.read_parquet(prev_parts[-1], columns=["symbol", "consecutive_limit_ups"])
    snap = snap.join(
        prev_lu.rename({"consecutive_limit_ups": "prev_limit_ups"}), on="symbol", how="left"
    ).with_columns([
        pl.col("prev_limit_ups").fill_null(0).cast(pl.Int64),
        # _prepare 需要该列，这里用 T-1 值占位（不参与强势判定，只满足 schema）
        pl.col("prev_limit_ups").fill_null(0).cast(pl.Int64).alias("consecutive_limit_ups"),
    ])
    names = pl.read_parquet(
        data / "ext_data" / "ext_gn_ths" / "part.parquet",
        columns=["symbol", "股票简称"],
    ).rename({"股票简称": "name"})
    return snap.join(names, on="symbol", how="left")


def _close_lookup(data: Path, symbols: set[str], dates: set[date]) -> dict[tuple[str, date], float]:
    out: dict[tuple[str, date], float] = {}
    for d in sorted(dates):
        p = data / "kline_daily_enriched" / f"date={d.isoformat()}" / "part.parquet"
        if not p.exists():
            continue
        df = pl.read_parquet(p, columns=["symbol", "close"])
        for s, c in df.filter(pl.col("symbol").is_in(list(symbols))).iter_rows():
            out[(str(s), d)] = float(c)
    return out


def _shift_trading(dates_all: list[date], d: date, k: int) -> date | None:
    try:
        i = dates_all.index(d)
    except ValueError:
        return None
    return dates_all[i + k] if 0 <= i + k < len(dates_all) else None


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=120)
    ap.add_argument("--time", default="14:30")
    ap.add_argument("--drawdown", type=float, default=0.15, help="距60日高点回撤门槛，如 0.15")
    ap.add_argument("--rank", choices=["dd", "amount"], default="dd",
                    help="候选排序：dd=回撤最深优先，amount=成交额最大优先")
    ap.add_argument("--min-volratio", type=float, default=0.0,
                    help="最小量比（信号时点累计额 / T-1的20日均额），如 1.2；0=不过滤")
    ap.add_argument("--strong-pct", type=float, default=0.06)
    ap.add_argument("--out", default="")
    args = ap.parse_args()

    hh, mm = (int(x) for x in args.time.split(":"))
    data = ROOT / "data"
    dates_all = _trading_dates(data, args.days + 70)
    dates = dates_all[-args.days:]
    follow_rise.STRONG_PCT = args.strong_pct
    print(f"[首板回测] {dates[0]} ~ {dates[-1]} {len(dates)}日｜{args.time} 入场｜"
          f"回撤>={args.drawdown:.0%}｜量比>={args.min_volratio:.1f}｜排序={args.rank}")

    pos = _load_position(data)
    mon_cache: FollowRiseMonitor | None = None
    state = Path("/tmp/first_board_bt_state.json")
    state.write_text("{}", encoding="utf-8")
    rows: list[dict[str, Any]] = []

    for d in dates:
        snap = _snapshot(data, d, hh, mm)
        if snap is None:
            continue
        mon = FollowRiseMonitor(data, state_path=state)
        mon._concepts = follow_rise._ConceptCache()
        mon._activity = follow_rise._ActivityCache()
        concepts = mon._get_concepts()
        if not concepts:
            continue
        map_df = mon._concept_map(concepts)
        joined = mon._prepare(snap).join(map_df, on="symbol", how="inner")
        if joined.is_empty():
            continue
        # _prepare 只保留固定列，把 T-1 连板数补回来供首板判定
        joined = joined.join(
            snap.select(["symbol", "prev_limit_ups"]).unique(subset="symbol"),
            on="symbol", how="left",
        )
        agg = mon._sector_aggregates(joined, map_df)
        if agg.is_empty():
            continue
        leader = agg.sort("sector_pct", descending=True).row(0, named=True)
        sector = leader["concept"]

        cand = joined.filter(
            (pl.col("concept") == sector)
            & (pl.col("prev_limit_ups") == 0)          # T-1 未涨停 → 今日为首板
            & (pl.col("change_pct") > follow_rise.STRONG_PCT)
        )
        if cand.is_empty():
            continue
        recs = []
        for r in cand.iter_rows(named=True):
            meta = pos.get((str(r["symbol"]), d))
            if meta is None:
                continue
            dd, amt20 = meta
            if dd > -args.drawdown:
                continue
            vol = float(r.get("amount") or 0) / amt20 if amt20 and amt20 > 0 else 0.0
            if vol < args.min_volratio:
                continue
            recs.append({**r, "dd60": dd, "volratio": vol})
        if not recs:
            continue
        recs.sort(key=(lambda x: x["dd60"]) if args.rank == "dd"
                  else (lambda x: -float(x.get("amount") or 0)))
        picks = recs[:follow_rise.TOP_N]

        entry = {str(r["symbol"]): float(r["close"]) for r in snap.iter_rows(named=True)}
        t_dates = {k: _shift_trading(dates_all, d, k) for k in (0, 1, 4)}
        need = {x for x in t_dates.values() if x is not None}
        closes = _close_lookup(data, set(entry.keys()), need)
        for p in picks:
            sym = str(p["symbol"])
            lim = board_limit_pct(sym)
            rec: dict[str, Any] = {
                "date": d.isoformat(), "sector": sector, "symbol": sym,
                "name": p.get("name"), "entry": entry.get(sym),
                "pct_at_entry": round(float(p["change_pct"]), 4),
                "dd60": round(float(p["dd60"]), 4),
                "volratio": round(float(p["volratio"]), 2),
                "activity": None,
                "limit_locked": float(p["change_pct"]) >= lim - 0.005,
            }
            for k, td in t_dates.items():
                c = closes.get((sym, td)) if td else None
                rec[f"ret{k}"] = (c / entry[sym] - 1) if (c and sym in entry) else None
            rows.append(rec)

        # 基准：全市场 + 该概念内全部<4%补涨票
        pool = joined.filter(
            (pl.col("concept") == sector)
            & (pl.col("consecutive_limit_ups") < 1)
            & (pl.col("change_pct") >= -0.005)
            & (pl.col("change_pct") < follow_rise.MAX_CANDIDATE_PCT)
        )["symbol"].to_list()
        for scope, syms in (("all", list(entry.keys())), ("pool", [str(s) for s in pool])):
            if not syms:
                continue
            rec = {"date": d.isoformat(), "scope": scope, "n": len(syms)}
            for k, td in t_dates.items():
                vals = [closes[(s, td)] / entry[s] - 1
                        for s in syms if td and (s, td) in closes and s in entry]
                rec[f"ret{k}"] = sum(vals) / len(vals) if vals else None
            rows.append(rec)

    state.unlink(missing_ok=True)
    picks = [r for r in rows if "symbol" in r]
    b_all = [r for r in rows if r.get("scope") == "all"]
    b_pool = [r for r in rows if r.get("scope") == "pool"]
    if not picks:
        print("无信号")
        return 0
    locked = sum(1 for r in picks if r["limit_locked"])
    print(f"信号 {len(picks)} 条 / {len({r['date'] for r in picks})} 日｜"
          f"封板 {locked} ({locked/len(picks):.0%})｜入场均涨 "
          f"{sum(r['pct_at_entry'] for r in picks)/len(picks)*100:+.1f}%")
    for k in (0, 1, 4):
        v = [r[f"ret{k}"] for r in picks if r.get(f"ret{k}") is not None]
        a = [r[f"ret{k}"] for r in b_all if r.get(f"ret{k}") is not None]
        p = [r[f"ret{k}"] for r in b_pool if r.get(f"ret{k}") is not None]
        if not v:
            continue
        mv = sum(v) / len(v)
        ma = sum(a) / len(a) if a else float("nan")
        mp = sum(p) / len(p) if p else float("nan")
        win = sum(1 for x in v if x > 0) / len(v)
        print(f"  T+{k}: 选中 {mv*100:+.2f}%  全市场 {ma*100:+.2f}%  概念池 {mp*100:+.2f}%  "
              f"超额(全){(mv-ma)*100:+.2f}pt  超额(池){(mv-mp)*100:+.2f}pt  胜率{win:.0%} (n={len(v)})")

    if args.out:
        Path(args.out).write_text(json.dumps(rows, ensure_ascii=False, indent=1, default=str),
                                  encoding="utf-8")
        print(f"明细已写入 {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
