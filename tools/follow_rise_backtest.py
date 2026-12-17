#!/usr/bin/env python3
"""跟涨策略多日回测：用历史 5m K 线回放每日 09:45 快照，统计信号与 T+N 收益。

用法（在 tick-stock-panel 下）：
    backend/.venv/bin/python tools/follow_rise_backtest.py --days 60
    backend/.venv/bin/python tools/follow_rise_backtest.py --days 60 --compare

口径：
    - 每日 09:45 快照只用到当刻 5m bar；历史活跃度只用到 as_of 前一交易日。
    - 强势股用当日涨幅 >6%（回放快照涨幅=09:45/14:30 价相对昨收）；
      旧口径曾用涨跌停幅度近似涨停，2026-12-03 起按用户要求改为涨幅>6%。
    - 收益用日线复权 close：入场=09:45 快照价，T+0/T+1/T+4 收盘价。
    - 基准有两个：全市场等权、当日 leader 概念的候选池等权（同为 09:45 入场）。
    - --buy candidate（默认）：买涨幅<4% 的历史活跃补涨票（线上策略口径）；
      --buy strong：买触发条件的那两只涨幅>6% 强势股本身（按涨幅降序取 Top2），
      用于对比「追强势股」和「买补涨票」的 T+1 表现。
    - --compare 时分别用 60 日/300 日涨停窗口跑同一批日期，对比信号与收益。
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
    # 保留 consecutive_limit_ups 列供候选过滤（非涨停票）；新口径的强势股判定
    # 用的是 change_pct > STRONG_PCT，在 follow_rise._sector_aggregates 里做。
    lims = {s: board_limit_pct(s) for s in snap["symbol"].to_list()}
    snap = snap.with_columns(pl.Series(
        "consecutive_limit_ups",
        [int(pct >= lims[s] - 0.002)
         for s, pct in zip(snap["symbol"].to_list(), snap["change_pct"].to_list())],
        dtype=pl.Int64,
    ))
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


def _variant_picks(mon, snap: pl.DataFrame, as_of: date, rank_mode: str,
                   n_leaders: int) -> list[tuple[dict, list[dict]]]:
    """按指定强度排序选领涨概念，各取活跃度 Top2 补涨票。

    rank_mode: sector_pct=概念涨幅（线上现状）；strong_count=涨超6%只数；
               composite=只数*0.7+概念涨幅(pt)*0.3。
    返回 [(leader_row, [候选行...])]，候选行已带 leader_concept 等元数据。
    """
    concepts = mon._get_concepts()
    if not concepts:
        return []
    map_df = mon._concept_map(concepts)
    joined = mon._prepare(snap).join(map_df, on="symbol", how="inner")
    if joined.is_empty():
        return []
    agg = mon._sector_aggregates(joined, map_df)
    if agg.is_empty():
        return []
    if rank_mode == "strong_count":
        agg = agg.sort(["limit_up_count", "sector_pct"], descending=[True, True])
    elif rank_mode == "composite":
        agg = agg.with_columns(
            (pl.col("limit_up_count") * 0.7 + pl.col("sector_pct") * 100 * 0.3).alias("strength")
        ).sort(["strength", "sector_pct"], descending=[True, True])
    else:
        agg = agg.sort("sector_pct", descending=True)

    out: list[tuple[dict, list[dict]]] = []
    for leader in agg.head(n_leaders).iter_rows(named=True):
        cands = mon._rank_candidates(joined, leader["concept"], as_of=as_of)
        if not cands:
            continue
        rows = [
            {**c, "leader_concept": leader["concept"],
             "leader_strong": int(leader["limit_up_count"]),
             "leader_pct": float(leader["sector_pct"])}
            for c in cands[:follow_rise.TOP_N]
        ]
        out.append((dict(leader), rows))
    return out


def run_variant(data: Path, dates: list[date], dates_all: list[date], state_path: Path,
                label: str, hh: int, mm: int, rank_mode: str, n_leaders: int) -> list[dict]:
    """变体回测：不改 leader 选择以外的任何逻辑（6% 触发、买<4%补涨票）。"""
    follow_rise.LIMIT_LOOKBACK_DAYS = 300
    follow_rise.LIMIT_DAYS_CAP = 6
    out: list[dict] = []
    for d in dates:
        snap = _snapshot(data, d, hh, mm)
        if snap is None:
            continue
        mon = FollowRiseMonitor(data, state_path=state_path)
        mon._concepts = follow_rise._ConceptCache()
        mon._activity = follow_rise._ActivityCache()
        groups = _variant_picks(mon, snap, d, rank_mode, n_leaders)
        if not groups:
            continue
        entry = {str(r["symbol"]): float(r["close"]) for r in snap.iter_rows(named=True)}
        map_df = mon._concept_map(mon._get_concepts())
        joined = mon._prepare(snap).join(map_df, on="symbol", how="inner")
        leaders = [g[0]["concept"] for g in groups]
        pool = joined.filter(
            pl.col("concept").is_in(leaders)
            & (pl.col("consecutive_limit_ups") < 1)
            & (pl.col("change_pct") >= -0.005)
            & (pl.col("change_pct") < follow_rise.MAX_CANDIDATE_PCT)
        )["symbol"].to_list()
        picks = [r["symbol"] for _, rows in groups for r in rows]
        t_dates = {k: _shift_trading(dates_all, d, k) for k in (0, 1, 4)}
        need = {x for x in t_dates.values() if x is not None}
        closes = _close_lookup(data, set(entry.keys()), need)
        for leader, rows in groups:
            for r in rows:
                sym = str(r["symbol"])
                rec: dict[str, Any] = {
                    "date": d.isoformat(), "label": label, "buy": "candidate",
                    "rank_mode": rank_mode, "sector": leader["concept"],
                    "symbol": sym, "name": r.get("name"), "entry": entry.get(sym),
                    "pct_at_entry": round(float(r["change_pct"]), 4),
                    "activity": r["activity_score"],
                    "leader_strong": r["leader_strong"],
                    "leader_pct": round(r["leader_pct"], 4),
                }
                for k, td in t_dates.items():
                    c = closes.get((sym, td)) if td else None
                    rec[f"ret{k}"] = (c / entry[sym] - 1) if (c and sym in entry) else None
                out.append(rec)
        for scope, symbols in (("all", list(entry.keys())), ("pool", [str(s) for s in pool])):
            if not symbols:
                continue
            rec = {"date": d.isoformat(), "label": label, "rank_mode": rank_mode,
                   "scope": scope, "n": len(symbols)}
            for k, td in t_dates.items():
                vals = [closes[(s, td)] / entry[s] - 1
                        for s in symbols if td and (s, td) in closes and s in entry]
                rec[f"ret{k}"] = sum(vals) / len(vals) if vals else None
            out.append(rec)
    return out


def run_one(data: Path, dates: list[date], dates_all: list[date], state_path: Path,
            label: str, hh: int = 9, mm: int = 45, buy: str = "candidate",
            strong_pct: float | None = None) -> list[dict]:
    follow_rise.LIMIT_LOOKBACK_DAYS = 300 if label == "300日" else 60
    follow_rise.LIMIT_DAYS_CAP = 6 if label == "300日" else 2
    if strong_pct is not None:
        follow_rise.STRONG_PCT = strong_pct  # 覆盖强势股门槛（模块级，回测独立进程安全）
    out: list[dict] = []
    for d in dates:
        snap = _snapshot(data, d, hh, mm)
        if snap is None:
            continue
        mon = FollowRiseMonitor(data, state_path=state_path)
        mon._concepts = follow_rise._ConceptCache()
        mon._activity = follow_rise._ActivityCache()
        now = datetime(d.year, d.month, d.day, hh, mm, tzinfo=TZ)
        try:
            events = mon.evaluate(snap, now=now, as_of=d, ignore_window=True)
        except Exception as exc:  # noqa: BLE001
            print(f"[{label}] {d} 评估失败: {exc}", file=sys.stderr)
            continue
        if not events:
            continue
        sector = events[0]["sector_name"]
        entry: dict[str, float] = {
            str(r["symbol"]): float(r["close"])
            for r in snap.iter_rows(named=True)
        }
        map_df = mon._concept_map(mon._get_concepts())
        joined = mon._prepare(snap).join(map_df, on="symbol", how="inner")
        if buy == "strong":
            # 追强势股：领涨概念内涨幅 >6% 的票，按涨幅降序取 Top2（触发条件的那两只）。
            # 剔除数据异常：新股首日/除权会产生 >涨停幅度 的假涨幅（如 +225%），必须过滤；
            # 封板票保留（忠实「买强势股」语义），但标记 limit_locked 供评估实际可买性。
            strong = joined.filter(
                (pl.col("concept") == sector)
                & (pl.col("change_pct") > follow_rise.STRONG_PCT)
            )
            strong_rows = [
                r for r in strong.iter_rows(named=True)
                if follow_rise.STRONG_PCT < r["change_pct"] <= board_limit_pct(str(r["symbol"])) + 0.002
            ]
            strong_rows = sorted(strong_rows, key=lambda r: r["change_pct"], reverse=True)[:follow_rise.TOP_N]
            pick_rows = [
                {"symbol": str(r["symbol"]), "name": r.get("name"),
                 "change_pct": float(r["change_pct"]),
                 "limit_locked": r["change_pct"] >= board_limit_pct(str(r["symbol"])) - 0.005}
                for r in strong_rows
            ]
        else:
            pick_rows = [
                {"symbol": str(e["symbol"]), "name": e.get("name"),
                 "change_pct": float(e["change_pct"])}
                for e in events
            ]
        picks = [p["symbol"] for p in pick_rows]
        # 概念候选池：日内该概念内、涨幅 <4%、非涨停、有成交额（基准用）
        pool = joined.filter(
            (pl.col("concept") == sector)
            & (pl.col("consecutive_limit_ups") < 1)
            & (pl.col("change_pct") >= -0.005)
            & (pl.col("change_pct") < follow_rise.MAX_CANDIDATE_PCT)
        )["symbol"].to_list()
        targets = sorted(set(picks + [str(s) for s in pool]))
        t_dates = {k: _shift_trading(dates_all, d, k) for k in (0, 1, 4)}
        need = {x for x in t_dates.values() if x is not None}
        # 基准要覆盖全市场，不能只查候选票，否则「全市场基准」退化成候选池
        closes = _close_lookup(data, set(entry.keys()) | set(targets), need)
        for p in pick_rows:
            sym = str(p["symbol"])
            rec: dict[str, Any] = {
                "date": d.isoformat(), "label": label, "buy": buy, "sector": sector,
                "symbol": sym, "name": p.get("name"),
                "entry": entry.get(sym),
                "pct_at_entry": round(p["change_pct"], 4),
                "limit_locked": p.get("limit_locked", False),
            }
            for k, td in t_dates.items():
                if td is None or sym not in entry:
                    rec[f"ret{k}"] = None
                    continue
                c = closes.get((sym, td))
                rec[f"ret{k}"] = (c / entry[sym] - 1) if c else None
            out.append(rec)
        # 基准：全市场 + 概念候选池，均按 09:45 入场
        for scope, symbols in (("all", list(entry.keys())), ("pool", [str(s) for s in pool])):
            if not symbols:
                continue
            rec = {"date": d.isoformat(), "label": label, "scope": scope, "n": len(symbols)}
            for k, td in t_dates.items():
                vals = []
                for s in symbols:
                    c = closes.get((s, td))
                    if c and s in entry:
                        vals.append(c / entry[s] - 1)
                rec[f"ret{k}"] = sum(vals) / len(vals) if vals else None
            out.append(rec)
    return out


def summarize(rows: list[dict]) -> None:
    for label in sorted({r.get("label", "") for r in rows if r.get("label")}):
        sub = [r for r in rows if r.get("label") == label and "symbol" in r]
        b_all = [r for r in rows if r.get("label") == label and r.get("scope") == "all"]
        b_pool = [r for r in rows if r.get("label") == label and r.get("scope") == "pool"]
        print(f"\n=== {label} ===")
        print(f"信号日 {len({r['date'] for r in sub})} 天 / 个股信号 {len(sub)} 条"
              f" / 平均每日 {len(sub)/max(1,len({r['date'] for r in sub})):.2f} 只")
        for k in (0, 1, 4):
            vals = [r[f"ret{k}"] for r in sub if r.get(f"ret{k}") is not None]
            a = [r[f"ret{k}"] for r in b_all if r.get(f"ret{k}") is not None]
            p = [r[f"ret{k}"] for r in b_pool if r.get(f"ret{k}") is not None]
            if not vals:
                continue
            mv = sum(vals) / len(vals)
            ma = sum(a) / len(a) if a else float("nan")
            mp = sum(p) / len(p) if p else float("nan")
            win = sum(1 for v in vals if v > 0) / len(vals)
            print(f"  T+{k}: 选中 {mv*100:+.2f}%  全市场 {ma*100:+.2f}% "
                  f"概念池 {mp*100:+.2f}%  超额(全){(mv-ma)*100:+.2f}pt "
                  f"超额(池){(mv-mp)*100:+.2f}pt  胜率{win:.0%} (n={len(vals)})")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=60, help="回测最近多少个交易日")
    ap.add_argument("--time", default="09:45", help="入场时点 HH:MM，如 14:30")
    ap.add_argument("--compare", action="store_true", help="同时跑 60 日/300 日两种口径")
    ap.add_argument("--buy", choices=["candidate", "strong"], default="candidate",
                    help="买入标的：candidate=补涨票(默认)，strong=涨幅超门槛强势股Top2")
    ap.add_argument("--strong-pct", type=float, default=None,
                    help="强势股涨幅门槛（小数），如 0.04；不填用模块默认 0.06")
    ap.add_argument("--rank-mode", choices=["sector_pct", "strong_count", "composite"],
                    default=None,
                    help="领涨概念排序：sector_pct=概念涨幅(线上现状)；strong_count=涨超6%只数；"
                         "composite=只数0.7+涨幅pt0.3。不填走线上 evaluate 基线")
    ap.add_argument("--leaders", type=int, default=1,
                    help="取强度前 N 个领涨概念各推Top2（默认1，仅 --rank-mode 时生效）")
    ap.add_argument("--out", default="", help="明细 JSON 输出路径")
    args = ap.parse_args()

    hh, mm = (int(x) for x in args.time.split(":"))
    data = ROOT / "data"
    dates_all = _trading_dates(data, args.days + 10)
    dates = dates_all[10:]
    print(f"[回测] {dates[0]} ~ {dates[-1]} 共 {len(dates)} 个交易日｜{args.time} 入场")
    state = Path("/tmp/follow_rise_backtest_state.json")
    state.write_text("{}", encoding="utf-8")

    rows: list[dict] = []
    labels = ["300日", "60日"] if args.compare else ["300日"]
    for label in labels:
        if args.rank_mode:
            rows += run_variant(data, dates, dates_all, state, label, hh, mm,
                                args.rank_mode, args.leaders)
        else:
            rows += run_one(data, dates, dates_all, state, label, hh=hh, mm=mm, buy=args.buy,
                            strong_pct=args.strong_pct)
    if args.rank_mode:
        print(f"[回测] 排序 {args.rank_mode}｜取前 {args.leaders} 个领涨概念｜买<4%补涨票")
    else:
        thr = f"{args.strong_pct*100:.0f}%" if args.strong_pct is not None else "默认6%"
        print(f"[回测] 强势门槛 {thr}｜买入标的："
              f"{'强势股Top2' if args.buy == 'strong' else '<4%补涨票'}")
    summarize(rows)

    if args.out:
        Path(args.out).write_text(
            json.dumps(rows, ensure_ascii=False, indent=1, default=str), encoding="utf-8"
        )
        print(f"[回测] 明细已写入 {args.out}")
    state.unlink(missing_ok=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
