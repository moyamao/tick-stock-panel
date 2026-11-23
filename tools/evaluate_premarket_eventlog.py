"""评估 morning-brief 的盘前样本外日志。

与 event_study_fundflow.py 的区别：
- 事件/方向/概念成分池来自盘前日志，不是事后整理的 event_list.json；
- 概念成分池是当时落盘的快照，避免用 2026 当前成分回看历史；
- 严格模式只评估 live 日志，backfill 老报告仅用于验证管线。
- side=long/short 都来自盘前落盘，不用未来涨跌反推方向；dir 在落盘时固定。

口径：T 为目标交易日后的第一个实际交易日，09:31~09:40 观察，09:40 原始收盘价
按当日复权因子投影后买入，T+N 前复权收盘卖出，减同日全市场等权收益。

两套成分池并列评估：
  s_ = 盘前精选池（亲和度62% + 偏大盘打分38%，top5，实盘候选）
  a_ = 当时概念/行业完整成分池（与历史 event_study_fundflow 口径一致）
  e_ = 当时通过成交额/ST/上市天数过滤的 eligible 成分池（更接近实盘）
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import polars as pl

ROOT = Path(__file__).resolve().parents[1]
TOOLS = ROOT / "tools"
sys.path.insert(0, str(TOOLS))
import event_study_fundflow as ff  # noqa: E402

ENRICHED = ROOT / "data/kline_daily_enriched"
LOG_PATH = ROOT.parent / "morning-brief/out/event_log/directions.jsonl"
OUT_PATH = ROOT / "data/logs/premarket_eventlog_eval.parquet"
WINDOWS = list(range(1, 21))


def load_daily(start: str, end: str) -> pl.DataFrame:
    files = [str(p / "part.parquet") for p in sorted(ENRICHED.glob("date=*"))
             if start <= p.name[5:] <= end]
    if not files:
        raise RuntimeError(f"没有 {start}~{end} 的日线分区")
    px = pl.concat([
        pl.read_parquet(f, columns=["symbol", "date", "open", "close", "raw_close", "amount"])
        for f in files
    ]).sort(["symbol", "date"])
    return px.with_columns([
        (pl.col("close") / pl.col("raw_close")).alias("ratio"),
        pl.col("amount").shift(1).rolling_mean(window_size=5, min_samples=5)
          .over("symbol").alias("amt5"),
    ])


def build_maps(px: pl.DataFrame):
    dates = sorted(px["date"].unique().to_list())
    close_map, ratio_map, amt5_map = {}, {}, {}
    for sym, grp in px.group_by("symbol"):
        s = sym[0]
        close_map[s] = dict(grp.select("date", "close").iter_rows())
        ratio_map[s] = dict(grp.select("date", "ratio").iter_rows())
        amt5_map[s] = dict(grp.select("date", "amt5").iter_rows())
    mkt_c = dict(px.group_by("date").agg(pl.col("close").mean().alias("c"))
                   .select("date", "c").iter_rows())
    return dates, close_map, ratio_map, amt5_map, mkt_c


def build_signals(universe, early, t0, prev_d, ratio_map, close_map, amt5_map):
    sig, buy_px, gaps = {}, {}, []
    for s in universe:
        if s not in ratio_map or t0 not in ratio_map[s]:
            continue
        g = early.filter(pl.col("symbol") == s).sort("hm")
        if g.height < 5:
            continue
        o0, pb_raw = float(g["close"][0]), float(g["close"][-1])
        ratio = ratio_map[s][t0]
        if not ratio or not o0 or not pb_raw:
            continue
        amt10 = float(g["amount"].sum())
        up_amt = float(g.filter(pl.col("close") > pl.col("open"))["amount"].sum())
        bull = up_amt / amt10 if amt10 > 0 else 0.5
        a5 = amt5_map[s].get(t0)
        vr10 = amt10 / (a5 * 10 / 240) if a5 and a5 > 0 else None
        buyable = True
        if prev_d and prev_d in close_map[s] and ratio_map[s].get(prev_d):
            pc_raw = close_map[s][prev_d] / ratio_map[s][prev_d]
            if pc_raw and pb_raw / pc_raw - 1 >= ff.limit_rate(s) - 0.005:
                buyable = False
            elif pc_raw:
                gaps.append(float(g["open"][0]) / pc_raw - 1)
        sig[s] = {"ret10": pb_raw / o0 - 1, "bull": bull, "vr10": vr10,
                  "buyable": buyable}
        buy_px[s] = pb_raw * ratio
    return sig, buy_px, gaps


def portfolio_ret(sel, buy_px, close_map, mkt_c, pos, dates, w, direction):
    if len(sel) < 3 or pos + w >= len(dates):
        return None
    t0, dw = dates[pos], dates[pos + w]
    rs = [close_map[s][dw] / buy_px[s] - 1 for s in sel
          if s in buy_px and dw in close_map[s]]
    if not rs:
        return None
    mb, me = mkt_c.get(t0), mkt_c.get(dw)
    if not mb or not me:
        return None
    return (float(np.mean(rs)) - (me / mb - 1)) * direction * 100


def stat(label: str, vals) -> str:
    vals = np.array([v for v in vals if v is not None], dtype=float)
    if len(vals) < 2:
        return f"{label:<26} n={len(vals)} 样本不足"
    t = vals.mean() / (vals.std(ddof=1) / np.sqrt(len(vals))) if vals.std() > 0 else 0
    return (f"{label:<26} n={len(vals):>3} 均值 {vals.mean():+.3f}% 中位 "
            f"{np.median(vals):+.3f}% 胜率 {(vals > 0).mean() * 100:>4.0f}% t={t:+.2f}")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--include-backfill", action="store_true", help="包含回填的老报告（仅验证管线）")
    ap.add_argument("--side", choices=("all", "long", "short"), default="all",
                    help="评估盘前落盘方向：long=受益做多，short=回避/利空，all=两者")
    ap.add_argument("--out", default=str(OUT_PATH))
    args = ap.parse_args()

    rows = [json.loads(line) for line in LOG_PATH.read_text(encoding="utf-8").splitlines() if line.strip()]
    if args.side != "all":
        rows = [r for r in rows if r.get("side", "long") == args.side]
    if not args.include_backfill:
        rows = [r for r in rows if r.get("log_source") == "live"]
    if not rows:
        print("[info] 没有 live 样本。先让 morning-brief 正常跑几天；调试可加 --include-backfill。")
        return 0

    targets = [datetime.strptime(str(r["target_trade_date"]), "%Y-%m-%d").date() for r in rows]
    start = (min(targets) - timedelta(days=10)).isoformat()
    end = (max(targets) + timedelta(days=40)).isoformat()
    px = load_daily(start, end)
    dates, close_map, ratio_map, amt5_map, mkt_c = build_maps(px)

    recs = []
    m1_cache = {}
    for r in rows:
        target = str(r["target_trade_date"])
        pos = next((i for i, d in enumerate(dates) if str(d) >= target), None)
        if pos is None or pos < 1:
            continue
        t0 = dates[pos]
        prev_d = dates[pos - 1]
        day = str(t0)
        if day not in m1_cache:
            m1_cache[day] = ff.load_minute(day)
        m1 = m1_cache[day]
        if m1 is None:
            continue
        early = m1.filter((pl.col("hm") >= ff.M1_START) & (pl.col("hm") <= ff.M1_END))
        if early.height == 0:
            continue

        short = r.get("shortlist_symbols") or [
            s.get("symbol") for s in (r.get("top_symbols") or [])[:10] if s.get("symbol")
        ]
        universes = {}
        if short:
            universes["s"] = short
        universes["a"] = r.get("concept_symbols") or []
        if r.get("eligible_concept_symbols"):
            universes["e"] = r["eligible_concept_symbols"]

        for prefix, universe in universes.items():
            sig, buy_px, gaps = build_signals(
                universe, early, t0, prev_d, ratio_map, close_map, amt5_map
            )
            buyable = [s for s in sig if sig[s]["buyable"]]
            if len(buyable) < 3:
                continue
            top5_bull = sorted(buyable, key=lambda s: sig[s]["bull"], reverse=True)[:5]
            confirm_defs = {
                "all": buyable,
                "up": [s for s in buyable if sig[s]["ret10"] > 0],
                "bull60": [s for s in buyable if sig[s]["bull"] > 0.6],
                "vr15": [s for s in buyable if sig[s]["vr10"] and sig[s]["vr10"] > 1.5],
                "top5bull": top5_bull,
            }
            rec = {
                "run_id": r.get("run_id"), "log_source": r.get("log_source", "backfill"),
                "generated_at": r.get("generated_at"), "target_date": target, "t0": str(t0),
                "name": r.get("name"), "strength": r.get("strength"),
                "confidence": r.get("confidence"), "dir": r.get("dir", 1),
                "pool": prefix, "n_universe": len(universe), "n_buyable": len(buyable),
                "open_gap": float(np.mean(gaps)) * 100 if gaps else None,
            }
            for tag, sel in confirm_defs.items():
                rec[f"n_{tag}"] = len(sel)
                for w in WINDOWS:
                    rec[f"{tag}{w}"] = portfolio_ret(
                        sel, buy_px, close_map, mkt_c, pos, dates, w, r.get("dir", 1)
                    )
            recs.append(rec)
        if len(m1_cache) > 4:
            m1_cache.clear()

    if not recs:
        print("[info] 样本存在，但当天分钟数据/日线前瞻不足，无法评估。")
        return 0

    df = pl.DataFrame(recs)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(str(out))
    print(f"[info] 可评估方向-成分池 {df.height}，保存 {out}")

    base = [r for r in recs if (r.get("confidence") or 0) >= 0.7
            or r.get("strength") == "硬逻辑"]
    label = "高置信方向" if base else "全部方向（无高置信样本）"
    print(f"\n========== {label} · 09:40 资金确认 ==========")
    for pool, pool_name in (("s", "盘前精选池(最多10只)"),
                            ("a", "完整概念池(对齐历史口径)"),
                            ("e", "eligible概念池(实盘口径)")):
        sub = [r for r in base if r["pool"] == pool]
        if not sub:
            continue
        print(f"\n-- {pool_name}，n={len(sub)} --")
        for w in (1, 5, 10, 20):
            print(f"  T+{w}:")
            for tag, desc in [("all", "无确认(全成分买)"), ("up", "早盘上涨"),
                              ("bull60", "阳线额>60%"), ("vr15", "量比>1.5"),
                              ("top5bull", "精选top5阳线额")]:
                print("    " + stat(desc, [r.get(f"{tag}{w}") for r in sub]))
    n_dates = len({r["target_date"] for r in base})
    if n_dates < 3:
        print(f"\n[warn] 样本只覆盖 {n_dates} 个交易日；即使 t 值显著也只是单日行情，"
              "不能当策略证据。")
    if len(base) < 20:
        print("\n[warn] 样本不足 20，以上统计只用于验证管线，不能作为策略结论。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
