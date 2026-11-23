"""历史事件：盘前精选 top5/top10 只买 5-10 只的收益检验。

选股口径（严格无未来）：
- 事件 T 日之前的 T-1 收盘快照，按 morning-brief 同款因子算横截面百分位：
  ret5 28% / ret20 18% / volratio 20% / turnover 14% / near60 12% / amount 8%
- 概念/行业亲和度 62% + 量价因子 38%，与早报 rank.py 一致
- 市值因子：历史股本表 asof(period_end<=T-1) × T-1 原始收盘价，横截面 log 市值百分位；
  分别测不加市值、偏小盘 15%、偏大盘 15% 三版
- 只在事件概念池内选，eligible 过滤与早报一致（成交额>=1亿/非ST/非北交所/上市>=90天）
- T 日 09:31-09:40 观察，09:40 原始收盘价按当日复权因子投影买入
- T+N 前复权收盘卖出，减全市场等权，按事件 dir 校正

注意：事件清单仍是人工整理，概念成分仍是当前截面；这两个后视偏差无法用本脚本消除。
"""
from __future__ import annotations

import argparse
import json
import math
import sys
from datetime import date
from pathlib import Path

import numpy as np
import polars as pl

ROOT = Path(__file__).resolve().parents[1]
TOOLS = ROOT / "tools"
sys.path.insert(0, str(TOOLS))
import event_study_fundflow as ff  # noqa: E402
import event_study_probe as m  # noqa: E402
import evaluate_premarket_eventlog as pe  # noqa: E402

ENRICHED = ROOT / "data/kline_daily_enriched"
EVENT_PATH = ROOT / "data/logs/event_list.json"
OUT = ROOT / "data/logs/event_shortlist.parquet"
TXT = ROOT / "data/logs/event_shortlist.txt"
WINDOWS = list(range(1, 21))
TOPS = [5, 10]
SHORT_POOLS = ["full", "top5", "top10", "sm5", "sm10", "lg5", "lg10"]
START = "2014-11-01"
COST = 0.2  # 双边成本，百分点
MCAP_W = 0.15  # 市值因子权重，从原量价因子里让出
SHARES_PATH = ROOT / "data/financials/shares/part.parquet"


def load_px() -> pl.DataFrame:
    files = [str(p / "part.parquet") for p in sorted(ENRICHED.glob("date=*"))
             if p.name[5:] >= START]
    px = pl.concat([
        pl.read_parquet(f, columns=[
            "symbol", "date", "high", "close", "volume", "amount",
            "raw_close", "turnover_rate",
        ]) for f in files
    ]).sort(["symbol", "date"])
    inst = pl.read_parquet(ROOT / "data/instruments/instruments.parquet").select([
        "symbol", "name", "code", "listing_date", "type", "float_shares",
    ]).with_columns([
        pl.col("listing_date").cast(pl.Date, strict=False),
        pl.col("float_shares").alias("inst_float_shares"),
    ]).drop("float_shares")
    shares = pl.read_parquet(SHARES_PATH).select([
        "symbol", "period_end", "float_shares",
    ]).filter(pl.col("float_shares") > 0).sort("period_end")
    px = px.join(inst, on="symbol", how="left")
    # 历史流通股本：period_end <= 当日，避免用 2026 股本回看历史
    px = px.sort("date").join_asof(
        shares, left_on="date", right_on="period_end", by="symbol", strategy="backward"
    ).sort(["symbol", "date"])
    return px.with_columns([
        (pl.col("close") / pl.col("raw_close")).alias("ratio"),
        (pl.col("float_shares") * pl.col("raw_close")).alias("mktcap"),
        pl.col("amount").shift(1).rolling_mean(window_size=5, min_samples=5)
          .over("symbol").alias("amt5"),
    ])


def add_factors(px: pl.DataFrame) -> pl.DataFrame:
    px = px.with_columns([
        (pl.col("close") / pl.col("close").shift(5).over("symbol") - 1).alias("ret5"),
        (pl.col("close") / pl.col("close").shift(20).over("symbol") - 1).alias("ret20"),
        (pl.col("volume") / pl.col("volume").shift(1).rolling_mean(5, min_samples=5)
         .over("symbol")).alias("volratio"),
        (pl.col("close") / pl.col("close").rolling_max(60).over("symbol")).alias("near60"),
        pl.when(pl.col("turnover_rate").is_not_null())
          .then(pl.col("turnover_rate"))
          .otherwise(pl.col("volume") * 100 / pl.col("inst_float_shares") * 100)
          .alias("turnover"),
    ]).with_columns([
        (pl.col("listing_date").is_null()
         | ((pl.col("date") - pl.col("listing_date")).dt.total_days() >= 90)).alias("old_enough"),
    ]).with_columns([
        ((pl.col("amount") >= 1e8)
         & (pl.col("type") == "stock")
         & (~pl.col("name").str.contains("ST", literal=False))
         & (~pl.col("code").str.starts_with("8"))
         & (~pl.col("code").str.starts_with("4"))
         & pl.col("old_enough")).alias("eligible"),
    ])
    fcols = ["ret5", "ret20", "volratio", "turnover", "near60", "amount"]
    px = px.with_columns([
        pl.when(pl.col(c).is_finite()).then(pl.col(c)).otherwise(None).alias(c)
        for c in fcols
    ])
    elig = px.filter(pl.col("eligible") & pl.all_horizontal([pl.col(c).is_not_null() for c in fcols]))
    elig = elig.with_columns([
        (pl.col(c).rank("average").over("date") / pl.len().over("date")).alias("p_" + c)
        for c in fcols
    ])
    weights = {"ret5": 0.28, "ret20": 0.18, "volratio": 0.20,
               "turnover": 0.14, "near60": 0.12, "amount": 0.08}
    elig = elig.with_columns([
        (100 * sum(w * pl.col("p_" + c) for c, w in weights.items())).alias("factor_score"),
        pl.col("mktcap").log().alias("log_mktcap"),
    ]).with_columns([
        (pl.col("log_mktcap").rank("average").over("date") / pl.len().over("date"))
          .alias("p_mktcap"),
    ]).with_columns([
        pl.col("p_mktcap").fill_null(0.5).alias("p_mktcap"),
    ]).with_columns([
        (1 - pl.col("p_mktcap")).alias("p_smallcap"),
    ]).with_columns([
        ((1 - MCAP_W) * pl.col("factor_score") + 100 * MCAP_W * pl.col("p_smallcap"))
          .alias("factor_small"),
        ((1 - MCAP_W) * pl.col("factor_score") + 100 * MCAP_W * pl.col("p_mktcap"))
          .alias("factor_large"),
    ])
    return elig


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


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--pseudo", type=int, default=0, help="生成N组同概念随机日期伪事件对照")
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()
    out_path = OUT if not args.pseudo else OUT.with_name("event_shortlist_pseudo.parquet")
    txt_path = TXT if not args.pseudo else TXT.with_name("event_shortlist_pseudo.txt")

    events = json.loads(EVENT_PATH.read_text())
    concept_to_syms, industry_to_syms = m.concept_maps()
    all_syms = set().union(*concept_to_syms.values()) if concept_to_syms else set()
    idf = {c: math.log((len(all_syms) + 1) / (len(s) + 1))
           for c, s in concept_to_syms.items()}

    px = load_px()
    elig = add_factors(px)
    dates, close_map, ratio_map, amt5_map, mkt_c = build_maps(px)

    if args.pseudo:
        rng = np.random.default_rng(args.seed)
        by_year: dict[int, list] = {}
        for i, d in enumerate(dates):
            if i >= 2 and i + max(WINDOWS) + 2 < len(dates):
                by_year.setdefault(d.year, []).append(d)
        pseudo = []
        for k in range(args.pseudo):
            for ev in events:
                y = int(str(ev["date"])[:4])
                cand = by_year.get(y)
                if not cand:
                    continue
                e = dict(ev)
                e["date"] = str(rng.choice(cand))
                e["name"] = f"PSEUDO-{k}-{ev.get('name', '')}"
                pseudo.append(e)
        events = pseudo
        print(f"[info] 伪事件 {len(events)} 个，seed={args.seed}")

    # 只保留事件前一日需要的快照，避免构造全部日期
    events_valid = []
    needed = set()
    for ev in events:
        try:
            ev_d = date.fromisoformat(ev["date"])
        except Exception:
            continue
        pos = next((i for i, d in enumerate(dates) if d >= ev_d), None)
        if pos is None or pos < 2 or pos + max(WINDOWS) + 2 >= len(dates):
            continue
        prev_d = dates[pos - 1]
        needed.add(prev_d)
        events_valid.append((ev, pos, prev_d))
    snaps = {}
    for d, g in elig.filter(pl.col("date").is_in(list(needed))).group_by("date"):
        snaps[d[0]] = g

    def pick(ev: dict, prev_d: date, n: int, score_col: str) -> list[str]:
        snap = snaps.get(prev_d)
        if snap is None:
            return []
        aff: dict[str, float] = {}
        for i, c in enumerate(ev.get("concepts") or []):
            w = max(0.45, 1.0 - 0.15 * i) * min(idf.get(c, 2.0), 5.0)
            for s in concept_to_syms.get(c, set()):
                aff[s] = aff.get(s, 0.0) + w
            for s in industry_to_syms.get(c, set()):
                aff[s] = aff.get(s, 0.0) + 3.0
        syms = set(aff)
        df = snap.filter(pl.col("symbol").is_in(list(syms)))
        if df.height < n:
            return []
        df = df.with_columns(pl.Series("affinity", [aff.get(s, 0.0) for s in df["symbol"]]))
        a_max = float(df["affinity"].max()) or 1.0
        f_max = float(df[score_col].max()) or 1.0
        df = df.with_columns(
            (100 * (0.62 * pl.col("affinity") / a_max
                    + 0.38 * pl.col(score_col) / f_max)).alias("rank_score")
        ).sort("rank_score", descending=True)
        return df["symbol"].to_list()[:n]

    recs = []
    m1_cache = {}
    for ev, pos, prev_d in events_valid:
        t0 = dates[pos]
        day = str(t0)
        if day not in m1_cache:
            m1_cache[day] = ff.load_minute(day)
        m1 = m1_cache[day]
        if m1 is None:
            continue
        early = m1.filter((pl.col("hm") >= "09:31") & (pl.col("hm") <= "09:40"))
        if early.height == 0:
            continue

        snap = snaps.get(prev_d)
        if snap is None:
            continue
        univ = set(snap["symbol"]).intersection(
            set().union(*[concept_to_syms.get(c, set()) | industry_to_syms.get(c, set())
                          for c in ev.get("concepts") or []]) if ev.get("concepts") else set()
        )
        pools = {"full": sorted(univ)}
        for prefix, score_col in (("top", "factor_score"),
                                  ("sm", "factor_small"),
                                  ("lg", "factor_large")):
            for n in TOPS:
                sel = pick(ev, prev_d, n, score_col)
                if sel:
                    pools[f"{prefix}{n}"] = sel
        if len(pools) < 2:
            continue

        rec = {"event": ev.get("name"), "date": ev.get("date"), "t0": str(t0),
               "conf": ev.get("conf", "medium"), "dir": ev.get("dir", 1),
               "concepts": ev.get("concepts") or []}
        for pname, pool in pools.items():
            sig, buy_px, _ = pe.build_signals(
                pool, early, t0, prev_d, ratio_map, close_map, amt5_map
            )
            buyable = [s for s in pool if s in sig and sig[s]["buyable"]]
            if len(buyable) < 3:
                continue
            defs = {
                "all": buyable,
                "bull60": [s for s in buyable if sig[s]["bull"] > 0.6],
                "up": [s for s in buyable if sig[s]["ret10"] > 0],
                "vr15": [s for s in buyable if sig[s]["vr10"] and sig[s]["vr10"] > 1.5],
            }
            rec[f"n_{pname}"] = len(buyable)
            for tag, sel in defs.items():
                for w in WINDOWS:
                    rec[f"{pname}_{tag}{w}"] = pe.portfolio_ret(
                        sel, buy_px, close_map, mkt_c, pos, dates, w, ev.get("dir", 1)
                    )
        recs.append(rec)
        if len(m1_cache) > 40:
            m1_cache.clear()

    if not recs:
        print("[error] 没有可评估事件")
        return 2
    df = pl.DataFrame(recs)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(str(out_path))
    lines = []
    def log(s=""):
        print(s)
        lines.append(s)

    log(f"[info] 有效事件 {df.height}，保存 {out_path}")
    hi = [r for r in recs if r.get("conf") == "high"]

    def stat_line(label, vals, cost=0.0):
        v = np.array([x for x in vals if x is not None], dtype=float) - cost
        if len(v) < 2:
            return f"{label:<34} n={len(v)} 样本不足"
        t = v.mean() / (v.std(ddof=1) / np.sqrt(len(v))) if v.std() > 0 else 0
        return (f"{label:<34} n={len(v):>3} 均值 {v.mean():+.3f}% 中位 {np.median(v):+.3f}% "
                f"胜率 {(v > 0).mean() * 100:>4.0f}% t={t:+.2f}")

    for w in WINDOWS:
        log(f"\n========== T+{w} · 高信心事件 ==========")
        for pname in SHORT_POOLS:
            log("  " + stat_line(f"{pname} 无确认", [r.get(f"{pname}_all{w}") for r in hi]))
            log("  " + stat_line(f"{pname} 阳线额>60%", [r.get(f"{pname}_bull60{w}") for r in hi]))
        for pname in SHORT_POOLS[1:]:
            log("  " + stat_line(f"{pname} 扣0.2%成本",
                                 [r.get(f"{pname}_all{w}") for r in hi], COST))

    log("\n========== 持有期曲线 T+1..T+20（高信心，无确认，超额%） ==========")
    curve_pools = ["full", "top5", "lg5", "lg10", "sm5"]
    for w in WINDOWS:
        cells = []
        for pname in curve_pools:
            v = np.array([r.get(f"{pname}_all{w}") for r in hi
                          if r.get(f"{pname}_all{w}") is not None], dtype=float)
            if len(v) < 2:
                cells.append(f"{pname} —")
                continue
            t = v.mean() / (v.std(ddof=1) / np.sqrt(len(v))) if v.std() > 0 else 0
            cells.append(f"{pname} {v.mean():+.2f}%(n{len(v)},t{t:+.1f})")
        log(f"  T+{w:>2}: " + " | ".join(cells))

    log("\n========== 偏大盘top5 持有期明细（高信心，无确认） ==========")
    for w in WINDOWS:
        vals = [r.get(f"lg5_all{w}") for r in hi]
        log("  " + stat_line(f"lg5 T+{w}", vals))
        log("  " + stat_line(f"lg5 T+{w} 扣0.2%成本", vals, COST))

    log("\n========== T+5 稳健性（高信心） ==========")
    no202 = [r for r in hi if not (r["date"][:4] in ("2020", "2021"))]
    for pname in SHORT_POOLS:
        log("  " + stat_line(f"{pname} 全样本", [r.get(f"{pname}_all5") for r in hi]))
        log("  " + stat_line(f"{pname} 剔2020-21", [r.get(f"{pname}_all5") for r in no202]))
        v = np.array([r.get(f"{pname}_all5") for r in hi if r.get(f"{pname}_all5") is not None])
        if len(v) >= 5:
            trim = np.sort(v)[2:-2]
            log(f"  {pname + ' 去头尾2':<34} n={len(trim):>3} 均值 {trim.mean():+.3f}% "
                f"胜率 {(trim > 0).mean() * 100:>4.0f}%")
            rng = np.random.default_rng(42)
            boot = np.mean(rng.choice(v, size=(3000, len(v)), replace=True), axis=1)
            log(f"  {pname + ' bootstrap95CI':<34} "
                f"[{np.percentile(boot, 2.5):+.3f}%, {np.percentile(boot, 97.5):+.3f}%] "
                f"正概率 {(boot > 0).mean() * 100:.1f}%")

    log("\n========== 分年份 T+5 无确认（高信心） ==========")
    years = sorted({r["date"][:4] for r in hi})
    for y in years:
        sub = [r for r in hi if r["date"][:4] == y]
        cells = []
        for pname in SHORT_POOLS:
            v = [r.get(f"{pname}_all5") for r in sub]
            v = [x for x in v if x is not None]
            cells.append(f"{pname} {np.mean(v):+.2f}%({len(v)})" if v else f"{pname} —")
        log(f"  {y}: " + " | ".join(cells))

    log("\n========== 平均可买成分数 ==========")
    for pname in SHORT_POOLS:
        v = [r[f"n_{pname}"] for r in hi if f"n_{pname}" in r]
        log(f"  {pname:<10} {np.mean(v):.1f} 只" if v else f"  {pname:<10} —")

    txt_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"[info] 明细报告 {txt_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
