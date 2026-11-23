"""资金确认策略的伪事件对照 + 稳健性。

伪事件: 保留同一批概念组合, 但把事件日换成随机交易日, 走完全相同的
"09:31-09:40观察资金 -> bull60筛选 -> 09:40买 -> T+5卖"流程。
若伪事件也有同样收益, 说明是概念成分漂移/早盘动量普遍效应, 非事件信息。

复用 event_study_fundflow 的加载与信号逻辑, 只对随机日重跑。
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import numpy as np
import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parent))
import event_study_probe as m
import event_study_fundflow as ff

ROOT = Path(__file__).resolve().parents[1]


def build_data():
    events = json.loads((ROOT / "data/logs/event_list.json").read_text())
    concepts, industries = m.concept_maps()
    files = sorted(m.ENRICHED.glob("date=*/part.parquet"))
    files = [f for f in files if f.parent.name[5:] >= "2014-11-01"]
    px = pl.concat([
        pl.read_parquet(str(f), columns=["symbol", "date", "open", "close", "raw_close", "amount"])
        for f in files
    ]).sort(["symbol", "date"])
    dates = np.array(sorted(px["date"].unique().to_list()))
    px = px.with_columns((pl.col("close") / pl.col("raw_close")).alias("ratio"))
    ratio_map, amt_map, close_map = {}, {}, {}
    for sym, grp in px.group_by("symbol"):
        s = sym[0]
        ratio_map[s] = dict(grp.select("date", "ratio").iter_rows())
        amt_map[s] = dict(grp.select("date", "amount").iter_rows())
        close_map[s] = dict(grp.select("date", "close").iter_rows())
    mkt_c = dict(px.group_by("date").agg(pl.col("close").mean().alias("c")).select("date", "c").iter_rows())
    amt5_map = {}
    for sym, rmap in amt_map.items():
        ds = sorted(rmap.keys()); arr = [rmap[d] for d in ds]
        amt5_map[sym] = {d: float(np.mean(arr[i-5:i])) for i, d in enumerate(ds) if i >= 5}
    return events, concepts, industries, dates, ratio_map, amt_map, close_map, mkt_c, amt5_map


def eval_day(pos, syms, direction, dates, ratio_map, close_map, mkt_c, amt5_map, m1, w=5):
    t0 = dates[pos]; day = str(t0)
    early = m1.filter((pl.col("hm") >= "09:31") & (pl.col("hm") <= "09:40"))
    if early.height == 0: return None
    sig, buy_px = {}, {}
    for s in syms:
        g = early.filter(pl.col("symbol") == s).sort("hm")
        if g.height < 5: continue
        o0 = g["close"][0]; pb_raw = g["close"][-1]
        ratio = ratio_map[s].get(t0)
        if not ratio or not o0 or not pb_raw: continue
        amt10 = float(g["amount"].sum())
        up_amt = float(g.filter(pl.col("close") > pl.col("open"))["amount"].sum())
        sig[s] = {"bull": up_amt / amt10 if amt10 > 0 else 0.5}
        buy_px[s] = pb_raw * ratio
    ok = [s for s in sig]
    sel = [s for s in ok if sig[s]["bull"] > 0.6]  # bull60
    if len(sel) < 5: return None
    dw = dates[pos + w]
    rs = [close_map[s][dw] / buy_px[s] - 1 for s in sel if dw in close_map[s]]
    if not rs: return None
    mb, me = mkt_c.get(t0), mkt_c.get(dw)
    if not mb or not me: return None
    return (float(np.mean(rs)) - (me / mb - 1)) * direction * 100


def stat(label, v):
    v = np.asarray([x for x in v if x is not None and np.isfinite(x)])
    if len(v) < 2: return f"{label:<24} n={len(v)} 样本不足"
    t = v.mean() / (v.std(ddof=1) / np.sqrt(len(v))) if v.std() > 0 else 0
    return f"{label:<24} n={len(v):>3} 均值 {v.mean():+.3f}% 胜率 {(v>0).mean()*100:>4.0f}% t={t:+.2f}"


def main():
    events, concepts, industries, dates, ratio_map, amt_map, close_map, mkt_c, amt5_map = build_data()
    rng = np.random.default_rng(7)
    real_v, pseudo_v = [], []
    m1_cache = {}
    hi = [e for e in events if e.get("conf") == "high"]
    for ev in hi:
        pos = next((i for i, d in enumerate(dates) if str(d) >= ev["date"]), None)
        if pos is None or pos + 8 >= len(dates): continue
        syms = set()
        for name in ev["concepts"]:
            syms |= (concepts.get(name) or industries.get(name) or set())
        syms = [s for s in syms if s in ratio_map]
        if len(syms) < 5: continue
        day = str(dates[pos])
        if day not in m1_cache: m1_cache[day] = ff.load_minute(day)
        if m1_cache[day] is None: continue
        real_v.append(eval_day(pos, syms, ev["dir"], dates, ratio_map, close_map, mkt_c, amt5_map, m1_cache[day]))
        # 伪事件: 同组合随机日
        for _ in range(3):
            cand = None
            for _try in range(30):
                p = int(rng.integers(1, len(dates) - 10))
                if abs(p - pos) > 15: cand = p; break
            if cand is None: continue
            cday = str(dates[cand])
            if cday not in m1_cache: m1_cache[cday] = ff.load_minute(cday)
            if m1_cache[cday] is None: continue
            pseudo_v.append(eval_day(cand, syms, ev["dir"], dates, ratio_map, close_map, mkt_c, amt5_map, m1_cache[cday]))
        if len(m1_cache) > 30: m1_cache.clear()

    print("========== bull60资金确认 T+5 ==========")
    print("  " + stat("真实事件", real_v))
    print("  " + stat("伪事件(同概念随机日)", pseudo_v))
    rv = np.asarray([x for x in real_v if x is not None and np.isfinite(x)])
    pv = np.asarray([x for x in pseudo_v if x is not None and np.isfinite(x)])
    print(f"  差值: {rv.mean()-pv.mean():+.3f}%  真实胜率{(rv>0).mean()*100:.0f}% vs 伪{(pv>0).mean()*100:.0f}%")


if __name__ == "__main__":
    main()
