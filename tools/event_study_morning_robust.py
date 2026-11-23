"""ot0(盘前已知T开盘买)口径的稳健性检验：
1. 去极值  2. 分年份  3. 伪事件对照(同概念组合/随机日期)  4. 成本敏感性

伪事件是关键：若随便挑日期套同一批概念组合，T开盘买也有+1%，
说明是概念成分本身在样本期的漂移(2026当前截面成分), 不是事件效应。
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import numpy as np
import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parent))
import event_study_probe as m

ROOT = Path(__file__).resolve().parents[1]
W = 5  # 主窗口 T+5


def build():
    events = json.loads((ROOT / "data/logs/event_list.json").read_text())
    concepts, industries = m.concept_maps()
    files = sorted(m.ENRICHED.glob("date=*/part.parquet"))
    files = [f for f in files if f.parent.name[5:] >= "2014-12-01"]
    px = pl.concat([
        pl.read_parquet(str(f), columns=["symbol", "date", "open", "high", "low", "close", "raw_close"])
        for f in files
    ]).sort(["symbol", "date"])
    dates = np.array(sorted(px["date"].unique().to_list()))
    pxmap = {}
    for sym, grp in px.group_by("symbol"):
        pxmap[sym[0]] = {d: (o, h, l, c, rc) for d, o, h, l, c, rc in
                         grp.select("date", "open", "high", "low", "close", "raw_close").iter_rows()}
    mkt = px.group_by("date").agg(
        pl.col("open").mean().alias("mo"), pl.col("close").mean().alias("mc"))
    mkt_o = dict(mkt.select("date", "mo").iter_rows())
    mkt_c = dict(mkt.select("date", "mc").iter_rows())
    return events, concepts, industries, dates, pxmap, mkt_o, mkt_c


def limit_rate(sym):
    if sym.endswith(".BJ"): return 0.30
    if sym[:3] in ("300", "301", "688", "689"): return 0.20
    return 0.10


def ot0_excess(pos, syms, direction, dates, pxmap, mkt_o, mkt_c, w=W):
    """T开盘买(剔涨停) -> T+w收盘 的方向校正超额；返回 None 表示无效"""
    t0, dw = dates[pos], dates[pos + w]
    prev_d = dates[pos - 1] if pos >= 1 else None
    buyable = []
    for s in syms:
        if t0 not in pxmap.get(s, {}): continue
        o, h, l, c, rc = pxmap[s][t0]
        if prev_d and prev_d in pxmap[s]:
            prc = pxmap[s][prev_d][4]
            if prc and rc > 0:
                if (o * rc / c) / prc - 1 >= limit_rate(s) - 0.005:
                    continue
        buyable.append(s)
    if len(buyable) < 5: return None
    pb = np.mean([pxmap[s][t0][0] for s in buyable])
    pe = np.mean([pxmap[s][dw][3] for s in buyable if dw in pxmap[s]])
    mb, me = mkt_o.get(t0), mkt_c.get(dw)
    if not (pb and pe and mb and me): return None
    return ((pe / pb - 1) - (me / mb - 1)) * direction * 100


def stat(label, v):
    v = np.asarray([x for x in v if x is not None and np.isfinite(x)])
    if len(v) < 2: return f"{label:<30} n={len(v)} 样本不足"
    t = v.mean() / (v.std(ddof=1) / np.sqrt(len(v))) if v.std() > 0 else 0
    return (f"{label:<30} n={len(v):>3} 均值 {v.mean():+.3f}% 中位 {np.median(v):+.3f}% "
            f"胜率 {(v>0).mean()*100:>4.0f}% t={t:+.2f}")


def main():
    events, concepts, industries, dates, pxmap, mkt_o, mkt_c = build()
    rng = np.random.default_rng(42)

    real = []
    pseudo = []
    meta = []
    for ev in events:
        pos = next((i for i, d in enumerate(dates) if str(d) >= ev["date"]), None)
        if pos is None or pos + W + 2 >= len(dates): continue
        syms = set()
        for name in ev["concepts"]:
            syms |= (concepts.get(name) or industries.get(name) or set())
        valid = [s for s in syms if dates[pos] in pxmap.get(s, {})]
        if len(valid) < 5: continue
        direction = ev["dir"]
        r = ot0_excess(pos, valid, direction, dates, pxmap, mkt_o, mkt_c, W)
        real.append(r)
        meta.append({"event": ev["name"], "date": ev["date"],
                     "conf": ev.get("conf", "medium"), "dir": direction, "r": r})
        # 伪事件：同概念组合同方向，随机日期(远离真实日>20交易日)
        for _ in range(10):
            cand = None
            for _try in range(30):
                p = int(rng.integers(1, len(dates) - W - 1))
                if abs(p - pos) > 20:
                    cand = p; break
            if cand is None: continue
            pseudo.append(ot0_excess(cand, valid, direction, dates, pxmap, mkt_o, mkt_c, W))

    md = pl.DataFrame(meta)
    hi_md = md.filter(pl.col("conf") == "high")
    hi_real = hi_md["r"].drop_nulls().to_numpy()
    all_real = md["r"].drop_nulls().to_numpy()
    pseudo_v = np.asarray([x for x in pseudo if x is not None and np.isfinite(x)])

    print("========== 真实事件 ot0 T+5 (剔涨停) ==========")
    print("  " + stat("高信心", hi_real))
    print("  " + stat("全部事件", all_real))
    print("========== 伪事件对照(同概念/随机日) ==========")
    print("  " + stat("伪事件", pseudo_v))
    tr = hi_real.mean() / (hi_real.std(ddof=1) / np.sqrt(len(hi_real)))
    pr = pseudo_v.mean() / (pseudo_v.std(ddof=1) / np.sqrt(len(pseudo_v)))
    print(f"  => 真实t={tr:+.2f} vs 伪t={pr:+.2f}; "
          f"真实胜率{(hi_real>0).mean()*100:.0f}% vs 伪{(pseudo_v>0).mean()*100:.0f}%")

    print("\n========== 去极值(高信心) ==========")
    v = np.sort(hi_real)
    for k in [0, 1, 2, 3]:
        t = v[k:len(v)-k] if k else v
        tt = t.mean() / (t.std(ddof=1)/np.sqrt(len(t))) if t.std()>0 else 0
        print(f"  去头尾{k}: n={len(t)} 均值 {t.mean():+.3f}% 中位 {np.median(t):+.3f}% "
              f"胜率 {(t>0).mean()*100:.0f}% t={tt:+.2f}")

    print("\n========== 分年份(高信心 ot0 T+5) ==========")
    md2 = md.with_columns(pl.col("date").str.slice(0, 4).alias("yr"))
    for yr, g in md2.filter(pl.col("conf") == "high").group_by("yr"):
        print("  " + stat(f"{yr[0]}", g["r"].drop_nulls().to_numpy()))

    print("\n========== 剔除特殊时期(高信心) ==========")
    md3 = md2.with_columns(pl.col("yr").cast(pl.Int32).alias("y"))
    for lab, mask in [
        ("剔除2015-16股灾", (pl.col("y") >= 2017)),
        ("剔除2020-21放水", ~((pl.col("y") >= 2020) & (pl.col("y") <= 2021))),
        ("仅2017-19+2022-25", (pl.col("y") <= 2019) | (pl.col("y") >= 2022)),
    ]:
        sub = md3.filter((pl.col("conf") == "high") & mask)["r"].drop_nulls().to_numpy()
        print("  " + stat(lab, sub))

    print("\n========== 成本敏感性(高信心, T+5持有) ==========")
    for cost in [0.0, 0.002, 0.004, 0.006]:
        net = hi_real - cost * 100
        print(f"  双边成本{cost*100:.1f}%: 均值 {net.mean():+.3f}% 胜率 {(net>0).mean()*100:.0f}%")


if __name__ == "__main__":
    main()
