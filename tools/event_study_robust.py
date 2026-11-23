"""事件研究稳健性检验：伪事件对照 + 显著性 + 事件日定义敏感性。

核心问题：事件后 +1% 超额，是真事件效应，还是概念成分的幸存者偏差？
方法：对每个真实事件，在同一年随机抽 20 个伪事件日，用【同一批概念成分】
     算同样的 T+1..T+N 超额。若伪事件也有类似收益 -> 是成分偏差而非事件效应。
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
WINDOWS = [1, 3, 5, 10, 20]
N_RANDOM = 20
SEED = 42


def main():
    events = json.loads((ROOT / "data/logs/event_list.json").read_text())
    concepts, industries = m.concept_maps()
    px = m.load_returns("2014-12-01")
    dates = np.array(sorted(px["date"].unique().to_list()))
    mkt = dict(px.group_by("date").agg(pl.col("ret").mean().alias("r")).select("date", "r").iter_rows())

    ret_by_sym: dict = {}
    for sym, grp in px.group_by("symbol"):
        ret_by_sym[sym[0]] = dict(grp.select("date", "ret").iter_rows())

    def calc_excess(pos: int, syms: set, w: int, direction: int):
        valid = [s for s in syms if dates[pos] in ret_by_sym.get(s, {})]
        if len(valid) < 5:
            return None
        cr, cm = 1.0, 1.0
        for k in range(1, w + 1):
            d = dates[pos + k]
            rs = [ret_by_sym[s][d] for s in valid if d in ret_by_sym[s]]
            if not rs:
                return None
            cr *= 1 + float(np.mean(rs))
            cm *= 1 + float(mkt.get(d, 0) or 0)
        return (cr - cm) * direction * 100

    rng = np.random.default_rng(SEED)
    real_rows, rand_rows = [], []

    for ev in events:
        pos = next((i for i, d in enumerate(dates) if str(d) >= ev["date"]), None)
        if pos is None or pos + max(WINDOWS) + 5 >= len(dates):
            continue
        syms: set = set()
        for name in ev["concepts"]:
            syms |= (concepts.get(name) or industries.get(name) or set())
        if len(syms) < 5:
            continue

        rec = {"event": ev["name"], "conf": ev.get("conf", "medium")}
        for w in WINDOWS:
            rec[f"w{w}"] = calc_excess(pos, syms, w, ev["dir"])
        real_rows.append(rec)

        # 同一年内的伪事件日（避开真实事件前后10天）
        yr = ev["date"][:4]
        year_pos = [i for i, d in enumerate(dates) if str(d)[:4] == yr and 10 <= i < len(dates) - max(WINDOWS) - 5]
        picked = rng.choice(year_pos, size=min(N_RANDOM, len(year_pos)), replace=False)
        for rp in picked:
            if abs(rp - pos) <= 10:
                continue
            rr = {}
            for w in WINDOWS:
                rr[f"w{w}"] = calc_excess(int(rp), syms, w, ev["dir"])
            rand_rows.append(rr)

    real = pl.DataFrame(real_rows)
    rand = pl.DataFrame(rand_rows)
    print(f"[info] 真实事件 {real.height}, 伪事件 {rand.height}")

    print("\n========== 真实 vs 伪事件（方向校正超额）==========")
    print(f"{'窗口':<6}{'真实均值':>10}{'伪事件均值':>12}{'真实中位数':>12}{'伪中位':>10}{'真实胜率':>10}{'伪胜率':>9}")
    for w in WINDOWS:
        c = f"w{w}"
        rv = real[c].drop_nulls().to_numpy()
        pv = rand[c].drop_nulls().to_numpy()
        print(f"T+{w:<4}{rv.mean():>+10.3f}{pv.mean():>+12.3f}{np.median(rv):>+12.3f}"
              f"{np.median(pv):>+10.3f}{(rv>0).mean()*100:>9.0f}%{(pv>0).mean()*100:>8.0f}%")

    print("\n========== 高信心真实事件 t 检验 ==========")
    hi = real.filter(pl.col("conf") == "high")
    for w in WINDOWS:
        rv = hi[f"w{w}"].drop_nulls().to_numpy()
        pv = rand[f"w{w}"].drop_nulls().to_numpy()
        if len(rv) < 2:
            continue
        t = rv.mean() / (rv.std(ddof=1) / np.sqrt(len(rv))) if rv.std() > 0 else 0
        # 真实均值相对伪事件分布的位置
        z = (rv.mean() - pv.mean()) / (pv.std(ddof=1) / np.sqrt(len(pv))) if pv.std() > 0 else 0
        print(f"  T+{w:>2}: 真实 {rv.mean():+.3f}%  t={t:+.2f}  "
              f"相对伪事件 z={z:+.2f}  (伪事件 std={pv.std():.2f}%)")

    print("\n========== 真实事件按年份 ==========")
    for yr in ["2015", "2016", "2017", "2018", "2019", "2020", "2021", "2022", "2023", "2024", "2025"]:
        sub = real.filter(pl.col("event").is_in([e["name"] for e in events if e["date"][:4] == yr]))
        if sub.height == 0:
            continue
        v5 = sub["w5"].drop_nulls().to_numpy()
        v20 = sub["w20"].drop_nulls().to_numpy()
        print(f"  {yr}: n={sub.height:<2} T+5 {v5.mean():+.2f}% (胜率{(v5>0).mean()*100:.0f}%)  "
              f"T+20 {v20.mean():+.2f}%")


if __name__ == "__main__":
    main()
