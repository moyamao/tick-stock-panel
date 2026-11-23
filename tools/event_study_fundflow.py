"""盘前选行业 + 早盘资金确认策略回测。

用户设想链路：
  发现信息 -> 盘前筛出合适行业/概念 -> 09:40前观察 -> 有资金进入就买

实现：
  - 事件清单(event_list)已知, 映射到概念/行业成分 = "盘前筛出的行业"
  - T日 09:31~09:40 的1分钟数据观察资金流, 计算多种"资金进入"信号
  - 确认后 09:40 盘中买入(原始终价 * 复权因子投影到前复权, 与日线同口径)
  - 持有到 T+N 日收盘(前复权), 算相对全市场等权超额, 按 dir 校正

关键对照:
  - 无确认(全部成分09:40买) vs 资金确认(只买有资金流入的成分/事件)
  - 资金流入信号: 早盘涨幅(ret10) / 涨跌分钟成交额比(bull_amt_share)
    / 早盘量比(vr10, 相对前5日全天均额) / 组合(涨幅>阈值 & 量比>阈值)
  - 09:40买入已吃掉早盘涨幅, 检验"确认后的剩余上涨"是否还存在

分钟口径: 09:30竞价根, 09:31~09:40为前10分钟. 分钟价均原始价, 用
  日线 close/raw_close 作复权因子投影到前复权。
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
M1_DIR = ROOT / "data/kline_minute"
WINDOWS = [1, 5, 10]
M1_START = "09:31"   # 竞价根09:30后第一根
M1_BUY = "09:40"     # 观察10分钟后买入
M1_END = "09:40"


def limit_rate(sym):
    if sym.endswith(".BJ"): return 0.30
    if sym[:3] in ("300", "301", "688", "689"): return 0.20
    return 0.10


def load_minute(day):
    """返回当天分钟DataFrame(hm/open/close/amount/volume), 或None"""
    f = M1_DIR / f"date={day}" / "part.parquet"
    if not f.exists(): return None
    d = pl.read_parquet(str(f), columns=["symbol", "datetime", "open", "close", "volume", "amount"])
    d = d.with_columns(pl.col("datetime").dt.strftime("%H:%M").alias("hm"))
    return d


def main():
    events = json.loads((ROOT / "data/logs/event_list.json").read_text())
    concepts, industries = m.concept_maps()

    # 日线: 前复权close/raw_close(复权因子) + 前5日全天成交额(量比基准)
    files = sorted(m.ENRICHED.glob("date=*/part.parquet"))
    files = [f for f in files if f.parent.name[5:] >= "2014-11-01"]
    px = pl.concat([
        pl.read_parquet(str(f), columns=["symbol", "date", "open", "close", "raw_close", "amount"])
        for f in files
    ]).sort(["symbol", "date"])
    dates = np.array(sorted(px["date"].unique().to_list()))
    date_pos = {d: i for i, d in enumerate(dates)}
    # 复权因子 ratio = close/raw_close
    px = px.with_columns((pl.col("close") / pl.col("raw_close")).alias("ratio"))
    ratio_map, amt_map = {}, {}
    for sym, grp in px.group_by("symbol"):
        ratio_map[sym[0]] = {d: r for d, r in grp.select("date", "ratio").iter_rows()}
        amt_map[sym[0]] = {d: a for d, a in grp.select("date", "amount").iter_rows()}
    close_map = {}
    for sym, grp in px.group_by("symbol"):
        close_map[sym[0]] = {d: c for d, c in grp.select("date", "close").iter_rows()}
    # 全市场日线等权close基准
    mkt_c = dict(px.group_by("date").agg(pl.col("close").mean().alias("c")).select("date", "c").iter_rows())

    # 前5日全天均成交额(用于早盘量比, 只用过去数据)
    amt5_map = {}
    for sym, rmap in amt_map.items():
        ds = sorted(rmap.keys())
        amt5_map[sym] = {}
        arr = [rmap[d] for d in ds]
        for i, d in enumerate(ds):
            if i >= 5:
                amt5_map[sym][d] = float(np.mean(arr[i-5:i]))

    rows = []
    cache_m1 = {}
    for ev in events:
        pos = next((i for i, d in enumerate(dates) if str(d) >= ev["date"]), None)
        if pos is None or pos + max(WINDOWS) + 2 >= len(dates):
            continue
        t0 = dates[pos]
        day = str(t0)
        syms = set()
        for name in ev["concepts"]:
            syms |= (concepts.get(name) or industries.get(name) or set())
        valid = [s for s in syms if s in ratio_map and t0 in ratio_map[s]]
        if len(valid) < 5:
            continue
        if day not in cache_m1:
            cache_m1[day] = load_minute(day)
        m1 = cache_m1[day]
        if m1 is None:
            continue
        # 早盘窗口 09:31~09:40
        early = m1.filter((pl.col("hm") >= M1_START) & (pl.col("hm") <= M1_END))
        if early.height == 0:
            continue

        # 逐成分计算资金信号(09:40买价用原始close*ratio投影)
        sig = {}
        buy_px, buy_raw = {}, {}
        for s in valid:
            g = early.filter(pl.col("symbol") == s).sort("hm")
            if g.height < 5:
                continue
            o0 = g["close"][0]      # 09:31 close 代理开盘基准
            pb_raw = g["close"][-1]  # 09:40 close (原始)
            ratio = ratio_map[s].get(t0)
            if not ratio or not o0 or not pb_raw:
                continue
            ret10 = pb_raw / o0 - 1
            amt10 = float(g["amount"].sum())
            # 阳线分钟成交额占比(主动买入代理)
            up_amt = float(g.filter(pl.col("close") > pl.col("open"))["amount"].sum())
            bull = up_amt / amt10 if amt10 > 0 else 0.5
            # 早盘量比: 10分钟成交额 / (前5日全天均额 * 10/240)
            a5 = amt5_map[s].get(t0)
            vr10 = amt10 / (a5 * 10 / 240) if a5 and a5 > 0 else None
            # 开盘涨停剔除(买不进): 09:40价 vs 前收涨幅
            prev_d = dates[pos-1] if pos >= 1 else None
            buyable = True
            if prev_d and prev_d in close_map[s]:
                pc = close_map[s][prev_d] / ratio_map[s].get(prev_d, 1)  # 前收原始价
                if pc and pb_raw / pc - 1 >= limit_rate(s) - 0.005:
                    buyable = False
            sig[s] = {"ret10": ret10, "amt10": amt10, "bull": bull, "vr10": vr10,
                      "buyable": buyable}
            buy_px[s] = pb_raw * ratio   # 投影到前复权
            buy_raw[s] = pb_raw

        if len(sig) < 5:
            continue
        buyable_syms = [s for s in sig if sig[s]["buyable"]]
        if len(buyable_syms) < 5:
            continue

        rec = {"event": ev["name"], "date": ev["date"], "conf": ev.get("conf", "medium"),
               "dir": ev["dir"], "n": len(buyable_syms),
               "mkt_ret10": float(np.mean([sig[s]["ret10"] for s in buyable_syms]))}

        def port_ret(syms_sel, w):
            if len(syms_sel) < 3: return None
            dw = dates[pos + w]
            rs = []
            for s in syms_sel:
                if s in buy_px and dw in close_map[s]:
                    rs.append(close_map[s][dw] / buy_px[s] - 1)
            if not rs: return None
            mb = mkt_c.get(t0)
            me = mkt_c.get(dw)
            if not mb or not me: return None
            return (float(np.mean(rs)) - (me / mb - 1)) * ev["dir"] * 100

        # 各"资金确认"口径: 筛出符合的成分, 算09:40买->T+N超额
        def top_by(key, n, rev=True):
            ok = [s for s in buyable_syms if sig[s][key] is not None]
            return sorted(ok, key=lambda s: sig[s][key], reverse=rev)[:n]

        confirm_defs = {
            "all": buyable_syms,  # 无确认(对照)
            "up": [s for s in buyable_syms if sig[s]["ret10"] > 0],
            "up05": [s for s in buyable_syms if sig[s]["ret10"] > 0.005],
            "bull60": [s for s in buyable_syms if sig[s]["bull"] > 0.6],
            "vr15": [s for s in buyable_syms if sig[s]["vr10"] and sig[s]["vr10"] > 1.5],
            "up_vr": [s for s in buyable_syms if sig[s]["ret10"] > 0 and sig[s]["vr10"] and sig[s]["vr10"] > 1.2],
            # 精选: 盘前锁行业后, 早盘挑资金信号最强的top-N只
            "top5_bull": top_by("bull", 5),
            "top5_ret": top_by("ret10", 5),
            "top10_bull": top_by("bull", 10),
            "top10_ret": top_by("ret10", 10),
        }
        for tag, sel in confirm_defs.items():
            rec[f"n_{tag}"] = len(sel)
            for w in WINDOWS:
                rec[f"{tag}{w}"] = port_ret(sel, w) if len(sel) >= 3 else None
        rows.append(rec)
        if len(cache_m1) > 60:  # 控制内存
            cache_m1.clear()

    df = pl.DataFrame(rows)
    out = ROOT / "data/logs/event_fundflow.parquet"
    df.write_parquet(str(out))
    print(f"[info] 有效事件 {df.height}, 保存 {out}")

    def stat(label, sub, col):
        v = sub[col].drop_nulls().to_numpy()
        if len(v) < 2: return f"{label:<22} n={len(v)} 样本不足"
        t = v.mean() / (v.std(ddof=1) / np.sqrt(len(v))) if v.std() > 0 else 0
        return (f"{label:<22} n={len(v):>3} 均值 {v.mean():+.3f}% 中位 {np.median(v):+.3f}% "
                f"胜率 {(v>0).mean()*100:>4.0f}% t={t:+.2f}")

    hi = df.filter(pl.col("conf") == "high")
    for w in [1, 5]:
        print(f"\n========== T+{w} 各资金确认口径(高信心) ==========")
        for tag, desc in [("all", "无确认(09:40全买)"), ("up", "早盘上涨"),
                          ("up05", "早盘涨>0.5%"), ("bull60", "阳线额>60%"),
                          ("vr15", "量比>1.5"), ("up_vr", "上涨+放量"),
                          ("top5_bull", "精选top5阳线额"), ("top5_ret", "精选top5涨幅"),
                          ("top10_bull", "精选top10阳线额"), ("top10_ret", "精选top10涨幅")]:
            print("  " + stat(desc, hi, f"{tag}{w}"))
    print("\n========== 平均每个事件筛出成分数 ==========")
    for tag in ["all", "up", "up05", "bull60", "vr15", "up_vr", "top5_bull", "top10_bull"]:
        print(f"  {tag:<8} {hi[f'n_{tag}'].mean():.1f} 只")


if __name__ == "__main__":
    main()
