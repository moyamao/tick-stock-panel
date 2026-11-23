"""盘前已知场景：事件一早知道，T日开盘买入的可交易性检验。

此前 event_study_executable.py 的三种口径：
- ct  : T 收盘买（盘中/盘后才知消息，常已涨停买不到）
- ot1 : T+1 开盘买（迟到一天）
- ct1 : T+1 收盘买

本脚本补上用户设想的场景：消息在 T 日盘前/隔夜已公开（如政策、财报、
早间新闻），投资者在 T 日开盘就能买。这是"一早知道"下第一个可执行点。

新增口径：
- ot0      : T 日开盘买 -> T+w 日收盘（全部成分）
- ot0_buy  : T 日开盘买，但剔除开盘即涨停(买不进)的成分 -> T+w 收盘
- 另分解 T-1收盘->T开盘的"消息跳空"(盘前已知也吃不到) 与 T开盘->T收盘的"事件日日内"

价格用前复权(enriched open/close/high/low)，涨停判断用 raw_close 还原原始开盘价。
超额 = 概念组合收益 - 全市场等权收益(同时点)，按 dir 校正方向。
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
WINDOWS = [0, 1, 3, 5, 10, 20]  # w=0 表示 T开盘买->T收盘(事件日日内)


def limit_rate(sym: str) -> float:
    if sym.endswith(".BJ"):
        return 0.30
    if sym[:3] in ("300", "301", "688", "689"):
        return 0.20
    return 0.10


def main():
    events = json.loads((ROOT / "data/logs/event_list.json").read_text())
    concepts, industries = m.concept_maps()

    files = sorted(m.ENRICHED.glob("date=*/part.parquet"))
    files = [f for f in files if f.parent.name[5:] >= "2014-12-01"]
    px = pl.concat([
        pl.read_parquet(str(f), columns=["symbol", "date", "open", "high", "low", "close", "raw_close"])
        for f in files
    ]).sort(["symbol", "date"])
    dates = np.array(sorted(px["date"].unique().to_list()))
    date_pos = {d: i for i, d in enumerate(dates)}

    # 每只股票 {date: (open, high, low, close, raw_close)}
    pxmap: dict = {}
    for sym, grp in px.group_by("symbol"):
        pxmap[sym[0]] = {
            d: (o, h, l, c, rc) for d, o, h, l, c, rc in
            grp.select("date", "open", "high", "low", "close", "raw_close").iter_rows()
        }
    # 全市场等权 open/close 基准
    mkt = px.group_by("date").agg(
        pl.col("open").mean().alias("mo"), pl.col("close").mean().alias("mc")
    )
    mkt_o = dict(mkt.select("date", "mo").iter_rows())
    mkt_c = dict(mkt.select("date", "mc").iter_rows())

    def combo(d, field, syms):
        vals = [pxmap[s][d][field] for s in syms if d in pxmap.get(s, {})]
        return float(np.mean(vals)) if vals else None

    rows = []
    for ev in events:
        pos = next((i for i, d in enumerate(dates) if str(d) >= ev["date"]), None)
        if pos is None or pos + max(WINDOWS) + 2 >= len(dates):
            continue
        syms: set = set()
        for name in ev["concepts"]:
            syms |= (concepts.get(name) or industries.get(name) or set())
        t0 = dates[pos]
        valid = [s for s in syms if t0 in pxmap.get(s, {})]
        if len(valid) < 5:
            continue

        # ---- 判断 T 日开盘是否涨停(买不进) ----
        prev_d = dates[pos - 1] if pos >= 1 else None
        buyable = []
        for s in valid:
            o, h, l, c, rc = pxmap[s][t0]
            if not prev_d or prev_d not in pxmap[s]:
                buyable.append(s)  # 无前收数据则不判涨停，保留
                continue
            prev_rc = pxmap[s][prev_d][4]
            if not prev_rc or not rc or rc <= 0:
                buyable.append(s)
                continue
            raw_open = o * rc / c  # 还原原始开盘价
            chg = raw_open / prev_rc - 1
            if chg >= limit_rate(s) - 0.005:  # 开盘即涨停
                continue
            buyable.append(s)
        # 剔除涨停后若不足5只，整个事件跳过该口径
        buyable_ok = len(buyable) >= 5

        rec = {
            "event": ev["name"], "date": ev["date"], "conf": ev.get("conf", "medium"),
            "dir": ev["dir"], "n": len(valid), "n_buy": len(buyable),
            "open_limit_ratio": 1 - len(buyable) / len(valid),
        }

        # ---- 消息跳空：T-1收盘 -> T开盘（盘前已知也吃不到）----
        if prev_d is not None:
            c_prev = combo(prev_d, 4, valid)  # raw_close 均值仅用于比例，改用前复权close更稳
            c_prev = combo(prev_d, 3, valid)  # close(前复权)
            o0 = combo(t0, 0, valid)
            mc_prev, mo0 = mkt_c.get(prev_d), mkt_o.get(t0)
            if c_prev and o0 and mc_prev and mo0:
                rec["msg_gap"] = ((o0 / c_prev - 1) - (mo0 / mc_prev - 1)) * ev["dir"] * 100
            else:
                rec["msg_gap"] = None
        else:
            rec["msg_gap"] = None

        # ---- 各窗口收益 ----
        for w in WINDOWS:
            dw = dates[pos + w]
            # ot0: T开盘买 -> T+w收盘
            for tag, use_syms in [("ot0", valid), ("ot0_buy", buyable if buyable_ok else [])]:
                if not use_syms:
                    rec[f"{tag}{w}"] = None
                    continue
                pb, pe = combo(t0, 0, use_syms), combo(dw, 3, use_syms)
                mb, me = mkt_o.get(t0), mkt_c.get(dw)
                if pb and pe and mb and me:
                    rec[f"{tag}{w}"] = ((pe / pb - 1) - (me / mb - 1)) * ev["dir"] * 100
                else:
                    rec[f"{tag}{w}"] = None
            # ot1_buy: T+1开盘买(剔除T开盘涨停，作为对照)
            if w >= 1:
                t1 = dates[pos + 1]
                use = buyable if buyable_ok else []
                if use:
                    pb, pe = combo(t1, 0, use), combo(dw, 3, use)
                    mb, me = mkt_o.get(t1), mkt_c.get(dw)
                    if pb and pe and mb and me:
                        rec[f"ot1_buy{w}"] = ((pe / pb - 1) - (me / mb - 1)) * ev["dir"] * 100
                    else:
                        rec[f"ot1_buy{w}"] = None
                else:
                    rec[f"ot1_buy{w}"] = None
        rows.append(rec)

    df = pl.DataFrame(rows)
    out = ROOT / "data/logs/event_study_morning.parquet"
    df.write_parquet(str(out))
    print(f"[info] 有效事件 {df.height}, 保存 {out}")

    def stat(label, sub, col):
        v = sub[col].drop_nulls().to_numpy()
        if len(v) < 2:
            return f"{label:<26} n={len(v)} 样本不足"
        t = v.mean() / (v.std(ddof=1) / np.sqrt(len(v))) if v.std() > 0 else 0
        return (f"{label:<26} n={len(v):>3} 均值 {v.mean():+.3f}% 中位 {np.median(v):+.3f}% "
                f"胜率 {(v>0).mean()*100:>4.0f}% t={t:+.2f}")

    hi = df.filter(pl.col("conf") == "high")
    print("\n========== 涨停可买性 ==========")
    for name, sub in [("高信心", hi), ("全部", df)]:
        r = sub["open_limit_ratio"].drop_nulls()
        print(f"  {name}: 事件平均开盘涨停成分占比 {r.mean()*100:.1f}%, "
              f"完全无涨停可买的事件 {(r==0).mean()*100:.0f}%")

    print("\n========== 高信心组：各买入时点超额 ==========")
    for w in [0, 1, 5, 20]:
        print(f"  --- T+{w} ---")
        tags = [
            ("ot0", "T开盘买(全部)"),
            ("ot0_buy", "T开盘买(剔涨停)"),
        ]
        if w >= 1:
            tags.append(("ot1_buy", "T+1开盘买(剔涨停)"))
        for tag, desc in tags:
            print("    " + stat(desc, hi, f"{tag}{w}"))

    print("\n========== T日收益分解(高信心) ==========")
    print("  " + stat("消息跳空 T-1收->T开", hi, "msg_gap"))
    print("  " + stat("事件日日内 T开->T收", hi, "ot00"))
    print("  " + stat("T开盘买->T+5收", hi, "ot05"))

    print("\n========== ot0_buy 分窗口(高信心) ==========")
    for w in WINDOWS:
        print("  " + stat(f"ot0_buy T+{w}", hi, f"ot0_buy{w}"))


if __name__ == "__main__":
    main()
