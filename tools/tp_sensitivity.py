"""新D模拟盘 · 止盈/持有期/止损敏感性网格。

复用 paper_trade_newD.main()，逐组合跑完整账户级模拟（100万、最多3只、
收盘挂单次日开盘成交、T+1、涨停跳过、0.36%成本）。

重点回答：+20% 止盈在 5 日持有期内是否根本触发不了（≈ 等于不设止盈），
以及把持有期拉长后「让利润奔跑」是否成立。

用法：
    ./backend/.venv/bin/python tools/tp_sensitivity.py
"""
from __future__ import annotations

import importlib.util
import json
import statistics
import time
from collections import Counter
from datetime import timedelta
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parents[1]


def load(name):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(name + ".py"))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


pt = load("paper_trade_newD")
wp = load("weekly_probe_breakout_study")

# TP 0.99 ≈ 不设止盈（5日内不可能翻倍）；HOLD 为交易日数
TPS = [0.10, 0.15, 0.20, 0.30, 0.99]
HOLDS = [5, 10, 20]
SLS = [-0.05, -0.08, -0.12]


def brief(r: dict) -> dict:
    s, tr = r["summary"], r["trades"]
    reasons = Counter(t["reason"] for t in tr)
    by_reason = {}
    for k in ["止盈", "止损", "到期"]:
        x = [t["pnl_pct"] for t in tr if t["reason"] == k]
        by_reason[k] = {"n": len(x), "mean": round(statistics.mean(x), 2) if x else 0}
    return {
        "tp": s["params"]["TP"], "sl": s["params"]["SL"], "hold": s["params"]["HOLD"],
        "total_return": s["total_return"], "final_equity": s["final_equity"],
        "n_trades": s["n_trades"], "win_rate": s["win_rate"],
        "avg_pnl_pct": s["avg_pnl_pct"], "max_drawdown": s["max_drawdown"],
        "n_signal_days": s["n_signal_days"], "rejected_full": s["rejected_full"],
        "open_positions": s["open_positions"],
        "reasons": dict(reasons), "by_reason": by_reason,
        "avg_hold_days": round(statistics.mean([t["hold_days"] for t in tr]), 1) if tr else 0,
        "equity": [{"date": e["date"], "ret_pct": e["ret_pct"]} for e in r["equity"]],
        "trades": tr,
    }


def main() -> None:
    t0 = time.time()
    cache = {"df": None, "wk": None}
    df, wk = wp.build(wp.W)
    cache = {"df": df, "wk": wk}
    grid, detail = [], {}

    for hold in HOLDS:
        for tp in TPS:
            r = pt.main(tp=tp, hold=hold, write=False, verbose=False, _cache=cache)
            b = brief(r)
            grid.append(b)
            key = f"tp{int(tp * 100)}_h{hold}"
            detail[key] = b
            print(f"TP={tp * 100:>5.0f}% HOLD={hold:>2} 收益{b['total_return'] * 100:>+7.2f}% "
                  f"胜率{b['win_rate'] * 100:>5.1f}% 均{b['avg_pnl_pct']:>+6.2f}% "
                  f"回撤{b['max_drawdown'] * 100:>6.2f}% "
                  f"止盈{b['reasons'].get('止盈', 0):>2} 止损{b['reasons'].get('止损', 0):>2} "
                  f"到期{b['reasons'].get('到期', 0):>2} 持仓{b['open_positions']}")

    # 止损敏感性：只在 HOLD=5、TP=10%/20% 下扫
    sl_grid = []
    for tp in [0.10, 0.20]:
        for sl in SLS:
            r = pt.main(tp=tp, sl=sl, hold=5, write=False, verbose=False, _cache=cache)
            b = brief(r)
            sl_grid.append(b)
            print(f"TP={tp * 100:>5.0f}% SL={sl * 100:>5.0f}% 收益{b['total_return'] * 100:>+7.2f}% "
                  f"胜率{b['win_rate'] * 100:>5.1f}% 止损{b['reasons'].get('止损', 0)}")

    # 细扫止盈位（HOLD=5），定位峰值；样本仅12笔，仅作敏感性不作参数优选
    fine = []
    for tp in [0.06, 0.08, 0.10, 0.12, 0.14, 0.15]:
        r = pt.main(tp=tp, hold=5, write=False, verbose=False, _cache=cache)
        b = brief(r)
        fine.append(b)
        print(f"细扫 TP={tp * 100:>4.0f}% 收益{b['total_return'] * 100:>+7.2f}% "
              f"胜率{b['win_rate'] * 100:>5.1f}% 止盈{b['reasons'].get('止盈', 0)}")

    # 12笔在买入后5个交易日内的最大有利偏移(MFE)：验证 +20% 是否够得着
    sub = df.filter((pl.col("date") >= pt.START - timedelta(days=10))
                    & (pl.col("date") <= pt.END))
    days = sorted({str(x) for x in sub["date"].to_list()})
    by = {(r["symbol"], str(r["date"])): r for r in sub.iter_rows(named=True)}
    mfe = []
    for t in detail["tp20_h5"]["trades"]:
        i = days.index(t["buy_date"])
        hs = [by[(t["symbol"], d)]["high"] for d in days[i + 1:i + 6]
              if (t["symbol"], d) in by]
        mfe.append({"symbol": t["symbol"], "buy_date": t["buy_date"],
                    "mfe_pct": round((max(hs) / t["entry"] - 1) * 100, 2) if hs else None,
                    "final_pnl_pct": t["pnl_pct"], "reason": t["reason"]})
    print("MFE(5日内最大涨幅):", sorted(x["mfe_pct"] for x in mfe if x["mfe_pct"] is not None))

    out = ROOT / "out" / "tp_sensitivity.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps({"grid": grid, "sl_grid": sl_grid, "detail": detail,
                               "fine": fine, "mfe": mfe,
                               "meta": {"TPS": TPS, "HOLDS": HOLDS, "SLS": SLS,
                                        "elapsed_sec": round(time.time() - t0, 1)}},
                              ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    print(f"→ {out}  ({round(time.time() - t0, 1)}s)")


if __name__ == "__main__":
    main()
