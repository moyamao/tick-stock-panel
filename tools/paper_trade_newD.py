"""新D口径 · 历史3个月逐日滚动模拟盘。

与回测的区别：真实模拟资金账户——每日收盘扫信号、下一交易日开盘挂单成交、
持仓实时盯止盈止损、资金/仓位约束、逐日净值曲线、完整决策日志与成交偏差。

账户规则：
    - 初始资金 100 万；单票满仓额度 = 总权益 / max_pos（默认最多3只同时持仓）
    - 信号：新D口径=周线深跌形态后连续2日温和放量(量1.2~2.0x)、涨0.5~4%、收阳；事件日=第2日收盘
    - 买入：事件日收盘确认 → 下一交易日开盘价成交；次日涨停则委托不成交（跳过）
    - 卖出：持仓期内(买入日次日起)触及 +10%止盈 / -8%止损 即按触发价成交；满5个交易日未触发按收盘价了结
    - 成本：滑点0.1%(双边) + 佣金0.03%(双边) + 印花税0.1%(卖出)
    - 每信号日最多开1仓；同日多信号按温和量比最接近1.5x者优先（保守排序，不追量能最猛的）

成交偏差核对：记录每个信号的「信号日收盘价」vs「实际买入价(次日开盘)」，量化跳空成本。

用法：
    ./backend/.venv/bin/python tools/paper_trade_newD.py
"""
from __future__ import annotations

import importlib.util
import json
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
START, END = date(2026, 9, 14), date(2026, 12, 14)
INIT_CASH = 1_000_000.0
MAX_POS = 3
TP, SL, HOLD = 0.10, -0.08, 5
SLIP, COMM, STAMP = 0.001, 0.0003, 0.001


def load_mod(name: str):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(name + ".py"))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


wp = load_mod("weekly_probe_breakout_study")
mild = load_mod("mild_volume_confirm")

NEWD = SimpleNamespace(m_vol_lo=1.2, m_vol_hi=2.0, m_ret_lo=0.005, m_ret_hi=0.04)


def main(tp: float | None = None, sl: float | None = None, hold: int | None = None,
         start: date | None = None, end: date | None = None,
         out_path: str | Path | None = None, write: bool = True,
         verbose: bool = True, _cache: dict | None = None) -> dict:
    """跑一轮模拟盘。tp/sl/hold/start/end 覆盖模块默认参数；write=False 只返回结果不落盘。"""
    tp = TP if tp is None else tp
    sl = SL if sl is None else sl
    hold = HOLD if hold is None else hold
    start = START if start is None else start
    end = END if end is None else end
    if _cache is None:
        df, wk = wp.build(wp.W)
    else:
        df, wk = _cache["df"], _cache["wk"]
    ev = mild.mild_events(df, wk, NEWD, wp.W)
    ev = ev.filter((pl.col("date") >= start) & (pl.col("date") <= end))

    # 行情索引：symbol -> {date_str: row}
    sub = df.filter((pl.col("date") >= start - timedelta(days=10)) & (pl.col("date") <= end))
    px: dict[str, dict[str, dict]] = {}
    for r in sub.iter_rows(named=True):
        px.setdefault(r["symbol"], {})[str(r["date"])] = r
    trade_days = sorted({str(r["date"]) for r in sub.iter_rows(named=True) if start <= r["date"] <= end})

    # 信号索引：date_str -> [signal]
    ev_by_day: dict[str, list[dict]] = {}
    for r in ev.iter_rows(named=True):
        ev_by_day.setdefault(str(r["date"]), []).append(r)

    cash = INIT_CASH
    positions: list[dict] = []       # 当前持仓
    trades: list[dict] = []          # 已了结交易
    orders: list[dict] = []          # 决策日志（信号/委托/成交/拒绝）
    equity_curve: list[dict] = []
    rejected_limit = 0
    rejected_full = 0

    def market_value(day: str) -> float:
        mv = 0.0
        for p in positions:
            row = px.get(p["symbol"], {}).get(day)
            if row:
                mv += p["shares"] * row["close"]
            else:
                mv += p["shares"] * p["entry"]  # 停牌按成本估值
        return mv

    pending: list[dict] = []  # 昨日收盘挂单，今日开盘执行

    for day in trade_days:
        # ── 0. 开盘：执行昨日挂单 ──
        for sig in pending:
            row = px.get(sig["symbol"], {}).get(day)
            if not row:
                orders.append({"date": day, "action": "拒单", "symbol": sig["symbol"],
                               "reason": "停牌无行情"})
                continue
            if (row["consecutive_limit_ups"] or 0) >= 1:
                rejected_limit += 1
                orders.append({"date": day, "action": "拒单", "symbol": sig["symbol"],
                               "reason": "开盘涨停买不进", "price": round(row["open"], 3)})
                continue
            if len(positions) >= MAX_POS:
                rejected_full += 1
                orders.append({"date": day, "action": "拒单", "symbol": sig["symbol"],
                               "reason": "持仓已满", "price": round(row["open"], 3)})
                continue
            equity = cash + market_value(day)
            budget = min(equity / MAX_POS, cash)
            bpx = row["open"] * (1 + SLIP)
            shares = int(budget / bpx / 100) * 100
            if shares >= 100:
                cost = shares * bpx * (1 + COMM)
                cash -= cost
                gap = row["open"] / float(sig["close"]) - 1
                positions.append({"symbol": sig["symbol"], "buy_date": day,
                                  "entry": bpx, "shares": shares, "cost": cost,
                                  "hold_days": 0, "sig_close": float(sig["close"]),
                                  "gap": gap})
                orders.append({"date": day, "action": "买入", "symbol": sig["symbol"],
                               "price": round(bpx, 3), "shares": shares,
                               "gap_pct": round(gap * 100, 2)})
        pending = []

        # ── 1. 持仓盯市：买入日次日起检查止盈止损 ──
        to_close = []
        for p in positions:
            row = px.get(p["symbol"], {}).get(day)
            if not row:
                continue  # 停牌
            if day == p["buy_date"]:
                continue  # T+1：买入当日不检查
            p["hold_days"] += 1  # 每个非买入交易日递增，按交易日计持仓
            tp_px, sl_px = p["entry"] * (1 + tp), p["entry"] * (1 + sl)
            exit_px, reason = None, None
            if row["low"] <= sl_px:
                exit_px, reason = min(row["open"], sl_px), "止损"
            elif row["high"] >= tp_px:
                exit_px, reason = max(row["open"], tp_px), "止盈"
            elif p["hold_days"] >= hold:
                exit_px, reason = row["close"], "到期"
            if exit_px is not None:
                proceeds = p["shares"] * exit_px * (1 - SLIP) * (1 - COMM - STAMP)
                pnl = proceeds - p["cost"]
                trades.append({
                    "symbol": p["symbol"], "buy_date": p["buy_date"], "sell_date": day,
                    "entry": round(p["entry"], 3), "exit": round(exit_px, 3),
                    "shares": p["shares"], "cost": round(p["cost"], 2),
                    "proceeds": round(proceeds, 2), "pnl": round(pnl, 2),
                    "pnl_pct": round(pnl / p["cost"] * 100, 2), "reason": reason,
                    "hold_days": p["hold_days"],
                    "gap": p["gap"], "sig_close": round(p["sig_close"], 3),
                })
                cash += proceeds
                to_close.append(p)
                orders.append({"date": day, "action": "卖出", "symbol": p["symbol"],
                                "price": round(exit_px, 3), "reason": reason,
                                "pnl_pct": round(pnl / p["cost"] * 100, 2)})
        for p in to_close:
            positions.remove(p)

        # ── 2. 收盘扫信号 → 挂单明日开盘执行 ──
        sigs = ev_by_day.get(day, [])
        if sigs:
            sigs_sorted = sorted(sigs, key=lambda s: abs(float(s["vol_ratio"]) - 1.5))
            sig = sigs_sorted[0]
            orders.append({"date": day, "action": "信号", "symbol": sig["symbol"],
                            "sig_close": round(float(sig["close"]), 3),
                            "vol_ratio": round(float(sig["vol_ratio"]), 2),
                            "drawdown": round(float(sig["w_drawdown"]), 3),
                            "wk_type": sig["wk_type"]})
            pending.append(sig)

        # ── 3. 每日收盘净值 ──
        eq = cash + market_value(day)
        equity_curve.append({"date": day, "equity": round(eq, 2),
                             "cash": round(cash, 2), "n_pos": len(positions),
                             "ret_pct": round((eq / INIT_CASH - 1) * 100, 2)})

    # 期末强制平仓估值已含在净值里；汇总
    final_eq = equity_curve[-1]["equity"] if equity_curve else INIT_CASH
    pnls = [t["pnl_pct"] for t in trades]
    wins = [p for p in pnls if p > 0]
    gaps = [p["gap"] for p in trades]
    summary = {
        "start": str(start), "end": str(end), "init_cash": INIT_CASH,
        "final_equity": final_eq, "total_return": round(final_eq / INIT_CASH - 1, 4),
        "n_trades": len(trades), "n_wins": len(wins),
        "win_rate": round(len(wins) / len(pnls), 4) if pnls else 0,
        "avg_pnl_pct": round(sum(pnls) / len(pnls), 2) if pnls else 0,
        "avg_gap_pct": round(sum(gaps) / len(gaps) * 100, 3) if gaps else 0,
        "max_gap_pct": round(max(gaps) * 100, 2) if gaps else 0,
        "min_gap_pct": round(min(gaps) * 100, 2) if gaps else 0,
        "rejected_limit": rejected_limit, "rejected_full": rejected_full,
        "n_signal_days": len(ev_by_day), "open_positions": len(positions),
        "params": {"START": str(start), "END": str(end),
                   "TP": tp, "SL": sl, "HOLD": hold, "MAX_POS": MAX_POS,
                   "SLIP": SLIP, "COMM": COMM, "STAMP": STAMP,
                   "NEWD": vars(NEWD)},
        "max_drawdown": round(min(
            (e["equity"] / max(q["equity"] for q in equity_curve[:i + 1]) - 1)
            for i, e in enumerate(equity_curve)), 4) if equity_curve else 0,
    }
    result = {"summary": summary, "trades": trades, "orders": orders,
              "equity": equity_curve}
    if write:
        out = Path(out_path) if out_path is not None else ROOT / "out" / "paper_trade_newD.json"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(result, ensure_ascii=False, indent=2, default=str),
                       encoding="utf-8")
    if verbose:
        print(json.dumps(summary, ensure_ascii=False, indent=2, default=str))
        if write:
            print(f"→ {out}")
    return result


if __name__ == "__main__":
    main()
