"""主线轮动策略回测报告生成器：读取多组回测 JSON，生成单文件 HTML。"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

REPORTS = [
    ("原始口径（追高 2~9.5%）", "mainline_switch_baseline.json", "#d9534f"),
    ("低吸 0~4% + 成交额选股", "sens_lowbuy.json", "#f0ad4e"),
    ("低吸 0~4% + 涨幅选股", "sens_lowbuy_rise.json", "#5cb85c"),
    ("低吸+涨幅·前半段 8/3-10/15", "oos_train.json", "#5bc0de"),
    ("低吸+涨幅·后半段 10/16-12/4", "oos_test.json", "#8a8a8a"),
    ("追高·后半段 10/16-12/4", "oos_test_chase.json", "#d9534f"),
]

SENS = [
    ("原始口径（追高 2~9.5%，10%止盈 -5%止损）", "mainline_switch_baseline.json"),
    ("追高 + 止损放宽 -8%", "sens_wideSL.json"),
    ("追高 + 止损收紧 -3%", "sens_tightSL.json"),
    ("追高 + 止盈收紧 5%", "sens_smallTP.json"),
    ("追高 + 按涨幅选股", "sens_pickRise.json"),
    ("追高 + 弱阈值 -1%", "sens_weak1.json"),
    ("★ 低吸 0~4% + 成交额选股", "sens_lowbuy.json"),
    ("低吸 0~4% + 止损 -8%", "sens_lowbuy_wideSL.json"),
    ("低吸 0~4% + 止盈 6%", "sens_lowbuy_smallTP.json"),
    ("低吸 0~4% + 弱阈值 -1%", "sens_lowbuy_weak1.json"),
    ("★★ 低吸 0~4% + 涨幅选股", "sens_lowbuy_rise.json"),
]


def pct(v: float, digits: int = 2) -> str:
    return f"{v * 100:+.{digits}f}%"


def equity_svg(paths: list[tuple[str, str, str]]) -> str:
    """画多策略净值曲线 SVG。"""
    w, h, pad = 720, 320, 40
    all_eq = []
    for _, fname, _ in paths:
        r = json.loads((ROOT / "out" / fname).read_text(encoding="utf-8"))
        all_eq.append([e["equity"] for e in r["equity"]])
    lo = min(min(v) for v in all_eq) - 0.05
    hi = max(max(v) for v in all_eq) + 0.05
    span = max(hi - lo, 0.01)
    n = max(len(v) for v in all_eq)
    def xy(i: int, v: float) -> str:
        return f"{pad + i / max(n - 1, 1) * (w - 2 * pad):.1f},{h - pad - (v - lo) / span * (h - 2 * pad):.1f}"
    parts = [f'<svg viewBox="0 0 {w} {h}" xmlns="http://www.w3.org/2000/svg" style="width:100%;max-width:720px">']
    parts.append(f'<rect x="0" y="0" width="{w}" height="{h}" fill="#fff"/>')
    for gv in [1.0, 1.25, 1.5, 1.75, 2.0]:
        if lo <= gv <= hi:
            y = h - pad - (gv - lo) / span * (h - 2 * pad)
            parts.append(f'<line x1="{pad}" y1="{y:.1f}" x2="{w-pad}" y2="{y:.1f}" stroke="#e0e0e0" stroke-dasharray="3,3"/>')
            parts.append(f'<text x="{pad-6}" y="{y+4:.1f}" text-anchor="end" font-size="11" fill="#888">{gv:.2f}</text>')
    for (label, fname, color), vals in zip(paths, all_eq):
        pts = " ".join(xy(i, v) for i, v in enumerate(vals))
        parts.append(f'<polyline points="{pts}" fill="none" stroke="{color}" stroke-width="2" opacity="0.9"/>')
    parts.append("</svg>")
    return "".join(parts)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=str(ROOT / "out" / "mainline_switch_report.html"))
    args = ap.parse_args()

    rows = ""
    for label, fname, color in REPORTS:
        r = json.loads((ROOT / "out" / fname).read_text(encoding="utf-8"))
        s = r["summary"]
        rows += (
            f'<tr><td><span class="dot" style="background:{color}"></span>{label}</td>'
            f'<td class="{"up" if s["total_return"]>0 else "down"}">{pct(s["total_return"])}</td>'
            f'<td class="down">{pct(s["max_drawdown"])}</td>'
            f'<td>{s["n_trades"]}</td><td>{pct(s["win_rate"],1)}</td>'
            f'<td>{s["profit_factor"]}</td></tr>'
        )

    sens_rows = ""
    for label, fname in SENS:
        r = json.loads((ROOT / "out" / fname).read_text(encoding="utf-8"))
        s = r["summary"]
        cls = "up" if s["total_return"] > 0 else "down"
        bcls = "背景对比" if "追高" in label and "低吸" not in label else ""
        sens_rows += (
            f'<tr class="{"sens-highlight" if "★" in label else ""}"><td>{label}</td>'
            f'<td class="{cls}">{pct(s["total_return"])}</td>'
            f'<td class="down">{pct(s["max_drawdown"])}</td>'
            f'<td>{s["n_trades"]}</td><td>{pct(s["win_rate"],1)}</td><td>{s["profit_factor"]}</td></tr>'
        )

    # 最优变体逐笔明细
    best = json.loads((ROOT / "out" / "sens_lowbuy_rise.json").read_text(encoding="utf-8"))
    trade_rows = "" .join(
        f'<tr><td>{t["buy_date"]}</td><td>{t["symbol"]}</td><td>{t["name"]}</td>'
        f'<td>{t["sector"]}</td><td>{t["buy_price"]:.2f}</td><td>{t["sell_date"]}</td>'
        f'<td>{t["sell_price"]:.2f}</td><td class="{"up" if t["pnl_pct"]>0 else "down"}">{t["pnl_pct"]:+.2f}%</td>'
        f'<td>{t["exit_reason"]}</td></tr>'
        for t in best["trades"]
    )

    bench = best["summary"]["benchmark"]
    html = f"""<!DOCTYPE html>
<html lang="zh-CN"><head><meta charset="UTF-8"><title>主线轮动策略回测报告</title>
<style>
body {{ font-family: -apple-system, 'PingFang SC', sans-serif; max-width: 1100px; margin: 0 auto; padding: 24px; color: #222; background: #fafafa; }}
h1 {{ font-size: 24px; border-bottom: 3px solid #333; padding-bottom: 10px; }}
h2 {{ font-size: 18px; margin-top: 32px; border-left: 4px solid #5cb85c; padding-left: 10px; }}
table {{ border-collapse: collapse; width: 100%; background: #fff; font-size: 13px; }}
th, td {{ border: 1px solid #ddd; padding: 7px 10px; text-align: left; }}
th {{ background: #f0f0f0; font-weight: 600; }}
.up {{ color: #d9534f; font-weight: 600; }}
.down {{ color: #3a8b3a; font-weight: 600; }}
.dot {{ display: inline-block; width: 10px; height: 10px; border-radius: 50%; margin-right: 8px; }}
.sens-highlight {{ background: #fffbe6; }}
.note {{ background: #fff8e1; border-left: 4px solid #f0ad4e; padding: 12px 16px; margin: 16px 0; }}
.key {{ background: #e8f5e9; border-left: 4px solid #4caf50; padding: 12px 16px; margin: 16px 0; }}
.warn {{ background: #ffebee; border-left: 4px solid #d9534f; padding: 12px 16px; margin: 16px 0; }}
ul {{ line-height: 1.8; }}
code {{ background: #eee; padding: 2px 6px; border-radius: 3px; }}
.small {{ font-size: 12px; color: #666; }}
</style></head><body>
<h1>主线轮动策略回测报告</h1>
<p class="small">回测区间 2026-08-03 ~ 2026-12-04（84 个交易日）· 数据源：5 分钟线（原始价口径）· 成本：佣金双边万 2.5 + 卖出印花税万 5 · 单票满仓 · T+1</p>

<h2>一、策略规则与量化口径</h2>
<table><tr><th>你的规则</th><th>回测实现</th></tr>
<tr><td>1. 10 点之前不卖持仓</td><td>所有卖出（止盈/止损/换股）最早 10:00 触发；买入当日受 T+1 约束不卖</td></tr>
<tr><td>2. 十点后判断主线，从「板块」找热点</td><td>10:00 用概念板块成分股涨幅中位数 + 涨停家数 + 昨日涨停梯队主线榜加权，取最热 3 个板块</td></tr>
<tr><td>3. 挑主线内熟悉的股/未涨停的买入</td><td>主线成分股中 10:00 涨幅在 [2%, 9.5%)、成交额 ≥5000 万、非 ST，按成交额取 Top1（「熟悉的股」无法回放，用流动性代理）</td></tr>
<tr><td>4. 次日弱就换、强就留</td><td>次日 10:00 判：当日翻绿 / 相对成本亏损超阈值 / 板块掉出热点 → 换股，否则留</td></tr>
<tr><td>5. 赚 10 个点止盈、亏 5 个点止损</td><td>持仓期 10:00 后 5 分钟 bar 最高/最低价触及即成交（跳空按开盘价，保守）</td></tr>
</table>

<h2>二、核心结论：原始口径大幅亏损</h2>
<table><tr><th>口径</th><th>总收益</th><th>最大回撤</th><th>交易笔数</th><th>胜率</th><th>盈亏比</th></tr>{rows}</table>
<div class="warn"><b>原始口径（追高 2~9.5%+成交额选股）：总收益 {pct(json.loads((ROOT/'out'/'mainline_switch_baseline.json').read_text())['summary']['total_return'])}，最大回撤 {pct(json.loads((ROOT/'out'/'mainline_switch_baseline.json').read_text())['summary']['max_drawdown'])}。</b>
同期沪深300 {pct(bench['000300.SH'])}、中证1000 {pct(bench['000852.SH'])}、上证指数 {pct(bench['000001.SH'])}。策略大幅跑输基准。</div>
<p>收益结构：止损 31 笔平均 -7.4%（含跳空滑点）、止盈 10 笔平均 +11.0%、当日翻绿 15 笔平均 -0.3%、板块转弱 21 笔平均 +1.8%。
<b>胜率 34%、平均盈利约 11%、平均亏损 7.4%，单笔期望为负</b>——这是「10 点已涨 2~9.5% 追高买入、次日回落」的典型特征。</p>

<h2>三、净值曲线</h2>
{equity_svg(REPORTS[:3])}
<p class="small">红线=原始追高口径 · 橙线=低吸成交额选股 · 绿线=低吸涨幅选股</p>

<h2>四、参数敏感性：唯一有效改动是「不追高」</h2>
<table><tr><th>口径</th><th>总收益</th><th>最大回撤</th><th>笔数</th><th>胜率</th><th>盈亏比</th></tr>{sens_rows}</table>
<div class="key"><b>发现：</b>止盈止损参数怎么调（-8%/-3%止损、5%/10%止盈）、弱阈值怎么调、选股怎么挑，只要买入涨幅门槛是 2~9.5%，结果都在 -56% ~ -67% 之间。
只有把买入门槛降到 <b>0~4%</b>（不追高），收益才显著改善；在低吸范围内再按<b>涨幅</b>而非成交额选股，总收益达到 +62.5%、回撤 -26.4%。</div>

<h2>五、样本外验证：+62% 高度依赖 8-9 月行情</h2>
<table><tr><th>区间</th><th>口径</th><th>总收益</th><th>最大回撤</th><th>胜率</th><th>盈亏比</th></tr>
<tr><td>前半段 8/3-10/15</td><td>低吸 0~4% + 涨幅选股</td><td class="up">+72.63%</td><td>-15.71%</td><td>55.6%</td><td>1.97</td></tr>
<tr><td>后半段 10/16-12/4</td><td>低吸 0~4% + 涨幅选股</td><td class="down">-9.44%</td><td>-23.88%</td><td>30.4%</td><td>2.13</td></tr>
<tr><td>后半段 10/16-12/4</td><td>原始追高口径</td><td class="down">-15.84%</td><td>-23.22%</td><td>40.9%</td><td>1.24</td></tr></table>
<div class="note"><b>如何解读：</b>低吸策略在两个区间都跑赢追高策略和基准，但 8-9 月贡献了绝大部分收益，10 月后转负。
盈亏比始终 &gt;1.9（截断亏损、让利润奔跑的逻辑成立），但后半段胜率跌到 30% 导致整体亏损。
<b>+62% 不能当承诺，只能说明「不追高 + 主线内选强势票」的方向相对更优。</b></div>

<h2>六、规则 1 的代价：10 点前不卖导致跳空止损无法执行</h2>
<p>典型单笔：神农种业 300189.SZ，9/11 以 7.45 买入，止损价 7.08（-5%）。9/14 开盘 9:35 的 5 分钟 bar 最低已到 6.76，
但按你的规则「10 点前不卖」，脚本到 10:00 才检查，此时价格已跌到 6.42，实际成交 <b>-13.83%</b>。
这类跳空止损在低吸版本中出现了 12 笔，平均 -7.5%，是 -51% 最大回撤的主要来源。</p>

<h2>七、方法论说明（重要）</h2>
<ul>
<li><b>数据口径：</b>分钟线是原始价、日线 enriched 是复权价，混用会算错涨幅；本回测昨收统一取前一日分钟线 15:00 收盘价，与买入价同口径。</li>
<li><b>数据缺口：</b>1 分钟线 10 月整月及 11 月上半月缺失，故全区间改用 5 分钟线（84 天全覆盖）；止盈止损用 5 分钟 bar 的 high/low，比 1 分钟线略粗糙。</li>
<li><b>未来函数防护：</b>盘中止盈止损卖出后当天不再买入（否则用 10:00 快照价回补是未来函数）；10:00 判强弱卖出后同价换股是同一决策点，合法。</li>
<li><b>概念成分快照：</b>来自 ext_gn_ths 当前快照回看历史，早年有归属漂移，本回测仅用近 4 个月影响较小。</li>
<li><b>「熟悉的股」无法回放：</b>用成交额（流动性）或涨幅（启动强度）代理，这是与你原意偏差最大的地方。</li>
<li><b>滑点：</b>仅计佣金和印花税，未计买卖价差和冲击成本；成交额 ≥5000 万的票冲击成本相对可控。</li>
</ul>

<h2>八、建议</h2>
<div class="key"><b>如果要试实盘：</b>
<ol>
<li>把买入门槛从「涨 2~9.5%」改成「<b>0~4% 或小幅低开</b>」——这是本次回测唯一被数据支持的改动；</li>
<li>在 0~4% 内优先选<b>涨幅更高的</b>（启动确认），而不是成交额最大的；</li>
<li>保留「赚 10 个点止盈、亏 5 个点止损」和「次日弱换强留」——盈亏比 &gt;1.9 说明这套退出逻辑有效；</li>
<li>接受「10 点前不卖」在跳空日的额外损失，或考虑把止损检查放宽到 9:45（会偏离你的原规则）；</li>
<li>先用小仓位跑 1-2 个月实盘验证，因为策略在 10 月后已经转负，样本外稳定性不足。</li>
</ol></div>

<h2>九、最优变体逐笔交易明细（低吸 0~4% + 涨幅选股）</h2>
<table><tr><th>买入日</th><th>代码</th><th>名称</th><th>板块</th><th>买入价</th><th>卖出日</th><th>卖出价</th><th>收益</th><th>退出原因</th></tr>{trade_rows}</table>

<p class="small">报告生成：tools/mainline_switch_report.py · 回测引擎：tools/mainline_switch_backtest.py · 所有参数可在回测脚本命令行调整</p>
</body></html>"""
    out = Path(args.out)
    out.write_text(html, encoding="utf-8")
    print(f"报告生成: {out} ({len(html)} 字符)")


if __name__ == "__main__":
    main()
