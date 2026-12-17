"""新D模拟盘 · 止盈参数敏感性报告（回答「止盈设为20%会怎样」）。"""
from __future__ import annotations

import json
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
R = json.loads((ROOT / "out" / "tp_sensitivity.json").read_text(encoding="utf-8"))
GRID, SLG, FINE, MFE, DET = R["grid"], R["sl_grid"], R["fine"], R["mfe"], R["detail"]
A, B = DET["tp10_h5"], DET["tp20_h5"]


def p(v, d=2, sign=True):
    return "—" if v is None else (f"{v*100:+.{d}f}%" if sign else f"{v*100:.{d}f}%")


def cls(v):
    return "good" if v > 0 else "bad" if v < 0 else ""


CSS = """:root { --bg:#f7f8fa; --card:#fff; --ink:#1a1d24; --sub:#5b6472; --line:#e3e7ed; --red:#c62828; --green:#1b7a43; --blue:#1f5fa8; --amber:#b26a00; }
* { box-sizing:border-box; }
body { margin:0; background:var(--bg); color:var(--ink); font-family:-apple-system,BlinkMacSystemFont,"PingFang SC","Microsoft YaHei",sans-serif; font-size:14px; line-height:1.7; }
.wrap { max-width:1160px; margin:0 auto; padding:30px 24px 60px; }
h1 { font-size:24px; font-weight:700; margin:0 0 8px; }
h2 { font-size:18px; font-weight:600; margin:34px 0 14px; padding-left:10px; border-left:3px solid var(--blue); }
.lead { color:var(--sub); margin:0 0 8px; }
.card { background:var(--card); border:1px solid var(--line); border-radius:10px; padding:18px 20px; margin:14px 0; }
.hero { border-left:4px solid var(--amber); }
.good { color:var(--red); font-weight:600; }
.bad { color:var(--green); font-weight:600; }
.sub { color:var(--sub); font-size:12px; }
.scroll { overflow-x:auto; }
table { border-collapse:collapse; width:100%; background:var(--card); font-size:13px; }
th,td { border:1px solid var(--line); padding:6px 9px; text-align:center; }
th { background:#eef2f7; font-weight:600; color:var(--sub); }
tr.hl td { background:#fff6e8; font-weight:600; }
tr.hl2 td { background:#eaf3ff; font-weight:600; }
.kv { display:grid; grid-template-columns:repeat(auto-fit,minmax(150px,1fr)); gap:12px; margin:8px 0; }
.kv div { background:#f4f6f9; border-radius:8px; padding:10px 12px; }
.kv b { display:block; font-size:19px; margin-top:3px; }
ul { margin:8px 0 0 18px; padding:0; } li { margin:5px 0; }
.legend { font-size:12px; color:var(--sub); margin:8px 0 0; }
.legend i { display:inline-block; width:18px; height:3px; vertical-align:middle; margin:0 5px 0 14px; }
"""

# ── 双资金曲线 ──
W, H, PAD = 1080, 320, 46
va = [e["ret_pct"] for e in A["equity"]]
vb = [e["ret_pct"] for e in B["equity"]]
lo, hi = min(va + vb + [0]) - 1.0, max(va + vb + [0]) + 1.0
n = max(len(va), len(vb))


def xy(i, v):
    return (PAD + (W - 2 * PAD) * i / max(1, n - 1),
            PAD + (H - 2 * PAD) * (1 - (v - lo) / (hi - lo)))


def poly(vals, color, width=2):
    pts = " ".join(f"{xy(i,v)[0]:.1f},{xy(i,v)[1]:.1f}" for i, v in enumerate(vals))
    return f"<polyline points='{pts}' fill='none' stroke='{color}' stroke-width='{width}'/>"


grid = ""
for gv in range(-25, 5, 5):
    if lo <= gv <= hi:
        y = round(xy(0, gv)[1], 1)
        grid += (f"<line x1='{PAD}' y1='{y}' x2='{W-PAD}' y2='{y}' stroke='#e3e7ed' stroke-dasharray='3 3'/>"
                 f"<text x='{PAD-6}' y='{y+4}' text-anchor='end' font-size='10' fill='#5b6472'>{gv}%</text>")
dates = [e["date"] for e in A["equity"]]
for i in [0, len(dates) // 3, 2 * len(dates) // 3, len(dates) - 1]:
    x = round(xy(i, 0)[0], 1)
    grid += f"<text x='{x}' y='{H-14}' text-anchor='middle' font-size='10' fill='#5b6472'>{dates[i][5:]}</text>"
svg = (f"<svg viewBox='0 0 {W} {H}' width='100%' style='background:#fff;border-radius:8px'>"
       f"{grid}{poly(vb, '#1b7a43')}{poly(va, '#c62828')}</svg>")

# ── 网格表 ──
grid_rows = ""
for g in GRID:
    hl = (' class="hl"' if g["tp"] == 0.10 and g["hold"] == 5
          else ' class="hl2"' if g["tp"] == 0.20 and g["hold"] == 5 else "")
    grid_rows += (
        f"<tr{hl}><td>{p(g['tp'],0,False)}</td><td>{g['hold']}</td>"
        f"<td class='{cls(g['total_return'])}'>{p(g['total_return'])}</td>"
        f"<td>{p(g['win_rate'],1,False)}</td><td class='{cls(g['avg_pnl_pct']/100)}'>{g['avg_pnl_pct']:+.2f}%</td>"
        f"<td class='bad'>{p(g['max_drawdown'])}</td><td>{g['n_trades']}</td>"
        f"<td>{g['reasons'].get('止盈',0)} / {g['reasons'].get('止损',0)} / {g['reasons'].get('到期',0)}</td>"
        f"<td>{g['avg_hold_days']}</td></tr>")

# ── 逐笔对照 ──
ka = {(t["symbol"], t["buy_date"]): t for t in A["trades"]}
kb = {(t["symbol"], t["buy_date"]): t for t in B["trades"]}
cmp_rows = ""
for k in sorted(ka):
    x, y = ka[k], kb.get(k)
    if not y:
        continue
    d = y["pnl_pct"] - x["pnl_pct"]
    cmp_rows += (
        f"<tr><td>{k[1]}</td><td>{k[0]}</td><td>{x['reason']}</td>"
        f"<td class='{cls(x['pnl_pct']/100)}'>{x['pnl_pct']:+.2f}%</td>"
        f"<td>{y['reason']}</td><td class='{cls(y['pnl_pct']/100)}'>{y['pnl_pct']:+.2f}%</td>"
        f"<td class='{cls(d/100)}'><b>{d:+.2f}</b></td><td>{x['hold_days']} → {y['hold_days']}</td></tr>")

# ── MFE ──
mfe_rows = ""
for m in sorted(MFE, key=lambda z: -(z["mfe_pct"] or -99)):
    mfe_rows += (f"<tr><td>{m['buy_date']}</td><td>{m['symbol']}</td>"
                 f"<td>{m['mfe_pct']:+.2f}%</td>"
                 f"<td class='{cls(m['final_pnl_pct']/100)}'>{m['final_pnl_pct']:+.2f}%</td>"
                 f"<td>{m['reason']}</td></tr>")
max_mfe = max(m["mfe_pct"] for m in MFE if m["mfe_pct"] is not None)
n_ge10 = sum(1 for m in MFE if (m["mfe_pct"] or 0) >= 10)
n_ge20 = sum(1 for m in MFE if (m["mfe_pct"] or 0) >= 20)

# ── 细扫 / 止损 ──
fine_rows = "".join(
    f"<tr><td>{p(f['tp'],0,False)}</td><td class='{cls(f['total_return'])}'>{p(f['total_return'])}</td>"
    f"<td>{p(f['win_rate'],1,False)}</td><td>{f['reasons'].get('止盈',0)}</td>"
    f"<td>{f['reasons'].get('止损',0)}</td><td>{f['reasons'].get('到期',0)}</td></tr>" for f in FINE)
sl_rows = "".join(
    f"<tr><td>{p(s['tp'],0,False)}</td><td>{p(s['sl'],0)}</td>"
    f"<td class='{cls(s['total_return'])}'>{p(s['total_return'])}</td>"
    f"<td>{p(s['win_rate'],1,False)}</td><td>{s['reasons'].get('止损',0)}</td></tr>" for s in SLG)

tp20_by_reason = B["by_reason"]
tp10_by_reason = A["by_reason"]

HTML = f"""<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>新D模拟盘 · 止盈设为20%的对照验证</title>
<style>{CSS}</style></head><body><div class="wrap">

<h1>止盈设为 20% 会怎样？新D模拟盘参数对照</h1>
<p class="lead">同一账户规则、同一12笔信号、同一成交价与成本，只改止盈阈值（并附带持有期/止损网格）。
基准 = +10% 止盈 / -8% 止损 / 持有5日。区间 2026-09-14 ~ 12-14，60个交易日。</p>

<div class="card hero">
<b>直接回答：把止盈从 +10% 抬到 +20%，3个月收益从 -1.41% 恶化到 -7.01%（多亏 5.60 个百分点）</b>
<div class="kv" style="margin-top:12px">
<div>+10% 止盈 <b class="bad">-1.41%</b><span class="sub">期末 985,939 · 胜率 41.7%</span></div>
<div>+20% 止盈 <b class="bad">-7.01%</b><span class="sub">期末 {B['final_equity']:,.0f} · 胜率 41.7%</span></div>
<div>止盈触发次数 <b>3 → 0</b><span class="sub">+20% 在5日内一次都没摸到</span></div>
<div>最大回撤 <b class="bad">-7.97% → -9.50%</b><span class="sub">按日净值</span></div>
</div>
<p style="margin:12px 0 0">原因不是"止盈设高了少赚几笔"，而是 <b>+20% 止盈在5日持有期内等于完全不设止盈</b>：
12笔里5日内最大涨幅最高仅 {max_mfe:+.2f}%，够到 +10% 的只有 {n_ge10} 笔、够到 +20% 的 {n_ge20} 笔。
原本3笔 +10.78% 的止盈单被迫持有到期，其中两笔利润回吐 -7.20 和 -11.44 个百分点。</p>
</div>

<h2>一、两条资金曲线</h2>
<div class="card">{svg}
<p class="legend"><i style="background:#c62828"></i>+10% 止盈（基准）<i style="background:#1b7a43"></i>+20% 止盈
　纵轴=相对初始100万的累计收益，横轴=交易日。</p>
<p class="sub" style="margin:8px 0 0">绿线在11月上旬后明显拉开差距：那正是3笔止盈单没有及时兑现、随后利润回吐的时段。</p>
</div>

<h2>二、完整网格：止盈 × 持有期（15组）</h2>
<div class="scroll"><table>
<tr><th>止盈</th><th>持有日</th><th>总收益</th><th>胜率</th><th>平均单笔</th><th>最大回撤</th><th>成交笔数</th><th>止盈/止损/到期</th><th>平均持有日</th></tr>
{grid_rows}
</table></div>
<p class="sub" style="margin:8px 0 0">高亮行 = 原基准（+10%/5日）。止盈 ≥15% 时三组持有期结果完全相同（+20%/+30%/不设止盈也彼此相同），因为止盈从未触发。
持有期拉长会占用仓位、改变后续可成交信号，因此这组对照混合了资金占用效应，不能单独归因于止盈。</p>

<h2>三、机理：12笔逐笔对照（+10% vs +20%）</h2>
<div class="scroll"><table>
<tr><th>买入日</th><th>代码</th><th>基准退出</th><th>基准收益</th><th>+20%退出</th><th>+20%收益</th><th>差异(pct)</th><th>持有日</th></tr>
{cmp_rows}
</table></div>
<div class="card">
<p style="margin:0 0 8px"><b>只有3笔发生变化，全部是原来的止盈单：</b></p>
<ul>
<li>603887.SH（11/06买）：+12.92% → +1.48%，<b class="bad">回吐 -11.44</b>（第1日就摸到止盈，之后一路回落）</li>
<li>002192.SZ（11/05买）：+9.71% → +2.51%，<b class="bad">回吐 -7.20</b></li>
<li>600707.SH（09/18买）：+9.71% → +9.80%，基本持平（+0.09）</li>
</ul>
<p class="sub" style="margin:10px 0 0">合计 -18.55 个百分点的单笔收益差，按每笔 1/3 仓位折算到账户约 -5.6pct，与实际差距一致。
其余9笔（5止损 + 4到期）退出价与收益完全不变——<b>新D信号没有持续动能，冲高后普遍回落，及时兑现比"让利润奔跑"更重要</b>。</p>
</div>

<h2>四、5日内最大有利涨幅（MFE）：+20% 够不着</h2>
<div class="scroll"><table>
<tr><th>买入日</th><th>代码</th><th>持有期最高涨幅</th><th>+20%口径最终收益</th><th>退出原因</th></tr>
{mfe_rows}
</table></div>
<p class="sub" style="margin:8px 0 0">按买入后5个交易日内最高价 / 实际买入价计算（假设一直持有到第5日）。
最高仅 {max_mfe:+.2f}%，仅 {n_ge10} 笔达到 +10%，{n_ge20} 笔达到 +20%。
本组含多只创业板标的（日涨幅上限20%），5个交易日理论空间充足，但信号实际走不出来。</p>

<h2>五、细扫止盈位与止损敏感性</h2>
<div class="card"><b>止盈位细扫（持有5日、止损-8%）</b>
<div class="scroll"><table style="margin-top:8px">
<tr><th>止盈</th><th>总收益</th><th>胜率</th><th>止盈</th><th>止损</th><th>到期</th></tr>
{fine_rows}
</table></div>
<p class="sub" style="margin:8px 0 0">峰值恰好在 +10%（-1.41%），往上往下都更差：太低（+6%）把小波动就兑现掉、错过后续涨幅；太高（≥14%）等于不设止盈。
<b>但只有12笔样本，这个"峰值"高度可能是过拟合，不能当作参数优选结论。</b></p></div>
<div class="card"><b>止损敏感性（持有5日）</b>
<div class="scroll"><table style="margin-top:8px">
<tr><th>止盈</th><th>止损</th><th>总收益</th><th>胜率</th><th>止损次数</th></tr>
{sl_rows}
</table></div>
<p class="sub" style="margin:8px 0 0">收紧止损到 -5% 时基准口径改善到 -0.32%（最佳组合），+20% 口径也改善到 -6.10%，
但<b>两个口径的差距始终在 5.6~5.8 个百分点</b>——"止盈设20%更差"这个结论不依赖止损参数。</p></div>

<h2>六、结论与建议</h2>
<div class="card"><ul>
<li><b>+20% 止盈不可取</b>：在5日持有期内从未触发，等价于取消止盈，把 -1.41% 变成 -7.01%，回撤也从 -7.97% 扩到 -9.50%。</li>
<li><b>"让利润奔跑"在这套信号上不成立</b>：把持有期拉到10/20日同样更差（+20%/20日 -23.13%、胜率0%），因为信号本身是短脉冲、缺乏趋势延续性。</li>
<li><b>不要把细扫峰值当结论</b>：+10% 看起来最优，但12笔样本支撑不了参数优选；+10%/−8%/5日只是"当前样本下最不坏"的一组。</li>
<li><b>仍不建议上真金</b>：本轮只是排除了一个错误的参数方向，并未找到正期望。上一轮提出的「拉长到6-12个月验证」「移动止盈替代固定止盈」仍是要做的两件事——尤其移动止盈更符合"冲高回落"的特征，值得优先试。</li>
</ul></div>

<p class="sub" style="margin-top:30px">生成时间：2026-12-14 · 脚本：tools/tp_sensitivity.py / tools/paper_trade_newD.py ·
数据：本地日线，事件日无前视，含0.36%成本与滑点。模拟盘不代表未来收益，不构成投资建议。</p>
</div></body></html>"""

out = ROOT / "out" / "tp_sensitivity_report.html"
out.write_text(HTML, encoding="utf-8")
print(f"→ {out}  ({len(HTML)} bytes)")
