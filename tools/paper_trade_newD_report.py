"""生成新D三个月滚动模拟盘报告。"""
from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
R = json.loads((ROOT / "out" / "paper_trade_newD.json").read_text(encoding="utf-8"))
S, TR, ORD, EQ = R["summary"], R["trades"], R["orders"], R["equity"]


def pct(v, d=2):
    return "—" if v is None else f"{v*100:+.{d}f}%"


def cls(v):
    return "good" if v >= 0 else "bad" if v < 0 else ""


# 资金曲线 SVG
W, H, PAD = 1080, 300, 44
vals = [e["equity"] for e in EQ]
lo, hi = min(vals) * 0.997, max(vals) * 1.003
span = hi - lo or 1
n = len(vals)


def xy(i, v):
    x = PAD + (W - 2 * PAD) * i / max(1, len(vals) - 1)
    y = PAD + (H - 2 * PAD) * (1 - (v - lo) / span)
    return x, y


pts = " ".join(f"{xy(i,v)[0]:.1f},{xy(i,v)[1]:.1f}" for i, v in enumerate(vals))
# 基准线(100万)
y100 = round(PAD + (hi - 1_000_000) / (hi - lo) * (H - 2 * PAD), 1)
grid = ""
for pctv in [-0.02, -0.01, 0, 0.01]:
    v = 1_000_000 * (1 + pctv)
    y = round(PAD + (hi - v) / (hi - lo) * (H - 2 * PAD), 1)
    grid += f"<line x1='{PAD}' y1='{y}' x2='{W-PAD}' y2='{y}' stroke='#e3e7ed' stroke-dasharray='3 3'/>"
    grid += f"<text x='{PAD-6}' y='{y+4}' text-anchor='end' font-size='10' fill='#5b6472'>{pctv*100:+.0f}%</text>"

# 权益曲线下填充区域
area_pts = f"{PAD},{H-PAD} " + pts + f" {W-PAD},{H-PAD}"
svg = f"""<svg viewBox='0 0 {W} {H}' width='100%' style='background:#fff;border-radius:8px'>
{grid}
<polygon points='{area_pts}' fill='#c62828' opacity='0.06'/>
<polyline points='{pts}' fill='none' stroke='#c62828' stroke-width='2'/>
<line x1='{PAD}' y1='{y100}' x2='{W-PAD}' y2='{y100}' stroke='#1f5fa8' stroke-dasharray='5 4' stroke-width='1'/>
</svg>"""

# 逐笔明细
trade_rows = ""
for t in TR:
    g = (t["entry"] / t["sig_close"] - 1) * 100
    trade_rows += (
        f"<tr><td>{t['buy_date']}</td><td>{t['sell_date']}</td><td>{t['symbol']}</td>"
        f"<td>{t['entry']:.2f}</td><td>{t['sig_close']:.2f}</td>"
        f"<td class='{'' if g<0 else 'bad'}'>{g:+.2f}%</td>"
        f"<td>{t['exit']:.2f}</td><td class='{cls(t['pnl_pct'])}'>{t['pnl_pct']:+.2f}%</td>"
        f"<td>{t['reason']}</td><td>{t['hold_days']}</td></tr>"
    )

# 决策日志
order_rows = ""
for o in ORD:
    a = o["action"]
    badge = {"信号": "sig", "买入": "buy", "卖出": "sell", "拒单": "rej"}.get(a, "")
    detail = ""
    if a == "信号":
        detail = f"收盘{o['sig_close']} 量比{o['vol_ratio']} 形态{o.get('wk_type','')}"
    elif a == "买入":
        detail = f"@{o['price']} ×{o['shares']}股 跳空{o.get('gap_pct','—')}%"
    elif a == "卖出":
        detail = f"@{o['price']} {o.get('reason','')} {o.get('pnl_pct','—')}%"
    else:
        detail = o.get("reason", "")
    order_rows += f"<tr><td>{o['date']}</td><td><span class='{badge}'>{a}</span></td><td>{o['symbol']}</td><td class='sub'>{detail}</td></tr>"

# 退出原因
from collections import Counter
reasons = Counter(t["reason"] for t in TR)

# 成交偏差
gaps = [(t["entry"] / t["sig_close"] - 1) * 100 for t in TR]
import statistics as st
gap_stat = (f"平均 {st.mean(gaps):+.2f}% ｜ 中位 {st.median(gaps):+.2f}% ｜ "
            f"标准差 {st.stdev(gaps):.2f}% ｜ 最大高开 {max(gaps):+.2f}% ｜ 最大低开 {min(gaps):+.2f}%")

html = f"""<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8">
<title>新D口径 · 三个月滚动模拟盘</title>
<style>
:root {{ --bg:#f7f8fa; --card:#fff; --ink:#1a1d24; --sub:#5b6472; --line:#e3e7ed; --red:#c62828; --green:#1b7a43; --blue:#1f5fa8; --amber:#b26a00; }}
* {{ box-sizing:border-box; }}
body {{ margin:0; background:var(--bg); color:var(--ink); font-family:-apple-system,BlinkMacSystemFont,"PingFang SC","Microsoft YaHei",sans-serif; font-size:14px; line-height:1.7; }}
.wrap {{ max-width:1240px; margin:0 auto; padding:32px 24px 60px; }}
h1 {{ font-size:24px; font-weight:600; margin:0 0 6px; }}
h2 {{ font-size:18px; font-weight:600; margin:34px 0 14px; padding-left:10px; border-left:3px solid var(--blue); }}
.lead {{ color:var(--sub); margin:0 0 8px; }}
.card {{ background:var(--card); border:1px solid var(--line); border-radius:10px; padding:18px 20px; margin:14px 0; }}
.hero {{ border-left:4px solid var(--amber); }}
.good {{ color:var(--red); font-weight:600; }}
.bad {{ color:var(--green); font-weight:600; }}
.sub {{ color:var(--sub); font-size:12px; }}
.scroll {{ overflow-x:auto; }}
table {{ border-collapse:collapse; width:100%; background:var(--card); font-size:13px; }}
th,td {{ border:1px solid var(--line); padding:6px 9px; text-align:center; }}
th {{ background:#eef2f7; font-weight:600; color:var(--sub); }}
.sig {{ color:var(--blue); font-weight:600; }} .buy {{ color:var(--red); }} .sell {{ color:var(--green); }} .rej {{ color:var(--amber); }}
.kv {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(150px,1fr)); gap:12px; margin:8px 0; }}
.kv div {{ background:#f4f6f9; border-radius:8px; padding:10px 12px; }}
.kv b {{ display:block; font-size:19px; margin-top:3px; }}
.kv span {{ display:block; }}
ul {{ margin:8px 0 0 18px; padding:0; }} li {{ margin:5px 0; }}
</style></head><body><div class="wrap">

<h1>新D口径 · 三个月滚动模拟盘（2026-09-14 ~ 12-14）</h1>
<p class="lead">真实资金账户模拟：100万初始、最多3只、单票1/3仓、信号日收盘挂单→次日开盘成交、T+1、+10%止盈/-8%止损/持5日、0.36%成本。60个交易日、13个信号日、12笔成交。</p>

<div class="card hero">
<b>模拟结果</b>
<div class="kv" style="margin-top:10px">
<div>期末权益 <b>{985939:,}</b><span class="sub">初始 1,000,000</span></div>
<div>总收益 <b class="bad">-1.41%</b><span class="sub">3个月</span></div>
<div>胜率 <b>41.7%</b><span class="sub">5胜7负</span></div>
<div>最大回撤 <b class="bad">-7.97%</b><span class="sub">按日净值</span></div>
</div>
<p style="margin:12px 0 0">12笔模拟全部为真实成交口径（次日开盘、涨停不买、含成本），平均单笔 <b class="bad">-0.23%</b>。<b>模拟盘验证了回测结论：新D口径在近3个月不赚钱，小幅亏损。</b></p>
</div>

<h2>一、资金曲线</h2>
<div class="card">{svg}<p class="sub" style="margin:8px 0 0">红线=模拟账户净值，蓝色虚线=初始资金100万。期间最大回撤 -7.97%，来自10月下旬到11月的连续止损。</p></div>

<h2>二、成交偏差核对（信号日收盘 → 次日开盘）</h2>
<div class="card">
<p style="margin:0 0 6px">{gap_stat}</p>
<p class="sub" style="margin:0">12笔里7笔高开（买入成本更高）、5笔低开（更便宜），偏差方向不一致、标准差1.49%——说明次日开盘相对信号收盘是随机噪声，不是稳定的正/负偏移。回测若用信号日收盘价成交，单笔收益估算仅从-0.23%改善到约-0.14%，差异微小。</p>
</div>

<h2>三、逐笔成交明细</h2>
<div class="scroll"><table>
<tr><th>买入日</th><th>卖出日</th><th>代码</th><th>买入价</th><th>信号收盘</th><th>跳空</th><th>卖出价</th><th>收益</th><th>原因</th><th>持有日</th></tr>
{trade_rows}
</table></div>

<h2>四、决策日志（信号 / 委托 / 成交 / 拒单）</h2>
<div class="scroll"><table style="max-height:520px;overflow-y:auto;display:block">
<tr><th>日期</th><th>动作</th><th>代码</th><th>详情</th></tr>
{order_rows}
</table></div>

<h2>五、退出结构</h2>
<div class="card">
<div class="kv">
<div>止盈 <b class="good">{sum(t['pnl_pct'] for t in TR if t['reason']=='止盈')/max(1,sum(1 for t in TR if t['reason']=='止盈')):+.2f}%</b><span class="sub">n={reasons.get('止盈',0)} 平均</span></div>
<div>止损 <b class="bad">{sum(t['pnl_pct'] for t in TR if t['reason']=='止损')/max(1,sum(1 for t in TR if t['reason']=='止损')):+.2f}%</b><span class="sub">n={reasons.get('止损',0)} 平均</span></div>
<div>到期 <b>{sum(t['pnl_pct'] for t in TR if t['reason']=='到期')/max(1,sum(1 for t in TR if t['reason']=='到期')):+.2f}%</b><span class="sub">n={reasons.get('到期',0)} 平均</span></div>
</div>
<p class="sub" style="margin:10px 0 0">止损5笔全部-8.24%（触发价+成本），止盈3笔约+10.8%。盈亏比约1.3，但5笔止损 vs 3笔止盈，胜率41.7%不足以覆盖——这是"盈亏比不够高、胜率又不足"的双重挤压。</p>
</div>

<h2>六、结论与实盘提示</h2>
<div class="card">
<ul>
<li><b>3个月模拟亏1.41%</b>，与全期回测"每日1笔去重后打平偏亏"的结论一致，没有出现样本外惊喜。样本仅12笔，统计上不显著，但足以说明"没有明显正期望"。</li>
<li><b>成交偏差不是问题</b>：次日开盘相对信号收盘平均-0.19%、方向随机，0.36%成本已计入。实盘滑点假设合理。</li>
<li><b>真正的问题是结构</b>：止损5笔 vs 止盈3笔，盈亏比仅1.3。要么提高胜率（信号质量），要么拉开盈亏比（让利润奔跑），当前参数做不到。</li>
<li><b>不建议直接上真金</b>。若继续：①拉长模拟到6-12个月看是否只是这3个月运气差；②测试移动止盈替代固定+10%；③考虑只在全市场strength偏强日进场（但上一轮已证伪单纯择日）。</li>
</ul>
</div>

<p class="sub" style="margin-top:30px">生成时间：2026-12-14 · 脚本：tools/paper_trade_newD.py · 数据：本地日线，事件日无前视，含0.36%成本与滑点。模拟盘不代表未来收益，不构成投资建议。</p>
</div></body></html>"""

out = ROOT / "out" / "paper_trade_newD_report.html"
out.write_text(html, encoding="utf-8")
print(f"→ {out} ({len(html)} bytes)")
