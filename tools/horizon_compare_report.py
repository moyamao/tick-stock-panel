"""新D模拟盘 · 长周期（3/6/12/24个月）验证报告。"""
from __future__ import annotations

import json
import statistics
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
R = json.loads((ROOT / "out" / "horizon_compare.json").read_text(encoding="utf-8"))
BM = json.loads((ROOT / "out" / "horizon_benchmark.json").read_text(encoding="utf-8"))
AL = json.loads((ROOT / "out" / "alpha_detail.json").read_text(encoding="utf-8"))
F, ROLL, AGG = R["fixed"], R["rolling"], R["agg"]
V3, V6, V12, V24 = F["3M"], F["6M"], F["12M"], F["24M"]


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
.kv { display:grid; grid-template-columns:repeat(auto-fit,minmax(150px,1fr)); gap:12px; margin:8px 0; }
.kv div { background:#f4f6f9; border-radius:8px; padding:10px 12px; }
.kv b { display:block; font-size:19px; margin-top:3px; }
ul { margin:8px 0 0 18px; padding:0; } li { margin:5px 0; }
.legend { font-size:12px; color:var(--sub); margin:8px 0 0; }
.legend i { display:inline-block; width:18px; height:3px; vertical-align:middle; margin:0 5px 0 14px; }
.note { background:#fdf6ec; border:1px solid #f0dcb8; border-radius:8px; padding:12px 14px; margin:12px 0; font-size:13px; }
"""

# ── 24M 累计收益曲线 + 7-8月高亮 ──
W, H, PAD = 1080, 340, 48
eq = V24["equity"]
vals = [e["ret_pct"] for e in eq]
n = len(vals)
lo, hi = min(vals + [0]) - 2, max(vals + [0]) + 2


def xy(i, v):
    return (PAD + (W - 2 * PAD) * i / max(1, n - 1),
            PAD + (H - 2 * PAD) * (1 - (v - lo) / (hi - lo)))


pts = " ".join(f"{xy(i,v)[0]:.1f},{xy(i,v)[1]:.1f}" for i, v in enumerate(vals))
# 7-8月区间
i0 = next((i for i, e in enumerate(eq) if e["date"] >= "2026-07-01"), None)
i1 = next((i for i, e in enumerate(eq) if e["date"] > "2026-08-31"), n - 1)
band = ""
if i0 is not None:
    x0, x1 = xy(i0, 0)[0], xy(min(i1, n - 1), 0)[0]
    band = (f"<rect x='{x0:.1f}' y='{PAD}' width='{x1-x0:.1f}' height='{H-2*PAD}' "
            f"fill='#c62828' opacity='0.07'/>"
            f"<text x='{(x0+x1)/2:.1f}' y='{PAD+14}' text-anchor='middle' font-size='11' fill='#c62828'>2026-07~08 贡献 +62pct</text>")
grid = ""
for gv in range(-10, 30, 5):
    if lo <= gv <= hi:
        y = round(xy(0, gv)[1], 1)
        grid += (f"<line x1='{PAD}' y1='{y}' x2='{W-PAD}' y2='{y}' stroke='#e3e7ed' stroke-dasharray='3 3'/>"
                 f"<text x='{PAD-6}' y='{y+4}' text-anchor='end' font-size='10' fill='#5b6472'>{gv}%</text>")
for i in [0, n // 4, n // 2, 3 * n // 4, n - 1]:
    grid += (f"<text x='{xy(i,0)[0]:.1f}' y='{H-14}' text-anchor='middle' font-size='10' "
             f"fill='#5b6472'>{eq[i]['date'][:7]}</text>")
y0 = round(xy(0, 0)[1], 1)
svg = (f"<svg viewBox='0 0 {W} {H}' width='100%' style='background:#fff;border-radius:8px'>"
       f"{grid}{band}"
       f"<line x1='{PAD}' y1='{y0}' x2='{W-PAD}' y2='{y0}' stroke='#1f5fa8' stroke-dasharray='5 4'/>"
       f"<polyline points='{pts}' fill='none' stroke='#c62828' stroke-width='2'/></svg>")

# ── 月度柱状图 ──
MW, MH, MP = 1080, 260, 46
mo = V24["monthly"]
rets = [m["ret"] for m in mo]
mlo, mhi = min(rets + [0]), max(rets + [0])
bw = (MW - 2 * MP) / len(mo)


def my(v):
    return MP + (MH - 2 * MP) * (1 - (v - mlo) / (mhi - mlo)) if mhi != mlo else MH / 2


bars, yz = "", round(my(0), 1)
for i, m in enumerate(mo):
    x = MP + i * bw + bw * 0.18
    h = abs(my(m["ret"]) - yz)
    y = min(my(m["ret"]), yz)
    color = "#c62828" if m["ret"] > 0 else "#1b7a43" if m["ret"] < 0 else "#c8ced8"
    bars += f"<rect x='{x:.1f}' y='{y:.1f}' width='{bw*0.64:.1f}' height='{max(h,1):.1f}' fill='{color}' opacity='0.85'/>"
    if i % 3 == 0:
        bars += (f"<text x='{x+bw*0.32:.1f}' y='{MH-16}' text-anchor='middle' font-size='9' "
                 f"fill='#5b6472' transform='rotate(-38 {x+bw*0.32:.1f} {MH-16})'>{m['month']}</text>")
    if abs(m["ret"]) > 3:
        bars += (f"<text x='{x+bw*0.32:.1f}' y='{(y-3) if m['ret']>0 else (y+h+11):.1f}' "
                 f"text-anchor='middle' font-size='9' fill='{color}'>{m['ret']:+.0f}</text>")
grid2 = ""
for gv in [-10, -5, 0, 5, 10, 15, 20]:
    if mlo <= gv <= mhi:
        y = round(my(gv), 1)
        grid2 += (f"<line x1='{MP}' y1='{y}' x2='{MW-MP}' y2='{y}' stroke='#e3e7ed' stroke-dasharray='3 3'/>"
                  f"<text x='{MP-6}' y='{y+4}' text-anchor='end' font-size='10' fill='#5b6472'>{gv}%</text>")
svg2 = (f"<svg viewBox='0 0 {MW} {MH}' width='100%' style='background:#fff;border-radius:8px'>"
        f"{grid2}{bars}<line x1='{MP}' y1='{yz}' x2='{MW-MP}' y2='{yz}' stroke='#8b95a5'/></svg>")

# ── 固定窗口表 ──
win_rows = ""
for lab in ["3M", "6M", "12M", "24M"]:
    v = F[lab]
    b = BM[lab]
    hl = ' class="hl"' if lab in ("6M", "12M") else ""
    win_rows += (
        f"<tr{hl}><td><b>{lab}</b></td><td>{v['start'][2:]}~{v['end'][2:]}</td>"
        f"<td class='{cls(v['total_return'])}'>{p(v['total_return'])}</td>"
        f"<td>{p(v['win_rate'],1,False)}</td><td class='bad'>{p(v['max_drawdown'])}</td>"
        f"<td>{v['n_trades']}</td><td>{v['profit_factor']}</td>"
        f"<td class='{cls(b['market'])}'>{p(b['market'])}</td>"
        f"<td>{statistics.mean([1 if t['pnl_pct'] > 0 else 0 for t in v['trades']])*100:.0f}%</td>"
        f"<td>{v['dd_trough_date'] or '—'}</td></tr>")

# ── 时期分桶 ──
def bucket(lo, hi):
    x = [t for t in V24["trades"] if lo <= t["buy_date"][:7] <= hi]
    if not x:
        return 0, 0, 0, 0
    ps = [t["pnl_pct"] for t in x]
    return len(x), sum(1 for q in ps if q > 0) / len(ps), statistics.mean(ps), sum(ps)


periods = [("2024-12 ~ 2025-12", "2024-12", "2025-12"), ("2026-01 ~ 2026-06", "2026-01", "2026-06"),
           ("2026-07 ~ 2026-08", "2026-07", "2026-08"), ("2026-09 ~ 2026-12", "2026-09", "2026-12")]
per_rows = ""
for name, lo, hi in periods:
    nb, wr, mn, sm = bucket(lo, hi)
    per_rows += (f"<tr><td>{name}</td><td>{nb}</td><td>{wr*100:.0f}%</td>"
                 f"<td class='{cls(mn)}'>{mn:+.2f}%</td><td class='{cls(sm)}'><b>{sm:+.2f}</b></td></tr>")

# ── 滚动窗口表 ──
roll_rows = ""
for x in ROLL:
    roll_rows += (f"<tr><td>{x['start'][2:]}~{x['end'][2:]}</td>"
                  f"<td class='{cls(x['total_return'])}'>{p(x['total_return'])}</td>"
                  f"<td>{p(x['win_rate'],1,False)}</td><td>{x['n_trades']}</td>"
                  f"<td class='bad'>{p(x['max_drawdown'])}</td></tr>")

# ── 逐笔alpha表 ──
alpha_rows = ""
for a in AL:
    alpha_rows += (f"<tr><td>{a['b']}</td><td>{a['sym']}</td>"
                   f"<td class='{cls(a['pnl']/100)}'>{a['pnl']:+.2f}%</td>"
                   f"<td class='{cls(a['mkt']/100)}'>{a['mkt']:+.2f}%</td>"
                   f"<td class='{cls(a['alpha']/100)}'><b>{a['alpha']:+.2f}</b></td>"
                   f"<td>{a['reason']}</td></tr>")

n_alpha_pos = sum(1 for a in AL if a["alpha"] > 0)
alpha_mean = statistics.mean([a["alpha"] for a in AL])
alpha_big = [a for a in AL if a["alpha"] > 8]
alpha_big_sum = sum(a["alpha"] for a in alpha_big)

HTML = f"""<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>新D模拟盘 · 6-12个月长周期验证</title>
<style>{CSS}</style></head><body><div class="wrap">

<h1>拉长到 6-12 个月：胜率与回撤</h1>
<p class="lead">同一账户规则（100万、最多3只、单票1/3仓、收盘挂单次日开盘、T+1、+10%止盈/-8%止损/持5日、0.36%成本），
只改区间：3M / 6M / 12M / 24M 全部以 2026-12-14 为终点。另附 7 个滚动 6M 窗口看分布。</p>

<div class="card hero">
<b>直接回答</b>
<div class="kv" style="margin-top:12px">
<div>6 个月 <b class="good">+17.59%</b><span class="sub">胜率 53.6% · 回撤 -10.27% · 28笔</span></div>
<div>12 个月 <b class="good">+11.63%</b><span class="sub">胜率 51.6% · 回撤 -10.27% · 31笔</span></div>
<div>24 个月 <b class="good">+21.27%</b><span class="sub">胜率 55.6% · 回撤 -10.26% · 36笔</span></div>
<div>3 个月（上轮） <b class="bad">-1.41%</b><span class="sub">胜率 41.7% · 回撤 -7.97% · 12笔</span></div>
</div>
<p style="margin:12px 0 0">拉长后胜率确实提升（41.7% → 51.6~55.6%），但<b>回撤并没有变小，反而稳定在 -10.3%</b>，
且最深回撤出现在 {V24['dd_peak_date']} → {V24['dd_trough_date']}，就是最近这三个月。
更关键的是：<b>24个月的 +21.27% 里，2026年7-8月的13笔贡献了 +62.33 个百分点</b>，其余 23 个月合计为负。</p>
</div>

<div class="note"><b>一句话结论：</b>胜率改善不是"策略变稳了"，而是把 2026 年 7-8 月那波行情包进了样本。
真正的稳定特征是"回撤恒定在 -10% 量级、大部分时间空仓、收益靠少数时段"。
按逐笔 alpha 看（+{alpha_mean:.2f}%/笔、t=1.57、alpha 胜率 {n_alpha_pos/len(AL)*100:.0f}%），有正超额迹象但<b>统计上还不显著</b>。</div>

<h2>一、胜率与回撤随窗口变化</h2>
<div class="scroll"><table>
<tr><th>窗口</th><th>区间</th><th>总收益</th><th>胜率</th><th>最大回撤</th><th>成交笔数</th><th>盈亏比</th><th>同期市场等权</th><th>逐笔胜率</th><th>最深回撤谷底</th></tr>
{win_rows}
</table></div>
<p class="sub" style="margin:8px 0 0">盈亏比 = 盈利笔收益合计 / 亏损笔收益合计。<b>窗口越长胜率越高</b>是样本构成效应：
3M 只有 9-12 月的差时段，6M 起把 7-8 月的 13 笔高胜率交易纳入。<b>回撤 -10.27% 在三个长窗口完全一致</b>，
说明它就是策略在 2026-09~10 那轮连续止损中的真实最大回撤，不因窗口拉长而稀释。</p>

<h2>二、24 个月累计收益曲线（标出 7-8 月）</h2>
<div class="card">{svg}
<p class="legend">红线=账户累计收益（相对100万）　蓝色虚线=零轴　粉色带=2026-07~08</p>
<p class="sub" style="margin:8px 0 0">曲线形态很典型：前 18 个月几乎贴着零轴走（大部分时间空仓），
2026 年 7-8 月两个月陡峭拉升约 +26pct，随后 9-12 月回吐约 -5pct。
<b>策略的收益是"脉冲式"的，不是持续爬升。</b></p></div>

<h2>三、收益来源：24 个月逐月拆解</h2>
<div class="card">{svg2}
<p class="sub" style="margin:8px 0 0">每月已平仓交易的收益合计（非账户月度净值）。只有 7 个月为正贡献，
其中 2026-07（+16.2%）和 2026-08（+9.9%）两月就超过全部收益。</p></div>
<div class="scroll"><table>
<tr><th>时期</th><th>笔数</th><th>胜率</th><th>平均单笔</th><th>收益合计(pct)</th></tr>
{per_rows}
</table></div>
<div class="note"><b>2026-07~08：13 笔、胜率 69%、合计 +62.33pct。</b>这两个月全市场等权只涨了 +0.84%（几乎走平），
所以这不是"跟涨"——是真超额。同期 <b>2026-09~12：15 笔、胜率 40%、合计 -9.58pct</b>，市场跌 -13.73%，
策略相对抗跌但仍亏。这两段的巨大反差说明<b>策略有效性高度依赖市场状态</b>。</div>

<h2>四、是 alpha 还是 beta？逐笔对照市场</h2>
<div class="card">
<p style="margin:0 0 8px">账户层面"跑赢市场"有陷阱：策略平均资金暴露只有 <b>8.1%</b>（24M，有仓日仅 19%），
空仓在跌市里自然跑赢满仓指数。所以改看<b>逐笔 alpha</b>——每笔收益减去同持仓期的市场等权收益：</p>
<div class="kv">
<div>平均 alpha <b class="good">+{alpha_mean:.2f}%</b><span class="sub">24M / 36笔</span></div>
<div>alpha 胜率 <b>{n_alpha_pos/len(AL)*100:.0f}%</b><span class="sub">{n_alpha_pos}胜{len(AL)-n_alpha_pos}负</span></div>
<div>t 统计 <b>1.57</b><span class="sub">需 &gt;1.96 才显著</span></div>
<div>平均资金暴露 <b>8.1%</b><span class="sub">24M，最高100%</span></div>
</div>
<p class="sub" style="margin:10px 0 0">alpha 胜率只有 {n_alpha_pos/len(AL)*100:.0f}%，意味着<b>多数笔并不跑赢市场</b>；
正 alpha 靠 {len(alpha_big)} 笔大 alpha（合计 +{alpha_big_sum:.1f}pct）撑起，典型"少数大赢 + 多数小亏"结构。
36 笔样本的 t=1.57 达不到显著，<b>不能据此断言策略有稳定 alpha</b>。</p>
</div>
<div class="scroll"><table>
<tr><th>买入日</th><th>代码</th><th>单笔收益</th><th>同期市场</th><th>alpha(pct)</th><th>退出</th></tr>
{alpha_rows}
</table></div>

<h2>五、信号密度完全由市场下跌驱动</h2>
<div class="card">
<p style="margin:0 0 8px">这套形态要求"周线回撤 ≥50% + 十字星/单针探底"，本质是<b>深跌抄底</b>。统计每月满足该条件的周线占比：</p>
<div class="scroll"><table>
<tr><th>时期</th><th>深跌周线占全部周线</th><th>该期成交笔数</th><th>市场等权</th></tr>
<tr><td>2025 全年（牛市）</td><td>0.13% ~ 1.65%</td><td><b>5</b></td><td class="good">+40.57%</td></tr>
<tr><td>2026-06</td><td>4.66%</td><td>1</td><td>—</td></tr>
<tr><td>2026-07</td><td>11.66%</td><td>5</td><td class="good">+0.84%（7-8月合计）</td></tr>
<tr><td>2026-08</td><td>4.69%</td><td>5</td><td>—</td></tr>
<tr><td>2026-09</td><td>5.10%</td><td>9</td><td class="bad">-13.73%（9-12月合计）</td></tr>
<tr><td>2026-10</td><td>13.10%</td><td>2</td><td>—</td></tr>
<tr><td>2026-11</td><td>17.41%</td><td>6</td><td>—</td></tr>
<tr><td>2026-12</td><td>14.63%</td><td>1</td><td>—</td></tr>
</table></div>
<p class="sub" style="margin:8px 0 0"><b>这是策略的结构性画像：牛市几乎空仓（2025 全年市场 +40.57%，策略只赚 +3.37%），
下跌市才有信号。</b>代价是资金利用率极低（24M 平均暴露 8.1%）；好处是天然回避牛市泡沫顶部。
但也意味着<b>"信号变多"不等于"机会变好"</b>——2026-11 深跌占比 17.41% 创新高时，策略当月仅 6 笔、胜率 67% 但均 +2.93%，10 月更差（2笔全亏）。</p>
</div>

<h2>六、滚动 6 个月窗口：7 个切片看稳定性</h2>
<div class="scroll"><table>
<tr><th>窗口</th><th>收益</th><th>胜率</th><th>笔数</th><th>最大回撤</th></tr>
{roll_rows}
</table></div>
<div class="card">
<div class="kv">
<div>正收益窗口 <b>{AGG['n_positive']}/{AGG['n_windows']}</b><span class="sub">滚动6M</span></div>
<div>收益区间 <b>{p(AGG['ret_min'])} ~ {p(AGG['ret_max'])}</b><span class="sub">均值 {p(AGG['ret_mean'])}</span></div>
<div>胜率区间 <b>{p(AGG['win_rate_min'],1,False)} ~ {p(AGG['win_rate_max'],1,False)}</b><span class="sub">均值 {p(AGG['win_rate_mean'],1,False)}</span></div>
<div>最差回撤 <b class="bad">{p(AGG['mdd_worst'])}</b><span class="sub">均值 {p(AGG['mdd_mean'])}</span></div>
</div>
<p class="sub" style="margin:10px 0 0">7 个窗口 5 正 2 负。但要注意：<b>胜率 100% 的窗口只有 1 笔交易、33.3% 的窗口只有 3 笔</b>，
这些极端值是小样本噪声，不代表策略质量。真正有意义的是笔数≥17 的两个窗口（+17.59% / +16.08%），
它们都包含 7-8 月行情。平均每窗口仅 {AGG['trades_mean']} 笔。</p>
</div>

<h2>七、结论与风险提示</h2>
<div class="card"><ul>
<li><b>6-12 个月的数字是正的，但别被胜率骗了</b>：51.6~55.6% 的胜率来自 2026 年 7-8 月那 13 笔（胜率 69%）；
最近 3 个月（9-12 月）15 笔胜率只有 40%。窗口拉长只是把好时段装进来。</li>
<li><b>回撤没有变小，稳定在 -10.3%</b>，且最深回撤就在最近（2026-09-03 → 10-23）。这是策略的真实风险刻度，
比 3 个月窗口看到的 -7.97% 更可信——<b>做资金规划应按 -10%~-12% 预留</b>。</li>
<li><b>有 alpha 迹象但未证实</b>：逐笔 alpha +2.00%、t=1.57、alpha 胜率 44%。方向对（7-8 月市场走平而策略 +20%），
但 36 笔样本不足以排除运气。要证实至少需要 80-100 笔同口径交易。</li>
<li><b>策略是"逆势抄底 + 脉冲收益"型</b>：牛市空仓（2025 年市场 +40.57% 只赚 3.37%）、下跌市信号密集、
收益集中在少数月份。适合作为组合里的<b>小仓位卫星策略</b>，不适合当主策略或追求稳定月度收益。</li>
<li><b>资金效率是硬约束</b>：24 个月平均暴露 8.1%、有仓日仅 19%，意味着大部分时间资金闲置。
若按单票 1/3 仓、最多 3 只执行，实际年化贡献有限。</li>
<li><b>下一步建议</b>：①把样本扩到 2016-2026 全历史（约 300+ 笔）看 alpha 是否站得住；②用滚动窗口做参数稳健性
（别只挑 7-8 月）；③若要上实盘，先用 5-10% 总资金、按 -12% 回撤预算执行 6 个月。</li>
</ul></div>

<p class="sub" style="margin-top:30px">生成时间：2026-12-14 · 脚本：tools/horizon_compare.py / tools/paper_trade_newD.py ·
数据：本地日线（2011-2026），事件日无前视，含0.36%成本与滑点；市场基准=全市场等权日收益连乘。
模拟盘不代表未来收益，不构成投资建议。</p>
</div></body></html>"""

out = ROOT / "out" / "horizon_compare_report.html"
out.write_text(HTML, encoding="utf-8")
print(f"→ {out}  ({len(HTML)} bytes)")
