"""生成修正状态开关的近1年验证报告。"""
from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
R = json.loads((ROOT / "out" / "weekly_regime_switch.json").read_text(encoding="utf-8"))


def pct(v, digits=1):
    return "—" if v is None else f"{v*100:+.{digits}f}%"


def win(v):
    return "—" if v is None else f"{v*100:.1f}%"


NAME = {
    "base": "无过滤（原样）", "old": "旧开关：单日state强+repair",
    "state_only": "仅单日state偏强/强", "sma3_45": "score 3日均≥45",
    "sma3_55": "score 3日均≥55 ★上轮建议", "sma3_60": "score 3日均≥60",
    "sma5_55": "score 5日均≥55", "streak3": "连续3日偏强/强",
    "sma3_55_noebb": "3日均≥55 且非退潮", "phase_up": "仅阶段ignite/rally",
    "combo": "3日均≥55 且 ignite/rally",
}


def row_stats(s, name=None):
    o = s.get("one_per_day", {})
    ci = s.get("win_ci95") or [None, None]
    ci_s = f"{ci[0]*100:.0f}~{ci[1]*100:.0f}%" if ci[0] is not None else "—"
    return (f"<tr><td>{name or NAME.get(s['switch'], s['switch'])}</td>"
            f"<td>{s.get('n_events','—')}</td>"
            f"<td>{s.get('n_trades','—')}</td>"
            f"<td>{s.get('n_trade_days','—')}</td>"
            f"<td class='{'good' if (s.get('win') or 0)>=0.5 else 'bad'}'>{win(s.get('win'))}</td>"
            f"<td class='{'good' if (s.get('mean') or 0)>=0 else 'bad'}'>{pct(s.get('mean'),2)}</td>"
            f"<td>{ci_s}</td>"
            f"<td>{win(o.get('win'))}</td>"
            f"<td class='{'good' if (o.get('mean') or 0)>=0 else 'bad'}'>{pct(o.get('mean'),2)}</td>"
            f"<td>n={o.get('n','—')}</td></tr>")


sw = R["switches"]
by = {s["switch"]: s for s in sw}
full = {s["switch"]: s for s in R["full_ex2024"]}

near_rows = "".join(row_stats(s) for s in sw)
full_rows = "".join(row_stats(s) for s in R["full_ex2024"])

# 集中度表
conc_rows = ""
for name in ["base", "old", "sma3_55", "combo"]:
    s = by[name]
    o = s.get("one_per_day", {})
    conc_rows += (f"<tr><td>{NAME[name]}</td><td>{s.get('n_trades','—')}</td>"
                  f"<td>{s.get('n_trade_days','—')}</td>"
                  f"<td class='bad'>{win(s.get('win'))}</td>"
                  f"<td class='good'>{win(o.get('win')) if o.get('win') is not None else '—'}</td>"
                  f"<td class='bad'>{pct(o.get('mean'),2) if o.get('mean') is not None else '—'}</td></tr>")

pdist = {x["phase"]: x["len"] for x in R["regime_dist"]["phase"]}
sdist = {x["state"]: x["len"] for x in R["regime_dist"]["state"]}

html = f"""<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8">
<title>市场状态开关修正 · 近1年验证</title>
<style>
:root {{ --bg:#f7f8fa; --card:#fff; --ink:#1a1d24; --sub:#5b6472; --line:#e3e7ed; --red:#c62828; --green:#1b7a43; --blue:#1f5fa8; --amber:#b26a00; }}
* {{ box-sizing:border-box; }}
body {{ margin:0; background:var(--bg); color:var(--ink); font-family:-apple-system,BlinkMacSystemFont,"PingFang SC","Microsoft YaHei",sans-serif; font-size:14px; line-height:1.7; }}
.wrap {{ max-width:1180px; margin:0 auto; padding:32px 24px 60px; }}
h1 {{ font-size:24px; font-weight:600; margin:0 0 6px; }}
h2 {{ font-size:18px; font-weight:600; margin:34px 0 14px; padding-left:10px; border-left:3px solid var(--blue); }}
h3 {{ font-size:15px; font-weight:600; margin:20px 0 10px; }}
.lead {{ color:var(--sub); margin-bottom:24px; }}
.card {{ background:var(--card); border:1px solid var(--line); border-radius:10px; padding:18px 20px; margin:14px 0; }}
.hero {{ background:#fff8f6; border-color:#f0d5cc; }}
.hero b {{ color:var(--red); font-size:17px; }}
table {{ width:100%; border-collapse:collapse; margin:10px 0; font-size:13px; }}
th,td {{ padding:8px 10px; text-align:left; border-bottom:1px solid var(--line); }}
th {{ background:#f0f3f7; font-weight:600; color:var(--sub); white-space:nowrap; }}
tr:hover td {{ background:#fafbfc; }}
.good {{ color:var(--green); }} .bad {{ color:var(--red); }}
.note {{ color:var(--sub); font-size:13px; }}
.tag {{ display:inline-block; padding:1px 8px; border-radius:10px; font-size:12px; margin-right:6px; }}
.t-red {{ background:#fdecea; color:var(--red); }} .t-green {{ background:#e7f4ec; color:var(--green); }}
ul {{ margin:8px 0 8px 20px; padding:0; }} li {{ margin:5px 0; }}
.grid {{ display:grid; grid-template-columns:1fr 1fr; gap:14px; }}
.kv {{ font-size:13px; }} .kv b {{ color:var(--blue); }}
code {{ background:#f0f3f7; padding:1px 5px; border-radius:4px; font-size:12px; }}
</style></head><body><div class="wrap">

<h1>市场状态开关修正 · 近1年验证</h1>
<div class="lead">周线探底 + 日线放量确认策略 · 验证区间 {R['meta']['start']} ~ {R['meta']['end']} · 实盘口径：次日开盘买 + 涨停跳过 + T+1 + 10%止盈/-8%止损 + 0.36%成本</div>

<div class="card hero">
<b>结论：胜率没有真正拉回来。按交易笔数看 38.9% → 47.8%，但这是假象。</b>
<div style="margin-top:8px">按实盘可执行的「每日最多1笔」去重后，修正开关反而从 <b class="bad">37.6% / -1.28%</b> 掉到 <b class="bad">29.7% / -2.21%</b>。
开关筛出的高胜率来自少数几个市场普涨日（信号当天集体触发、集体赚钱），不是选股能力。全期剔2024的每日1笔对照同样不支持任何开关。</div>
</div>

<h2>一、为什么要修正开关</h2>
<div class="card">
<p>上一版报告建议「只在 strong/lean_strong + repair 进场」。这个建议有两个问题：</p>
<ul>
<li><b>单日 state 噪声极大</b>：最近8个交易日 score 在 8~86 之间跳（11/25=8 weak，11/27=86 strong，12/9=25 weak，12/10=77 strong）。用单日标签当开关会频繁翻转。</li>
<li><b>repair 是兜底档</b>：全历史 3866 天里 repair 1978 天（51%），近1年 235 天里 repair {pdist.get('repair','—')} 天（88%）。把它当"有效状态"等于没过滤。</li>
</ul>
<p class="kv">修正方案：state 改用 <code>score</code> 的 3/5 日均线或连续N日；phase 不再把 repair 当有效态，只认明确的 ignite/rally。共测 11 种开关。</p>
<div class="note">近1年 regime 分布：phase — {pdist}；state — {sdist}。事件 {by['base']['n_events']} 条，regime 覆盖 {R['meta']['regime_match']}/{by['base']['n_events']} 条（其余日期无状态数据）。</div>
</div>

<h2>二、近1年：11 种开关全对照</h2>
<div class="card">
<table><thead><tr><th>开关</th><th>事件数</th><th>成交笔</th><th>独立信号日</th><th>笔数胜率</th><th>笔均收益</th><th>胜率95%CI</th><th>每日1笔胜率</th><th>每日1笔均</th><th>1笔样本</th></tr></thead>
<tbody>{near_rows}</tbody></table>
<div class="note">「每日1笔」= 同一信号日按放量最大只选1笔，模拟实盘不可能同日买十几只的约束。这是判断开关是否真有效的关键列。</div>
</div>

<h2>三、假象是怎么产生的：同日聚集信号</h2>
<div class="card">
<table><thead><tr><th>开关</th><th>成交笔</th><th>独立日</th><th>全部笔胜率</th><th>每日1笔胜率</th><th>每日1笔均收益</th></tr></thead>
<tbody>{conc_rows}</tbody></table>
<p><code>sma3_55</code>（上轮建议的平滑版）的高胜率全部来自这几个普涨日：</p>
<ul>
<li>2026-07-29：10 笔，胜率 90%，均 +5.3%</li>
<li>2026-08-03：8 笔，胜率 75%，均 +5.5%</li>
<li>2026-08-05：7 笔，胜率 86%，均 +6.1%</li>
<li>2026-11-04：24 笔，胜率 83%，均 +5.6%</li>
</ul>
<p>开关的本质是「只在市场大涨日进场」。那些天任何超跌股都反弹，胜率高是市场 Beta，不是形态 Alpha。按笔数统计把同一天的 24 笔当 24 个独立样本，严重高估了可信度。</p>
</div>

<h2>四、全期剔2024：同一开关换个区间验证</h2>
<div class="card">
<table><thead><tr><th>开关</th><th>事件数</th><th>成交笔</th><th>独立日</th><th>笔数胜率</th><th>笔均收益</th><th>t值</th><th>每日1笔胜率</th><th>每日1笔均</th><th>1笔样本</th></tr></thead>
<tbody>{''.join(row_stats(s) for s in R['full_ex2024'])}</tbody></table>
<p>近1年 vs 全期对比：<b class="bad">旧开关全期笔数胜率 58.7%、每日1笔只剩 45.7%</b>；无过滤全期 50.1% → 每日1笔 43.4%。
所有开关在每日1笔口径下都落在 39~46% 区间，扣掉 0.36% 成本后收益为负。<b>没有任何开关能把策略拉到稳定盈利。</b></p>
</div>

<h2>五、最终结论与建议</h2>
<div class="card">
<p><span class="tag t-red">否</span><b>修正后的开关没有把胜率拉回来。</b></p>
<ul>
<li>近1年实盘 350 笔、38.9%/-1.19% —— 这个基线结论不变。</li>
<li>按笔数看到的所有"改善"都被同日聚集信号污染；按独立信号日看，开关无效甚至更差。</li>
<li>状态开关的真实作用只是<b>择时择日</b>（挑市场大涨的日子），而这与"周线探底形态选股"是两回事——前者是 Beta，后者才是你要的 Alpha。不要用 Beta 的结果论证形态有效。</li>
</ul>
<p><b>如果还想继续：</b>方向不该是继续调状态开关（这条路已证伪），而是回到形态本身——比如把「当日放量上涨确认」改成「连续2日温和放量 + 不追高」，避开追涨停日的追高损耗；或者放弃单票形态，转向事件驱动的组合持仓。近1年这个形态的独立日胜率 37.6%，本质上是不成立的策略。</p>
</div>

<div class="note" style="margin-top:24px">数据来源：regime_history/part.parquet（3866 天）+ kline_daily_enriched（全历史日线）。score 均线取事件日收盘值，次日开盘买入，无前视。脚本：<code>tools/weekly_regime_switch.py</code>。生成时间 {R['meta']['elapsed_sec']}s。</div>

</div></body></html>"""

out = ROOT / "out" / "weekly_regime_switch_report.html"
out.write_text(html, encoding="utf-8")
print(f"→ {out}")
