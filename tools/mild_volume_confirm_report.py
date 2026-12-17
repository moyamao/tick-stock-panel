"""生成「连续2日温和放量+不追高」确认口径改造报告。"""
from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
R = json.loads((ROOT / "out" / "mild_volume_confirm.json").read_text(encoding="utf-8"))
V = R["variants"]
NAME = {
    "old_single": "旧：单日涨≥3%+量≥1.5x",
    "mild_base": "新A：连续2日 量1.1~1.8x 涨0.5~4%",
    "mild_strict": "新B(严)：量1.2~1.5x 涨0.5~3%",
    "mild_wide": "新C(宽)：量1.0~1.8x 涨0.5~5%",
    "mild_mid": "新D：量1.2~2.0x 涨0.5~4%",
}
ORDER = ["old_single", "mild_base", "mild_strict", "mild_wide", "mild_mid"]


def pct(v, d=2):
    return "—" if v is None else f"{v*100:+.{d}f}%"


def win(v):
    return "—" if v is None else f"{v*100:.1f}%"


def cls(v, pos_good=True):
    if v is None:
        return ""
    good = v >= 0 if pos_good else v >= 0.5
    return "good" if good else "bad"


# 主对照表：笔数 vs 每日1笔去重
main_rows = ""
for n in ORDER:
    v = V[n]
    ta, te = v["theory_all"], v["theory_ex2024"]
    fe = v["live_full_ex2024"]
    fd = v["live_full_ex2024_dedup"]
    l1 = v["live_1y"]
    od = l1.get("one_per_day_max_volume", {})
    main_rows += (
        f"<tr><td class='name'>{NAME[n]}</td>"
        f"<td>{v['n_total']:,}</td>"
        f"<td>{win(ta['win'])}</td><td class='{cls(ta['mean'])}'>{pct(ta['mean'])}</td>"
        f"<td>{v['n_ex2024']:,}</td><td>{win(te['win'])}</td><td class='{cls(te['mean'])}'>{pct(te['mean'])}</td>"
        f"<td>{win(fe.get('win'))}</td><td class='{cls(fe.get('mean'))}'>{pct(fe.get('mean'))}</td>"
        f"</tr>"
    )

# 近1年表：笔数/独立日/每日1笔/随机1笔
near_rows = ""
for n in ORDER:
    v = V[n]
    l1 = v["live_1y"]
    s = l1["stats"]
    od = l1.get("one_per_day_max_volume", {})
    rnd = l1.get("random_one_per_day_200trials", {})
    near_rows += (
        f"<tr><td class='name'>{NAME[n]}</td>"
        f"<td>{v['n_1y']}</td><td>{l1['n_signal_days']}</td>"
        f"<td>{win(s.get('win'))}</td><td class='{cls(s.get('mean'))}'>{pct(s.get('mean'))}</td>"
        f"<td>{win(od.get('win'))}</td><td class='{cls(od.get('mean'))}'>{pct(od.get('mean'))}</td>"
        f"<td>{win(rnd.get('win_mean'))}</td><td class='{cls(rnd.get('mean_mean'))}'>{pct(rnd.get('mean_mean'))}</td>"
        f"</tr>"
    )

# 全期剔2024 每日1笔去重表（大样本，最关键）
dedup_rows = ""
for n in ORDER:
    v = V[n]
    fe = v["live_full_ex2024"]
    fd = v["live_full_ex2024_dedup"]
    od = fd["one_per_day_max_volume"]
    rnd = fd["random_one_per_day_200trials"]
    dedup_rows += (
        f"<tr><td class='name'>{NAME[n]}</td>"
        f"<td>{win(fe.get('win'))}</td><td class='{cls(fe.get('mean'))}'>{pct(fe.get('mean'))}</td>"
        f"<td>{win(od.get('win'))}</td><td class='{cls(od.get('mean'))}'>{pct(od.get('mean'))}</td>"
        f"<td>{win(rnd.get('win_mean'))}</td><td class='{cls(rnd.get('mean_mean'))}'>{pct(rnd.get('mean_mean'))}</td>"
        f"</tr>"
    )

# 集中度诊断
conc_rows = ""
for n in ["old_single", "mild_base", "mild_mid", "mild_wide"]:
    d = R["day_concentration"][n]
    top = "、".join(f"{x['date'][5:]}（{x['n']}笔/{win(x['win'])}）" for x in d["top_days"][:3])
    conc_rows += (
        f"<tr><td class='name'>{NAME[n]}</td><td>{d['n_days']}</td>"
        f"<td class='bad'>{d['top3_pos_share']*100:.0f}%</td><td class='sub'>{top}</td></tr>"
    )

# 逐笔：mild_mid 近1年
tr = V["mild_mid"]["trades_1y"]
trade_rows = ""
for t in sorted(tr, key=lambda x: x["sig_date"]):
    r = t["reason"]
    rlabel = {"stop": "止损", "take": "止盈", "time": "到期"}.get(r, r)
    trade_rows += (
        f"<tr><td>{t['sig_date']}</td><td>{t['symbol']}</td>"
        f"<td>{t['entry']:.2f}</td><td>{t['exit']:.2f}</td>"
        f"<td class='{cls(t['pnl'])}'>{pct(t['pnl'])}</td><td>{rlabel}</td></tr>"
    )

cnt = V["mild_mid"]["live_1y"]
from collections import Counter
reasons = Counter(t["reason"] for t in tr)

html = f"""<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8">
<title>确认口径改造 · 连续2日温和放量+不追高</title>
<style>
:root {{ --bg:#f7f8fa; --card:#fff; --ink:#1a1d24; --sub:#5b6472; --line:#e3e7ed; --red:#c62828; --green:#1b7a43; --blue:#1f5fa8; --amber:#b26a00; }}
* {{ box-sizing:border-box; }}
body {{ margin:0; background:var(--bg); color:var(--ink); font-family:-apple-system,BlinkMacSystemFont,"PingFang SC","Microsoft YaHei",sans-serif; font-size:14px; line-height:1.7; }}
.wrap {{ max-width:1240px; margin:0 auto; padding:32px 24px 60px; }}
h1 {{ font-size:24px; font-weight:600; margin:0 0 6px; }}
h2 {{ font-size:18px; font-weight:600; margin:34px 0 14px; padding-left:10px; border-left:3px solid var(--blue); }}
h3 {{ font-size:15px; font-weight:600; margin:20px 0 10px; }}
.lead {{ color:var(--sub); margin:0 0 8px; }}
.card {{ background:var(--card); border:1px solid var(--line); border-radius:10px; padding:18px 20px; margin:14px 0; }}
.hero {{ border-left:4px solid var(--amber); }}
.good {{ color:var(--red); font-weight:600; }}
.bad {{ color:var(--green); font-weight:600; }}
.sub {{ color:var(--sub); font-size:12px; }}
.name {{ font-weight:600; white-space:nowrap; }}
table {{ border-collapse:collapse; width:100%; background:var(--card); font-size:13px; }}
th,td {{ border:1px solid var(--line); padding:7px 9px; text-align:center; }}
th {{ background:#eef2f7; font-weight:600; color:var(--sub); }}
td:first-child {{ text-align:left; }}
.scroll {{ overflow-x:auto; }}
.big {{ font-size:21px; font-weight:700; }}
.kv {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(160px,1fr)); gap:12px; margin:8px 0; }}
.kv div {{ background:#f4f6f9; border-radius:8px; padding:10px 12px; }}
.kv b {{ display:block; font-size:18px; margin-top:3px; }}
ul {{ margin:8px 0 0 18px; padding:0; }}
li {{ margin:5px 0; }}
</style></head><body><div class="wrap">

<h1>确认口径改造：单日放量 → 连续2日温和放量+不追高</h1>
<p class="lead">深跌周线形态后，把进场确认从「当日涨≥3%+量≥1.5x」改成「连续2日温和放量+不追高」，用同一实盘口径（次日开盘买+涨停跳过+T+1+10%止盈/-8%止损+5日上限+0.36%成本）对照。数据：全历史1338万行日线、284万根周线。</p>

<div class="card hero">
<b>一句话结论</b>
<p style="margin:8px 0 0">改造<b>改善了近1年的笔数胜率（38.9% → 53%），但没有创造新alpha</b>：改善主要来自砍掉同日聚集信号（364笔→56笔）。按实盘可执行的「每日1笔」去重后，全期剔2024所有口径仍在 43~49%、贴着盈亏平衡线。最好的新D口径近1年随机1笔 50.9%/+0.08%，也只是从「明显亏」变成「打平」。</p>
</div>

<h2>一、改造逻辑与口径</h2>
<div class="card">
<p style="margin:0 0 10px">旧口径确认：形态后10日内首个<b>单日</b>涨≥3%、量≥1.5x、收阳日进场 —— 容易追到当日大涨/涨停，次日回落被止损。</p>
<p style="margin:0 0 10px">新口径确认：形态后10日内首个<b>连续2日</b>都满足「温和放量+不追高」的窗口，第2日收盘进场：</p>
<ul>
<li><b>温和放量</b>：量比落在设定区间（如1.2~2.0x），而非只要≥1.5x —— 排除天量见光死</li>
<li><b>不追高</b>：当日涨幅落在 0.5%~4% —— 排除涨停/大涨日追高</li>
<li><b>连续性</b>：连续2日都满足 —— 过滤单日假放量</li>
</ul>
<p class="sub" style="margin:10px 0 0">事件日=第2日收盘，形态与确认均收盘可知，无前视。共测1个旧口径+4组新参数。</p>
</div>

<h2>二、全期与剔2024：理论 + 实盘笔数</h2>
<div class="scroll"><table>
<tr><th>口径</th><th>事件数</th><th>全期5日胜率</th><th>全期5日均</th><th>剔2024数</th><th>剔24胜率</th><th>剔24均</th><th>实盘笔胜(剔24)</th><th>实盘笔均</th></tr>
{main_rows}
</table></div>
<p class="sub">理论=确认日收盘买、不计成本；实盘=次日开盘买+涨停跳过+T+1+止盈止损+成本。注意两者口径不同，不可直接比。</p>

<h2>三、近1年（2025-12-15~2026-12-14）：改造前后</h2>
<div class="scroll"><table>
<tr><th>口径</th><th>笔数</th><th>独立<br>信号日</th><th>笔数胜率</th><th>笔均</th><th>每日1笔<br>胜率</th><th>每日1笔<br>均</th><th>随机1笔<br>胜率</th><th>随机1笔<br>均</th></tr>
{near_rows}
</table></div>
<p class="sub">「每日1笔」= 每个信号日按温和量能最大只取1笔（实盘资金约束）；「随机1笔」= 200次每日随机取1笔的均值，检验选股规则敏感性。</p>

<h2>四、关键验证：全期剔2024 每日1笔去重（大样本）</h2>
<div class="card">
<p style="margin:0 0 10px">这是判定「是否真有改善」最硬的一张表——样本量大、按实盘可执行口径、剔除2024极端行情：</p>
<div class="scroll"><table>
<tr><th>口径</th><th>笔数胜率</th><th>笔均</th><th>每日1笔胜率</th><th>每日1笔均</th><th>随机1笔胜率</th><th>随机1笔均</th></tr>
{dedup_rows}
</table></div>
<p style="margin:10px 0 0"><b>解读</b>：所有口径每日1笔胜率落在 43~49%、收益在 -0.68%~+0.01%。新D（量1.2~2.0x）全期每日1笔 48.7%/+0.01%、随机1笔 46.9%/-0.12%，是唯一不打平偏亏的，但优势极薄且远不显著。<b>改造没有把策略从"不赚钱"变成"赚钱"。</b></p>
</div>

<h2>五、改善来源诊断：还是"选日不选股"</h2>
<div class="scroll"><table>
<tr><th>口径</th><th>独立信号日</th><th>前3个正贡献日占比</th><th>主要贡献日</th></tr>
{conc_rows}
</table></div>
<p class="sub">新口径前3个正贡献日仍占正收益的33~37%（7/16、8/3、8/7等普涨日，单日均+9.62%即当日集体涨停）。改造减少了重复信号，但没有摆脱"收益靠少数普涨日"的结构。</p>

<h2>六、新D口径近1年逐笔（{len(tr)}笔）</h2>
<div class="card">
<div class="kv">
<div>胜率 <b class="good">{win(cnt['stats'].get('win'))}</b></div>
<div>笔均 <b class="{cls(cnt['stats'].get('mean'))}">{pct(cnt['stats'].get('mean'))}</b></div>
<div>止盈/止损/到期 <b>{reasons.get('take',0)}/{reasons.get('stop',0)}/{reasons.get('time',0)}</b></div>
<div>独立信号日 <b>{cnt['n_signal_days']}</b></div>
</div>
<div class="scroll" style="margin-top:12px"><table>
<tr><th>信号日</th><th>代码</th><th>买入</th><th>卖出</th><th>收益</th><th>原因</th></tr>
{trade_rows}
</table></div>
</div>

<h2>七、结论与建议</h2>
<div class="card">
<ul>
<li><b>改造达到部分目的</b>：新口径（尤其新D：量1.2~2.0x、涨0.5~4%）近1年笔数胜率53.6%、笔均+1.03%，明显好于旧口径38.9%/-1.19%；信号更干净（独立日109→36，重复信号大幅减少）。</li>
<li><b>但没创造alpha</b>：每日1笔去重后全期剔2024仍48.7%/+0.01%，近1年50%/-0.29%——从"明显亏"到"打平"，不足以覆盖实盘摩擦。前3个普涨日仍贡献1/3正收益。</li>
<li><b>若继续用</b>：优先新D口径（量1.2~2.0x、涨0.5~4%、连续2日），止损仍须≥8%；按独立信号日计，不要按笔数相信53%这个数字；实盘前用模拟盘验证1~3个月。</li>
<li><b>方法论</b>：这是连续第二次（上次是市场状态开关）遇到"笔数胜率改善、每日1笔去重后打回原形"。以后评估任何改造，必须同时报笔数和独立信号日两个口径。</li>
</ul>
</div>

<p class="sub" style="margin-top:30px">生成时间：2026-12-14 · 脚本：tools/mild_volume_confirm.py · 数据：全历史日线+周线，事件日无前视，实盘含0.36%成本。免责：回测不代表未来收益。</p>
</div></body></html>"""

out = ROOT / "out" / "mild_volume_confirm_report.html"
out.write_text(html, encoding="utf-8")
print(f"→ {out} ({len(html)} bytes)")
