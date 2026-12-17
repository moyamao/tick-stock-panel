"""深跌周线探底 + 日线放量确认 研究报告生成器。"""
from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
R = json.loads((ROOT / "out" / "weekly_probe_breakout.json").read_text(encoding="utf-8"))


def pct(x, sign=False):
    return f"{x*100:+.2f}%" if sign else f"{x*100:.1f}%"


def cls(x):
    return "up" if x > 0 else ("down" if x < 0 else "")


def row(label: str, s: dict, extra: str = "") -> str:
    if not s:
        return f"<tr><td>{label}</td><td colspan='8'>无样本</td></tr>"
    return (
        f'<tr{extra}><td>{label}</td><td>{s["n"]}</td>'
        f'<td class="{cls(s["mean"])}">{pct(s["win"])}</td>'
        f'<td class="{cls(s["mean"])}">{pct(s["mean"], True)}</td>'
        f'<td class="{cls(s["median"])}">{pct(s["median"], True)}</td>'
        f'<td>{s.get("pl","-") if s.get("pl") is not None else "-"}</td>'
        f'<td>{s.get("t_stat") if s.get("t_stat") is not None else "-"}</td></tr>'
    )


def horizon_table(section: str, label: str) -> str:
    out = ""
    for h in [1, 3, 5, 10, 20]:
        v = R[section][f"f{h}"]
        out += (f'<tr><td>持有{h}日</td><td>{v["n"]}</td>'
                f'<td class="{cls(v["mean"])}">{pct(v["win"])}</td>'
                f'<td class="{cls(v["mean"])}">{pct(v["mean"], True)}</td>'
                f'<td class="{cls(v["median"])}">{pct(v["median"], True)}</td>'
                f'<td>{v.get("pl") if v.get("pl") is not None else "-"}</td>'
                f'<td>{v.get("t_stat") if v.get("t_stat") is not None else "-"}</td></tr>')
    return out


def section_rows(section: str, sub: str = "") -> str:
    out = ""
    data = R[section]
    if sub:
        data = data[sub]
    for k, v in data.items():
        s = v.get("f5", v) if "f5" in v else v
        out += row(k, s)
    return out


def grid_rows() -> str:
    out = ""
    for x in sorted(R["grid"], key=lambda z: -z["flt_mean"]):
        flag = ' class="hot"' if x["flt_win"] > 0.5 and x["flt_mean"] > 0 and x["flt_n"] >= 200 else ""
        out += (f'<tr{flag}><td>跌≥{x["drop"]:.0%} / 实体≤{x["body"]:.0%} / 影≥{x["shadow"]:.0%}</td>'
                f'<td>{x["n"]}</td><td class="{cls(x["mean"])}">{pct(x["win"])}</td>'
                f'<td class="{cls(x["mean"])}">{pct(x["mean"],True)}</td>'
                f'<td>{x["ex_n"]}</td><td class="{cls(x["ex_mean"])}">{pct(x["ex_win"])}</td>'
                f'<td class="{cls(x["ex_mean"])}">{pct(x["ex_mean"],True)}</td>'
                f'<td>{x["flt_n"]}</td><td class="{cls(x["flt_mean"])}">{pct(x["flt_win"])}</td>'
                f'<td class="{cls(x["flt_mean"])}">{pct(x["flt_mean"],True)}</td></tr>')
    return out


def trade_rows() -> str:
    out = ""
    for t in sorted(R["live"]["trades"], key=lambda x: x["sig_date"]):
        out += (f'<tr><td>{t["sig_date"]}</td><td>{t["symbol"]}</td><td>{t["wk_type"]}</td>'
                f'<td>{t["buy_date"]}</td><td>{t["sell_date"]}</td>'
                f'<td class="{cls(t["pnl"])}">{pct(t["pnl"],True)}</td>'
                f'<td>{t["reason"]}</td></tr>')
    return out


m = R["meta"]
live = R["live"]["stats"]
lf = R["live_full"]
d = R["live"]["dedup"]
f5 = R["all"]["f5"]
f5x = R["ex2024"]["f5"]
f5f = R["filtered_extreme"]["f5"]
f5c = R["control"]["f5"]

html = f"""<!DOCTYPE html>
<html lang="zh-CN"><head><meta charset="UTF-8"><title>周线探底+日线放量确认 形态研究</title>
<style>
body {{ font-family:-apple-system,'PingFang SC',sans-serif; max-width:1260px; margin:0 auto; padding:24px; color:#222; background:#fafafa; }}
h1 {{ font-size:24px; border-bottom:3px solid #333; padding-bottom:10px; }}
h2 {{ font-size:18px; margin-top:34px; border-left:4px solid #4caf50; padding-left:10px; }}
h3 {{ font-size:15px; margin-top:20px; color:#444; }}
table {{ border-collapse:collapse; width:100%; background:#fff; font-size:12px; margin:10px 0; }}
th,td {{ border:1px solid #ddd; padding:5px 7px; text-align:left; }}
th {{ background:#f0f0f0; font-weight:600; }}
.up {{ color:#d9534f; font-weight:600; }} .down {{ color:#3a8b3a; font-weight:600; }}
tr.hot td {{ background:#fffde7; }}
.note {{ background:#fff8e1; border-left:4px solid #f0ad4e; padding:12px 16px; margin:16px 0; }}
.key {{ background:#e8f5e9; border-left:4px solid #4caf50; padding:12px 16px; margin:16px 0; }}
.warn {{ background:#fdecea; border-left:4px solid #d9534f; padding:12px 16px; margin:16px 0; }}
small {{ color:#666; }}
</style></head><body>
<h1>深跌后「周线探底 → 日线放量上涨确认」形态研究</h1>
<small>全历史日线聚合周线 ｜ 事件 {R['event_count']['total']:,} 条 ｜ 生成耗时 {m['elapsed_sec']}s</small>

<div class="key"><b>核心结论：全期有效，但近1年失效。</b>
全期理论口径（确认日收盘买）5日胜率 {pct(f5['win'])} / 均 {pct(f5['mean'],True)}，
极端行情过滤后仍 {pct(f5f['win'])} / {pct(f5f['mean'],True)}，对照组仅 {pct(f5c['win'])} / {pct(f5c['mean'],True)}——
这是一个真实但单笔收益很薄的形态（约 +1%/笔）。<b>但近1年实盘口径降到 {pct(live['win'])} / {pct(live['mean'],True)}</b>，
2026年理论口径也只有 37.8% / -1.68%。市场状态分层显示：只在 strong + repair 状态下有效，weak/lean_weak 与 rally/climax 期必须回避。</div>

<h2>1. 形态定义与两级结构</h2>
<table><tr><th>级别</th><th>条件</th></tr>
<tr><td>前提：深跌</td><td>{m['definition']}</td></tr>
<tr><td>第一级：周线形态</td><td>十字星（实体≤15%、上下影线各≥30%）或 单针探底（下影≥50%、上影≤15%、实体≤30%）</td></tr>
<tr><td>第二级：日线确认</td><td>周形态出现后10个交易日内，首个放量上涨日（涨幅≥3%、量比≥1.5x、收阳）</td></tr>
<tr><td>事件日</td><td>{m['event_day']}</td></tr>
</table>
<div class="note">与之前"金针当天买"最大的区别：加了一道放量上涨确认，把"探底后继续阴跌"的假信号过滤掉。
代价是买点抬高（确认日已涨≥3%），换来的是信号质量提升。样本：十字星 2,241 条、单针探底 1,260 条。</div>

<h2>2. 全期前瞻收益：持有越久越强</h2>
<table><tr><th>持有期</th><th>n</th><th>胜率</th><th>均收益</th><th>中位</th><th>盈亏比</th><th>t</th></tr>
{horizon_table('all','全期')}</table>
<table><tr><th>持有期</th><th>n</th><th>胜率</th><th>均收益</th><th>中位</th><th>盈亏比</th><th>t</th></tr>
{horizon_table('filtered_extreme','极端行情过滤后')}</table>
<div class="note">单针探底比十字星更强：20日 64.3% / +8.17%（vs 十字星 58.5% / +4.81%），且随持有期单调走强——
这是与之前几个形态（只做5日脉冲）最大的不同，说明"周线确认+日线放量"捕捉到的是趋势起点而非反弹脉冲。
但过滤后5日均 +1.6% 仍是小基数，且极端行情过滤去掉了 24% 的样本。</div>

<h2>3. 稳健性：剔2024、极端过滤、对照组</h2>
<table><tr><th>口径</th><th>n</th><th>5日胜率</th><th>均收益</th><th>中位</th><th>盈亏比</th><th>t</th></tr>
{row('全期',f5)}
{row('剔除2024',f5x)}
{row('极端行情过滤后',f5f)}
{row('极端过滤+剔2024',R['filtered_ex2024']['f5'])}
{row('对照组（同期随机）',f5c, ' class="hot"')}</table>
<p>分形态（全期5日）：</p>
<table><tr><th>形态</th><th>n</th><th>5日胜率</th><th>均收益</th><th>中位</th><th>盈亏比</th><th>t</th></tr>
{section_rows('by_type')}</table>

<h2>4. 年度表现：2026年明确失效</h2>
<table><tr><th>年份</th><th>n</th><th>5日胜率</th><th>均收益</th><th>中位</th><th>盈亏比</th><th>t</th></tr>
{section_rows('by_year')}</table>
<div class="warn">2026年 363 条样本、胜率仅 37.8% / 均 -1.68%——样本量足够大，不是噪声。
2018年（38.5%/-0.61%）、2021年（43.6%/-0.04%）也失效。这个形态<b>不是常驻策略</b>，
只在特定市场状态（下面第7节）下有效。</div>

<h2>5. 参数网格（27组：深跌门槛 × 周线实体/影线阈值）</h2>
<table><tr><th>参数</th><th>n</th><th>全期胜率</th><th>均收益</th><th>剔2024 n</th><th>胜率</th><th>均收益</th><th>过滤后 n</th><th>胜率</th><th>均收益</th></tr>
{grid_rows()}</table>
<div class="note">网格整体为正，但样本量大的组（n&gt;200）过滤后均收益普遍在 +1~2%，没有出现"某组暴利"——
说明不是参数过拟合，而是形态本身就是一个薄利信号，靠胜率（54%）和频次取胜，不靠单笔大赚。</div>

<h2>6. 确认日涨幅分层</h2>
<table><tr><th>确认日涨幅</th><th>n</th><th>5日胜率</th><th>均收益</th><th>中位</th><th>盈亏比</th><th>t</th></tr>
{section_rows('by_confirm_rise')}</table>

<h2>7. 市场状态择时（这是这个形态能否用的关键）</h2>
<h3>按 state（剔除2024，全期理论5日）</h3>
<table><tr><th>状态</th><th>n</th><th>5日胜率</th><th>均收益</th><th>中位</th><th>盈亏比</th><th>t</th></tr>
{section_rows('regime_theory_ex2024','by_state')}</table>
<h3>按 phase（剔除2024，全期理论5日）</h3>
<table><tr><th>阶段</th><th>n</th><th>5日胜率</th><th>均收益</th><th>中位</th><th>盈亏比</th><th>t</th></tr>
{section_rows('regime_theory_ex2024','by_phase')}</table>
<div class="key"><b>清晰的择时规则：</b>strong 状态 58.5%/+2.00%（n=1869）最优，lean_strong 52.3%/+1.41% 次之；
weak（41.6%/-0.64%）与 lean_weak（37.8%/-0.81%）明确为负。
阶段上 repair 修复期 58.7%/+2.38% 最优，rally 反弹期 42.8%/-0.59%、climax 高潮期 37.2%/-2.56% 必须回避。
<b>注意：近1年大量信号落在 weak/repair 混合期，这正是实盘表现崩塌的原因。</b></div>

<h2>8. 近1年实盘口径验证</h2>
<p>执行链：放量确认日收盘后确认 → 次日开盘买入 → 涨停跳过 → T+1 → +10%止盈/-8%止损 → 最多持5日 → 计入约0.36%成本。</p>
<table><tr><th>指标</th><th>结果</th></tr>
<tr><td>近1年信号 / 成交</td><td>{R['live']['event_count_1y']} / {live.get('n',0)}</td></tr>
<tr><td>胜率</td><td class="{cls(live.get('mean',0))}">{pct(live.get('win',0))}</td></tr>
<tr><td>单笔均收益</td><td class="{cls(live.get('mean',0))}">{pct(live.get('mean',0),True)}</td></tr>
<tr><td>盈亏比</td><td>{live.get('pl','-')}</td></tr>
<tr><td>独立信号日</td><td>{d['n_signal_days']} 天（{live.get('n',0)} 笔交易）</td></tr>
<tr><td>退出分布</td><td>止损 {R['live']['exit_counts']['stop']} / 止盈 {R['live']['exit_counts']['take']} / 到期 {R['live']['exit_counts']['time']}</td></tr>
</table>
<p>对照：全期同口径实盘 {pct(lf['all']['win'])} / {pct(lf['all']['mean'],True)}，剔除2024后 {pct(lf['ex2024']['win'])} / {pct(lf['ex2024']['mean'],True)}；
近1年理论口径（确认日收盘买）5日 {pct(lf['recent_1y_theory']['f5']['win'])} / {pct(lf['recent_1y_theory']['f5']['mean'],True)}——
<b>近1年即使不算成本、用理论买点也是亏的，说明是市场环境变了，不是实盘口径损耗。</b></p>
<table><tr><th>每日限笔口径</th><th>n</th><th>胜率</th><th>均收益</th><th>中位</th><th>盈亏比</th><th>t</th></tr>
{row('每日1笔（放量最大）',d.get('one_per_day_max_volume',{}))}
{row('每日1笔（跌幅最深）',d.get('one_per_day_deepest_drop',{}))}
</table>
<p><small>随机每日1笔做200次试验：胜率均值 {pct(d['random_one_per_day_200trials']['win_mean'])}
（范围 {pct(d['random_one_per_day_200trials']['win_min'])}~{pct(d['random_one_per_day_200trials']['win_max'])}），
收益均值 {pct(d['random_one_per_day_200trials']['mean_mean'],True)}
（范围 {pct(d['random_one_per_day_200trials']['mean_min'],True)}~{pct(d['random_one_per_day_200trials']['mean_max'],True)}）。</small></p>

<h2>9. 逐笔明细（近1年实盘口径，{live.get('n',0)} 笔）</h2>
<table><tr><th>确认日</th><th>代码</th><th>周形态</th><th>买入日</th><th>卖出日</th><th>净收益</th><th>退出</th></tr>
{trade_rows()}</table>

<h2>10. 最终判断与实操建议</h2>
<div class="warn"><b>这个形态方向对，但不能无条件用。</b>
全期理论 +1.6%/笔（过滤后）、剔2024实盘 +0.35%/笔都是正的，且27组参数网格一致为正——
说明"周线探底 + 日线放量确认"确实捕捉到了反转起点，比之前所有日线形态（过滤后归零）质量更高。
但近1年 38.9%/-1.19% 和 2026年全年 37.8%/-1.68% 明确告诉你：<b>当前市场环境不支持这个形态</b>。</div>
<p><b>要用的三个硬条件：</b></p>
<ul>
<li><b>市场状态过滤（最重要）</b>：只在 strong / lean_strong 状态 + repair 阶段进场；weak/lean_weak 或 rally/climax 期一律不做；</li>
<li>周线形态优先选<b>单针探底</b>（20日 64.3%/+8.17%，明显强于十字星），持有期给到10~20日而非5日；</li>
<li>确认日涨幅 5~7% 那档最优（57.3%/+2.22%），涨停/涨10%+反而追高风险大；</li>
<li>止损仍要 -8% 以上，每日最多1~2笔，成本会吃掉约0.36%/轮；</li>
<li>先用当前市场状态判定开盘前有没有信号资格，没有就空仓等。</li>
</ul>
<p><b>下一步验证：</b>把"市场状态过滤"做成实盘开关，用近1年数据重跑——
只剩 strong+repair 的样本时，看能否从 38.9% 回到 55% 以上。这是决定这个形态能不能真正上实盘的最后一道检验。</p>
<small>脚本：tools/weekly_probe_breakout_study.py ｜ 数据：out/weekly_probe_breakout.json ｜ 阈值全部参数化</small>
</body></html>"""

out = ROOT / "out" / "weekly_probe_breakout_report.html"
out.write_text(html, encoding="utf-8")
print(f"→ {out}")
