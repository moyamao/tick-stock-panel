"""底部杀跌放量上涨形态研究报告生成器。"""
from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
R = json.loads((ROOT / "out" / "bottom_reversal_study.json").read_text(encoding="utf-8"))

HORIZONS = [1, 3, 5, 10, 20]


def row_stats(name: str, key: str) -> str:
    s = R[key]
    cells = ""
    for h in HORIZONS:
        v = s[f"f{h}"]
        cls = "up" if v["mean"] > 0 else "down"
        cells += (f'<td class="{cls}">{v["win_rate"]*100:.1f}%</td>'
                  f'<td class="{cls}">{v["mean"]*100:+.2f}%</td>')
    return f"<tr><td>{name}</td>{cells}</tr>"


def year_rows(key: str) -> str:
    by = R[key]
    out = ""
    for y in sorted(by):
        s = by[y]
        f5, f20 = s["f5"], s.get("f20", {})
        cls = "up" if f5["mean"] > 0 else "down"
        out += (f'<tr><td>{y.strip("()")}</td><td>{s["n"]}</td>'
                f'<td class="{cls}">{f5["win_rate"]*100:.1f}%</td>'
                f'<td class="{cls}">{f5["mean"]*100:+.2f}%</td>'
                f'<td>{f5["median"]*100:+.2f}%</td>'
                f'<td>{f20.get("mean",0)*100:+.2f}%</td></tr>')
    return out


def depth_rows() -> str:
    out = ""
    for k, s in R["A_by_depth"].items():
        f5 = s["f5"]
        out += (f'<tr><td>{k}</td><td>{s["n"]}</td>'
                f'<td class="up">{f5["win_rate"]*100:.1f}%</td>'
                f'<td class="up">{f5["mean"]*100:+.2f}%</td></tr>')
    return out


def agg_exclude_2024(by: dict) -> tuple[int, float, float]:
    n = sum(s["n"] for y, s in by.items() if "(2024,)" not in y)
    w = sum(s["n"] * s["f5"]["win_rate"] for y, s in by.items() if "(2024,)" not in y) / n
    m = sum(s["n"] * s["f5"]["mean"] for y, s in by.items() if "(2024,)" not in y) / n
    return n, w, m


a_n, a_w, a_m = agg_exclude_2024(R["A_by_year"])
b_n, b_w, b_m = agg_exclude_2024(R["B_by_year"])

# 样本示例（最近 15 条 A 形态）
samples = "".join(
    f'<tr><td>{s["date"]}</td><td>{s["symbol"]}</td>'
    f'<td>{s["ret"]*100:+.1f}%</td><td>{s["low_ret"]*100:+.1f}%</td>'
    f'<td>{s["vol_ratio"]:.2f}x</td><td>{s["bottom_pos"]*100:.1f}%</td>'
    f'<td class="{"up" if (s["f5"] or 0)>0 else "down"}">{(s["f5"] or 0)*100:+.1f}%</td></tr>'
    for s in R["A_samples"][-15:]
)

html = f"""<!DOCTYPE html>
<html lang="zh-CN"><head><meta charset="UTF-8"><title>底部杀跌放量上涨形态研究</title>
<style>
body {{ font-family: -apple-system,'PingFang SC',sans-serif; max-width:1100px; margin:0 auto; padding:24px; color:#222; background:#fafafa; }}
h1 {{ font-size:24px; border-bottom:3px solid #333; padding-bottom:10px; }}
h2 {{ font-size:18px; margin-top:32px; border-left:4px solid #4caf50; padding-left:10px; }}
table {{ border-collapse:collapse; width:100%; background:#fff; font-size:13px; }}
th,td {{ border:1px solid #ddd; padding:7px 10px; text-align:left; }}
th {{ background:#f0f0f0; font-weight:600; }}
.up {{ color:#d9534f; font-weight:600; }} .down {{ color:#3a8b3a; font-weight:600; }}
.note {{ background:#fff8e1; border-left:4px solid #f0ad4e; padding:12px 16px; margin:16px 0; }}
.key {{ background:#e8f5e9; border-left:4px solid #4caf50; padding:12px 16px; margin:16px 0; }}
.warn {{ background:#ffebee; border-left:4px solid #d9534f; padding:12px 16px; margin:16px 0; }}
.small {{ font-size:12px; color:#666; }} li {{ line-height:1.8; }}
</style></head><body>
<h1>「底部突然杀跌 → 放量上涨」形态研究</h1>
<p class="small">回测区间 2015-01-01 ~ 2026-12-14（{R['total_days']} 个交易日，{R['total_symbols']} 只股票）· 事件样本 A={R['event_count']['A_intraday_V']} 条 / B={R['event_count']['B_cross_day']} 条 · 对照组 {R['control_random']['f5']['n']} 条</p>

<h2>一、形态定义</h2>
<p>你说的「底部出现突然杀跌，然后放量上涨」有两种可能，本回测分开统计、不混为一谈：</p>
<table><tr><th>形态</th><th>量化判据</th><th>事件日</th></tr>
<tr><td><b>A 日内V反转</b></td><td>盘中最低价较昨收跌 ≥5%（突然杀跌），但收盘翻红（close&gt;open 且收涨）→ 当日完成杀跌+放量；成交额 ≥ 前20日均额×1.5；收盘价处于近60日价格区间下25%（底部）</td><td>当日收盘</td></tr>
<tr><td><b>B 跨日反转</b></td><td>前3日内出现过跌幅≥5%的底部大跌，当日放量上涨（涨幅≥3%、成交额≥均额×1.5），且处于底部区间</td><td>放量上涨当日收盘</td></tr>
<tr><td>对照组</td><td>同期全市场按月分层随机抽样，无形态筛选</td><td>随机日收盘</td></tr></table>
<div class="note"><b>前视偏差修正：</b>初版 B 形态误把「未来3日内放量上涨」作为筛选条件，却从大跌日算收益（把大涨本身算进前瞻收益），得出 86% 胜率的虚假结论。已改为「事件日=放量上涨当日」，收益从确认日起算。</div>

<h2>二、核心结果：信号后前瞻收益</h2>
<table><tr><th rowspan="2">口径</th><th colspan="2">1日</th><th colspan="2">3日</th><th colspan="2">5日</th><th colspan="2">10日</th><th colspan="2">20日</th></tr>
<tr>{'<th>胜率</th><th>均收益</th>'*5}</tr>
{row_stats('A 日内V反转','A_intraday_V')}
{row_stats('B 跨日反转','B_cross_day')}
{row_stats('对照组(随机)','control_random')}
</table>
<div class="key"><b>全期表现：</b>A形态5日胜率64.7%、平均+6.15%、盈亏比1.85；B形态5日胜率60.3%、平均+4.28%、盈亏比1.79；对照组仅48.7%/+0.39%。
两形态的中位数也显著为正（+4.33%/+2.41%），说明不是靠少数妖股拉高均值。</div>

<h2>三、关键警示：2024年贡献了绝大部分收益</h2>
<table><tr><th>口径</th><th>样本数</th><th>5日胜率</th><th>5日均收益</th></tr>
<tr><td>A 全期</td><td>{R['A_by_year']['(2015,)']['n']+sum(s['n'] for y,s in R['A_by_year'].items())}</td><td>64.6%</td><td class="up">+6.13%</td></tr>
<tr><td>A 剔除2024</td><td>{a_n}</td><td>{a_w*100:.1f}%</td><td class="up">{a_m*100:+.2f}%</td></tr>
<tr><td>B 全期</td><td>{sum(s['n'] for s in R['B_by_year'].values())}</td><td>60.3%</td><td class="up">+4.26%</td></tr>
<tr><td>B 剔除2024</td><td>{b_n}</td><td>{b_w*100:.1f}%</td><td class="up">{b_m*100:+.2f}%</td></tr></table>
<div class="warn"><b>2024年单年：A形态881条、胜率91.6%、5日均+15.9%；B形态2468条、胜率81.6%、5日均+12.2%</b>——这是9·24行情的产物。剔除后两种形态的胜率都降到52%左右、5日均+1.5%，优势大幅缩水但仍优于对照组。
2026年至今（327条A形态）胜率仅46.9%、5日均-0.42%，近期该形态已失效。</div>

<h2>四、分年度稳定性</h2>
<h3>A 日内V反转</h3><table><tr><th>年份</th><th>样本</th><th>5日胜率</th><th>5日均</th><th>5日中位</th><th>20日均</th></tr>{year_rows('A_by_year')}</table>
<h3>B 跨日反转</h3><table><tr><th>年份</th><th>样本</th><th>5日胜率</th><th>5日均</th><th>5日中位</th><th>20日均</th></tr>{year_rows('B_by_year')}</table>

<h2>五、底部深度分层（A 形态）</h2>
<table><tr><th>底部位置</th><th>样本</th><th>5日胜率</th><th>5日均收益</th></tr>{depth_rows()}</table>
<div class="key"><b>越深越有效：</b>处于近60日区间最底部10%的信号，5日胜率72.6%、均收益+10.4%；底部20-25%的信号只有52.6%/+1.7%。
「底部」是必要过滤——浅跌后的反抽不值得做。</div>

<h2>六、怎么用这个结论</h2>
<ol>
<li><b>信号本身有效，但必须叠加"够深"的底部约束。</b>只做 bottom_pos ≤10% 的深底信号，历史5日胜率72.6%。</li>
<li><b>不要拿全期+6%当预期。</b>那是2024年行情抬上去的，剔除后A形态5日均只有+1.6%。</li>
<li><b>持有期选5-10日。</b>1日胜率仅51%、均+0.9%（噪声），5日胜率64.7%最优，20日收益更高但暴露市场系统性风险。</li>
<li><b>2026年该形态已失效</b>（胜率46.9%、5日均-0.4%），实盘前需用更近样本再验证，或叠加市场状态过滤（弱市不做）。</li>
<li><b>可成交性未建模。</b>放量上涨日可能是涨停板，次日能否买入、以什么价买入会显著影响实际收益；本研究的收益是"事件日收盘买入"的理论值。</li>
</ol>

<h2>七、方法论说明</h2>
<ul>
<li>价格用复权价（close），形态判断与前瞻收益同口径；成交额 amount 不受复权影响。</li>
<li>ST 股、股价&lt;2元已剔除；前瞻收益缺失（退市/停牌）的样本自动排除。</li>
<li>对照组按月分层随机抽样，确保与事件样本的月份分布一致，避免牛市样本偏差。</li>
<li>本研究的"底部"是相对位置（近60日区间分位），不是绝对价格底部。</li>
</ul>

<h2>八、样本示例（A 形态最近 15 条）</h2>
<table><tr><th>日期</th><th>代码</th><th>当日涨幅</th><th>盘中最低</th><th>放量倍数</th><th>底部位置</th><th>5日后收益</th></tr>{samples}</table>

<p class="small">研究脚本 tools/bottom_reversal_study.py · 报告 tools/bottom_reversal_report.py · 所有阈值可命令行调整</p>
</body></html>"""
out = ROOT / "out" / "bottom_reversal_report.html"
out.write_text(html, encoding="utf-8")
print(f"报告生成: {out} ({len(html)} 字符)")
