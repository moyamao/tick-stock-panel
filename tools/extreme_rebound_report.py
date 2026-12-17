"""排除极端反弹行情研究报告生成器。"""
from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
R = json.loads((ROOT / "out" / "extreme_rebound_filter.json").read_text(encoding="utf-8"))


def pct(x, sign=False):
    return f"{x*100:+.2f}%" if sign else f"{x*100:.1f}%"


def cls(x):
    return "up" if x > 0 else ("down" if x < 0 else "")


def rules_rows() -> str:
    out = ""
    for x in R["filter_rules"]:
        na, oa = x["new_bottom_A"], x["old_bottom_A"]
        mark = ' class="hot"' if "100家/屏蔽10日" in x["label"] else ""
        out += (f'<tr{mark}><td>{x["label"]}</td><td>{x["n_blocked_days"]}</td>'
                f'<td>{na["kept_n"]}</td>'
                f'<td class="{cls(na["kept_mean"])}">{pct(na["kept_win"])}</td>'
                f'<td class="{cls(na["kept_mean"])}">{pct(na["kept_mean"],True)}</td>'
                f'<td>{oa["kept_n"]}</td>'
                f'<td class="{cls(oa["kept_mean"])}">{pct(oa["kept_win"])}</td>'
                f'<td class="{cls(oa["kept_mean"])}">{pct(oa["kept_mean"],True)}</td></tr>')
    return out


def year_rows() -> str:
    out = ""
    for y, v in sorted(R["filtered_new_by_year"].items()):
        out += (f'<tr><td>{y.strip("()")}</td><td>{v["n"]}</td>'
                f'<td class="{cls(v["mean"])}">{pct(v["win"])}</td>'
                f'<td class="{cls(v["mean"])}">{pct(v["mean"],True)}</td></tr>')
    return out


feb = R["feb2024_blocked_days"]
feb_str = "、".join(d[5:] for d in feb)

html = f"""<!DOCTYPE html>
<html lang="zh-CN"><head><meta charset="UTF-8"><title>排除极端反弹行情</title>
<style>
body {{ font-family: -apple-system,'PingFang SC',sans-serif; max-width:1180px; margin:0 auto; padding:24px; color:#222; background:#fafafa; }}
h1 {{ font-size:24px; border-bottom:3px solid #333; padding-bottom:10px; }}
h2 {{ font-size:18px; margin-top:34px; border-left:4px solid #4caf50; padding-left:10px; }}
table {{ border-collapse:collapse; width:100%; background:#fff; font-size:12.5px; margin:10px 0; }}
th,td {{ border:1px solid #ddd; padding:6px 9px; text-align:left; }}
th {{ background:#f0f0f0; font-weight:600; }}
.up {{ color:#d9534f; font-weight:600; }} .down {{ color:#3a8b3a; font-weight:600; }}
tr.hot td {{ background:#fffde7; }}
.note {{ background:#fff8e1; border-left:4px solid #f0ad4e; padding:12px 16px; margin:16px 0; }}
.key {{ background:#e8f5e9; border-left:4px solid #4caf50; padding:12px 16px; margin:16px 0; }}
.warn {{ background:#ffebee; border-left:4px solid #d9534f; padding:12px 16px; margin:16px 0; }}
.small {{ font-size:12px; color:#666; }} li {{ line-height:1.8; }}
</style></head><body>
<h1>怎么排除 2024年2月那波行情</h1>
<p class="small">核心矛盾：直接删那段日期是"马后炮"，实盘里你不会提前知道哪天是下一个2024年2月。要用当日收盘后就能观测的指标来过滤。</p>

<div class="warn"><b>结论先行：能排除，但排除后策略就不赚钱了。</b>
用「全市场跌停家数」这个当日可观测指标过滤极端恐慌后的报复性反弹，新底部口径胜率从 71.5% 掉到 <b>46.9%</b>、5日均收益从 +8.43% 变成 <b>-0.47%</b>。
旧区间低位口径同样从 64.7%/+6.15% 掉到 45.8%/-0.19%。<b>两个口径一致说明：这个形态的收益本质来自极端反弹行情，而不是常态Alpha。</b></div>

<h2>一、为什么"直接删2024-02"是错的</h2>
<table><tr><th>做法</th><th>新底部口径保留样本</th><th>胜率</th><th>5日均</th><th>问题</th></tr>
<tr><td>硬删2024-02（马后炮）</td><td>665</td><td class="up">52.0%</td><td class="up">+0.29%</td><td>回测可用，但实盘无法复制——你不知道下一个极端月是哪个月</td></tr>
<tr><td>事前跌停过滤</td><td>384</td><td class="down">46.9%</td><td class="down">-0.47%</td><td>实盘可执行，但暴露真相：扣掉所有这类行情后策略失效</td></tr></table>
<p>两者差距（52% vs 47%）来自哪里？因为 2024年2月不是唯一一次。<b>2015股灾、2016熔断、2018熊市、2020疫情</b>都有同样的"极端恐慌→报复反弹"，每次底部反转信号都会大量出现且大涨。
硬删只去掉了2024年一次，事前过滤把历史上所有同类事件都去掉了——后者才是真实的常态表现。</p>

<h2>二、事前过滤器设计</h2>
<p><b>观测指标</b>：当日全市场跌停家数（regime_history 的 limit_down 字段，收盘后即可获得）。</p>
<p><b>规则</b>：某日跌停家数 ≥ 阈值 → 触发恐慌事件；其后 N 个交易日内产生的所有底部反转信号一律不做。理由：流动性危机后的V型修复是政策/情绪驱动的普涨，不是个股层面的可复制信号。</p>
<div class="note"><b>不是前视偏差：</b>信号本身在收盘确认（用的是当日收盘价），跌停家数也是当日收盘数据。恐慌日当天及之后的窗口内不进场，在信号生成时点完全可执行。</div>
<p><b>泛化性验证</b>：历史上单日跌停≥100家的日子共80天，分布在对2015(31天)、2016(11天)、2018(8天)、2024(10天)、2020(5天)等多个年份——这是通用规则，不是为2024年量身定制。</p>

<h2>三、过滤强度对比（新底部 / 旧区间低位 双口径）</h2>
<table><tr><th>过滤规则</th><th>屏蔽交易日</th><th colspan="3">新趋势底部口径</th><th colspan="3">旧区间低位口径</th></tr>
<tr><th></th><th></th><th>保留样本</th><th>胜率</th><th>5日均</th><th>保留样本</th><th>胜率</th><th>5日均</th></tr>
{rules_rows()}</table>
<div class="key"><b>过滤强度与结果的关系：</b>越严格（跌停≥50家/屏蔽5日）保留样本越少（288条）、胜率越低（43.7%）、收益越负（-1.21%）；
越宽松（跌停≥500家）保留449条、48.3%/-0.10%。<b>无论怎么调参数，只要过滤掉极端反弹，策略就在盈亏平衡线附近或以下</b>——这不是参数没调好，是策略本质。</div>

<h2>四、"跌停≥100家/屏蔽10日"过滤后逐年表现</h2>
<table><tr><th>年份</th><th>保留样本</th><th>5日胜率</th><th>5日均收益</th></tr>{year_rows()}</table>
<div class="warn"><b>过滤后没有任何一年有稳定优势：</b>最好的2025年63.2%/+3.29%（仅19条），最差2018年33.9%/-3.48%、2024年26.1%/-1.90%。
2026年98条样本、47.4%/-0.45%。<b>收益分散且多为负，看不到可依赖的规律。</b></div>

<h2>五、2024年2月实际被屏蔽的交易日</h2>
<p class="small">{feb_str}</p>
<p>2月5日单日1255家跌停是全市场冰点（恐慌触发日），其后10个交易日（2/6起至春节后）全部屏蔽——正是那波反弹的主要涨幅区间。</p>

<h2>六、给你的最终建议</h2>
<ol>
<li><b>技术上可以排除</b>：用跌停家数阈值，推荐"≥100家/屏蔽10日"，实盘可执行、不引入前视偏差。规则已做成脚本，阈值可调。</li>
<li><b>但更重要的是理解后果</b>：排除后策略从"71.5%胜率"变成"46.9%胜率、负收益"。这告诉你——<b>这个形态从来就不是稳定的选股Alpha，而是"赌极端恐慌后普涨"的行情Beta</b>。</li>
<li><b>两条路选一条</b>：
  <ul>
  <li>如果你要的是**常驻策略**：放弃这个形态，过滤后它不成立；</li>
  <li>如果你接受**事件驱动投机**：那就明确它只在"极端恐慌确认后"做，且要解决"如何区分报复性反弹会来 vs 继续阴跌"——这需要另一个择时模型，不是底部形态本身能回答的。</li>
  </ul>
</li>
<li><b>方法论收获</b>：以后评估任何"高胜率形态"，都先问一句"扣掉极端行情后还剩什么"。本次两次验证（剔2024、跌停过滤）都指向同一答案，可信度高。</li>
</ol>
<div class="warn"><b>局限：</b>跌停家数阈值基于全市场，未区分跌停原因（系统性危机 vs 个股利空）；屏蔽窗口固定10日，未做自适应；这些不影响"策略收益依赖极端行情"这一核心结论。</div>
<p class="small">脚本 tools/extreme_rebound_filter.py · 报告 tools/extreme_rebound_report.py · 数据 regime_history（2011-2026）</p>
</body></html>"""
out = ROOT / "out" / "extreme_rebound_report.html"
out.write_text(html, encoding="utf-8")
print(f"报告生成: {out} ({len(html)} 字符)")
