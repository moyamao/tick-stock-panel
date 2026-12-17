"""深跌金针探底形态研究报告生成器。"""
from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
R = json.loads((ROOT / "out" / "golden_needle_study.json").read_text(encoding="utf-8"))


def pct(x, sign=False):
    return f"{x*100:+.2f}%" if sign else f"{x*100:.1f}%"


def cls(x):
    return "up" if x > 0 else ("down" if x < 0 else "")


def horizon_rows(name: str) -> str:
    out = ""
    s = R["versions"][name]
    for label, key in [("全期", "all"), ("剔除2024", "ex2024"),
                       ("极端行情过滤后", "filtered_extreme"), ("对照组(随机)", "control")]:
        cells = ""
        for h in [1, 3, 5, 10, 20]:
            v = s[key].get(f"f{h}", {})
            cells += (f'<td class="{cls(v.get("mean",0))}">{pct(v.get("win",0))}</td>'
                      f'<td class="{cls(v.get("mean",0))}">{pct(v.get("mean",0),True)}</td>')
        out += f"<tr><td>{name+' · ' if name=='strict' else ''}{label}</td>{cells}</tr>"
    return out


def layer_rows(name: str, dim: str) -> str:
    out = ""
    for k, v in R["versions"][name][dim].items():
        out += (f'<tr><td>{k}</td><td>{v["n"]}</td>'
                f'<td class="{cls(v["mean"])}">{pct(v["win"])}</td>'
                f'<td class="{cls(v["mean"])}">{pct(v["mean"],True)}</td>'
                f'<td class="{cls(v["median"])}">{pct(v["median"],True)}</td></tr>')
    return out


def year_rows(name: str) -> str:
    out = ""
    for y, v in sorted(R["versions"][name]["by_year"].items()):
        f5 = v["f5"]
        mark = ' class="hot"' if "(2024,)" in y else ""
        out += (f'<tr{mark}><td>{y.strip("()")}</td><td>{v["n"]}</td>'
                f'<td class="{cls(f5["mean"])}">{pct(f5["win"])}</td>'
                f'<td class="{cls(f5["mean"])}">{pct(f5["mean"],True)}</td></tr>')
    return out


def grid_rows() -> str:
    out = ""
    for x in R["grid"]:
        flag = ' class="hot"' if x["flt_win"] > 0.5 and x["flt_mean"] > 0 and x["flt_n"] >= 30 else ""
        out += (f'<tr{flag}><td>跌≥{x["drop"]:.0%} / 影≥{x["shadow"]:.0%} / 量≥{x["vol"]:.1f}x</td>'
                f'<td>{x["n"]}</td><td class="{cls(x["mean"])}">{pct(x["win"])}</td>'
                f'<td class="{cls(x["mean"])}">{pct(x["mean"],True)}</td>'
                f'<td>{x["ex24_n"]}</td><td class="{cls(x["ex24_mean"])}">{pct(x["ex24_win"])}</td>'
                f'<td class="{cls(x["ex24_mean"])}">{pct(x["ex24_mean"],True)}</td>'
                f'<td>{x["flt_n"]}</td><td class="{cls(x["flt_mean"])}">{pct(x["flt_win"])}</td>'
                f'<td class="{cls(x["flt_mean"])}">{pct(x["flt_mean"],True)}</td></tr>')
    return out


vs = R["versions"]["strict"]
vl = R["versions"]["loose"]
f5 = vs["all"]["f5"]
f5ex = vs["ex2024"]["f5"]
f5flt = vs["filtered_extreme"]["f5"]
f5ctl = vs["control"]["f5"]
f10flt = vs["filtered_extreme"]["f10"]
f20flt = vs["filtered_extreme"]["f20"]

html = f"""<!DOCTYPE html>
<html lang="zh-CN"><head><meta charset="UTF-8"><title>深跌金针探底形态研究</title>
<style>
body {{ font-family: -apple-system,'PingFang SC',sans-serif; max-width:1200px; margin:0 auto; padding:24px; color:#222; background:#fafafa; }}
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
.warn {{ background:#ffebee; border-left:4px solid #d9534f; padding:12px 16px; margin:16px 0; }}
.small {{ font-size:12px; color:#666; }} li {{ line-height:1.8; }}
</style></head><body>
<h1>「半年深跌 + 金针探底 + 放量」形态研究</h1>
<p class="small">全历史 2011-2026 日线 1338 万行 · 严格版 {R['event_count']['strict']} 条 / 放宽版 {R['event_count']['loose']} 条 · 按你的定义建模</p>

<div class="key"><b>直接回答你的问题：</b>严格版金针探底信号后 <b>5日胜率 {pct(f5['win'])}、均收益 {pct(f5['mean'],True)}</b>（对照组仅 {pct(f5ctl['win'])}/{pct(f5ctl['mean'],True)}）。
但这是全期数字——<b>剔除2024后降到 {pct(f5ex['win'])}/{pct(f5ex['mean'],True)}，再用极端行情过滤后剩 {pct(f5flt['win'])}/{pct(f5flt['mean'],True)}</b>。
好消息：和之前几个形态不同，<b>过滤后仍优于对照组，保留了一点真实优势</b>。坏消息：这个优势只在5日窗口存在，10日、20日过滤后全部转负。</div>

<h2>一、形态的精确定义</h2>
<table><tr><th>条件</th><th>严格版（用户原话口径）</th><th>放宽版</th></tr>
<tr><td>半年深跌</td><td>从近120日高点回撤 ≥50%（探索到70%）</td><td>同</td></tr>
<tr><td>某日再急跌</td><td>盘中最低较昨收跌 ≥5%</td><td>≥4%</td></tr>
<tr><td><b>金针探底K线</b></td><td>下影线占全幅 ≥50% 且下影线长度≥昨收3%</td><td>≥40% 且≥2%</td></tr>
<tr><td>当天拉回</td><td>收盘&gt;开盘（收阳）且收盘≥昨收98%</td><td>收盘≥昨收97%</td></tr>
<tr><td>放量</td><td>成交额/20日均额 ≥1.5x</td><td>≥1.3x</td></tr></table>
<div class="note"><b>和之前形态的关键区别：</b>这次真正建模了「金针探底」的K线结构——长下影线 + 收盘拉回。之前几版只看"盘中跌、收盘涨"，没有约束下影线形态，会混入大量普通反弹。<b>金针探底是更精确、更有信息量的形态。</b></div>

<h2>二、前瞻收益：严格版全时间窗</h2>
<table><tr><th rowspan="2">口径</th><th colspan="2">1日</th><th colspan="2">3日</th><th colspan="2">5日</th><th colspan="2">10日</th><th colspan="2">20日</th></tr>
<tr>{'<th>胜率</th><th>均收益</th>'*5}</tr>
{horizon_rows('strict')}
</table>
<div class="warn"><b>持有期越长，衰减越剧烈：</b>全期20日胜率73.4%/+16.41%看着惊人，但极端行情过滤后<b>20日崩到 {pct(f20flt['win'])}/{pct(f20flt['mean'],True)}</b>，10日也只有 {pct(f10flt['win'])}/{pct(f10flt['mean'],True)}。
只有 5 日窗口在过滤后仍为正（{pct(f5flt['win'])}/{pct(f5flt['mean'],True)}）。<b>说明即使有alpha，也是极短命的反弹脉冲，不是趋势反转——别拿长线持有。</b></div>

<h2>三、分层：什么条件下胜率最高（严格版全期）</h2>
<h3>按跌幅深度</h3>
<table><tr><th>半年累计跌幅</th><th>样本</th><th>5日胜率</th><th>5日均</th><th>5日中位</th></tr>{layer_rows('strict','by_drop')}</table>
<h3>按下影线长度</h3>
<table><tr><th>下影线占全幅</th><th>样本</th><th>5日胜率</th><th>5日均</th><th>5日中位</th></tr>{layer_rows('strict','by_shadow')}</table>
<h3>按放量倍数</h3>
<table><tr><th>放量倍数</th><th>样本</th><th>5日胜率</th><th>5日均</th><th>5日中位</th></tr>{layer_rows('strict','by_volume')}</table>
<div class="key"><b>跌得越深越强：</b>跌60~70%胜率73.1%/+11.44%，跌50~60%只有64.8%/+6.06%（跌≥70%仅6条，不具统计意义）。
<b>放量2~3x最优</b>（68.1%/+8.24%），放到3x以上反而降到63.6%/+4.80%——过度放量可能是恐慌性换手，不是有效承接。下影线长度与胜率无明显单调关系。</div>

<h2>四、年度稳定性与2024偏差</h2>
<table><tr><th>年份</th><th>样本</th><th>5日胜率</th><th>5日均收益</th></tr>{year_rows('strict')}</table>
<div class="warn"><b>2024年又是最大贡献者：</b>137条、98.5%胜率/+20.79%。剔除后各年大多50~60%——2015年48.2%/+1.76%、2018年52.9%/+0.42%、2022年58.6%/+3.88%、2026年62.2%/+1.72%。
值得注意：<b>2026年至今76条、62.2%/+1.72%，是近年表现较好的</b>——这个形态今年仍活跃（样本量也够）。</div>

<h2>五、参数网格（27组，重点看过滤后三列）</h2>
<table><tr><th>参数组合</th><th>样本</th><th>全期胜率</th><th>全期均</th><th>剔2024样本</th><th>剔2024胜率</th><th>剔2024均</th><th>过滤后样本</th><th>过滤后胜率</th><th>过滤后均</th></tr>{grid_rows()}</table>
<div class="note"><b>27组中16组过滤后仍胜率&gt;50%且均收益为正</b>，但样本量靠谱（≥30条）且为正的组合集中在<b>跌幅50~60%、下影线40~50%、放量1.3~1.5x</b>区域。
跌70%的组收益高但只有3~14条样本，不可依赖。<b>最优不是"跌得极端深+下影极长"，而是"够深(50~60%)+温和放量(1.3~1.5x)"。</b></div>

<h2>六、放宽版对照（稳健性）</h2>
<table><tr><th>口径</th><th>样本</th><th>5日胜率</th><th>5日均</th><th>5日中位</th></tr>
<tr><td>放宽版 · 全期</td><td>{vl['all']['f5']['n']}</td><td class="up">{pct(vl['all']['f5']['win'])}</td><td class="up">{pct(vl['all']['f5']['mean'],True)}</td><td>{pct(vl['all']['f5']['median'],True)}</td></tr>
<tr><td>放宽版 · 过滤后</td><td>{vl['filtered_extreme']['f5']['n']}</td><td>{pct(vl['filtered_extreme']['f5']['win'])}</td><td>{pct(vl['filtered_extreme']['f5']['mean'],True)}</td><td>{pct(vl['filtered_extreme']['f5']['median'],True)}</td></tr>
<tr><td>放宽版 · 对照组</td><td>{vl['control']['f5']['n']}</td><td>{pct(vl['control']['f5']['win'])}</td><td>{pct(vl['control']['f5']['mean'],True)}</td><td>{pct(vl['control']['f5']['median'],True)}</td></tr></table>
<div class="warn"><b>放宽条件后优势基本消失：</b>过滤后放宽版 51.2%/+0.39%，对照组 49.3%/+0.41%——收益甚至低于随机。<b>说明严格的K线形态约束（下影线≥50%、急跌≥5%、放量≥1.5x）是这个信号有效的必要条件，不能放松。</b></div>

<h2>七、实操结论</h2>
<ol>
<li><b>这是目前所有形态里质量最高的一个。</b>严格定义在极端行情过滤后仍有 54%/+0.74%（对照组41.8%/-0.23%），是唯一保留正优势的形态——因为"金针探底"的下影线结构确实捕捉了恐慌性抛售后的承接盘。</li>
<li><b>只用严格版，别放宽。</b>放宽版过滤后和随机无异。严守：盘中跌≥5%、下影线≥全幅50%、收阳拉回、放量≥1.5x。</li>
<li><b>只做5日短线，别恋战。</b>过滤后只有5日窗口为正，10日/20日全转负——这是反弹脉冲不是趋势反转，5日内兑现。</li>
<li><b>参数用"跌50~60% + 放量1.3~1.5x"最稳。</b>跌70%样本太少，放量超3x反而更差。</li>
<li><b>预期打折：</b>别拿全期66.8%/+7.3%当目标，那是2024贡献的。诚实预期是过滤后54%/+0.74%（5日），且2026年该形态仍活跃（76条/62.2%）。</li>
<li><b>仍需叠加择时：</b>结合前面结论，极端恐慌批量出现时（跌停家数暴增）反而要避开——那时是普涨Beta不是形态Alpha。</li>
</ol>
<div class="warn"><b>局限：</b>涨跌停无法成交未建模（金针日收阳一般可买，问题不大）；下影线用日线OHLC计算，未验证盘中真实成交路径；5日+0.74%的优势较薄，扣除滑点成本后可能归零，实盘前需用近1年数据再验证。</div>
<p class="small">研究脚本 tools/golden_needle_study.py · 报告 tools/golden_needle_report.py · 全参数可命令行调整</p>
</body></html>"""
out = ROOT / "out" / "golden_needle_report.html"
out.write_text(html, encoding="utf-8")
print(f"报告生成: {out} ({len(html)} 字符)")
