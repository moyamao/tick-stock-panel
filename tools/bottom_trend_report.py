"""「较长时间大幅下跌后的底部」形态研究报告生成器。"""
from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
R = json.loads((ROOT / "out" / "bottom_trend_study.json").read_text(encoding="utf-8"))


def pct(x, sign=False):
    return f"{x*100:+.2f}%" if sign else f"{x*100:.1f}%"


def cls(x):
    return "up" if x > 0 else ("down" if x < 0 else "")


def variant_rows() -> str:
    out = ""
    labels = {
        "no_bottom": "无底部约束（纯杀跌放量信号）",
        "old_range_low": "旧口径：近60日区间下25%",
        "new_downtrend": "新口径：长期下跌底部（回撤30%+空头+15日+低位20%）",
        "new_no_duration": "新口径去掉「持续时长」约束",
        "strict_downtrend": "严格版：回撤40%+持续15日+空头+底部10%",
    }
    for k, label in labels.items():
        v = R["variants"][k]
        out += (f'<tr><td>{label}</td><td>{v["A_n"]}</td>'
                f'<td class="{cls(v["A_mean"])}">{pct(v["A_win"])}</td>'
                f'<td class="{cls(v["A_mean"])}">{pct(v["A_mean"],True)}</td>'
                f'<td>{v["A_ex24_n"]}</td>'
                f'<td class="{cls(v["A_ex24_mean"])}">{pct(v["A_ex24_win"])}</td>'
                f'<td class="{cls(v["A_ex24_mean"])}">{pct(v["A_ex24_mean"],True)}</td></tr>')
    return out


def horizon_row(key: str, label: str) -> str:
    s = R["variants"][key]["A_all_horizons"]
    cells = ""
    for h in [1, 3, 5, 10, 20]:
        v = s.get(f"f{h}", {})
        cells += (f'<td class="{cls(v.get("mean",0))}">{pct(v.get("win_rate",0))}</td>'
                  f'<td class="{cls(v.get("mean",0))}">{pct(v.get("mean",0),True)}</td>')
    return f"<tr><td>{label}</td>{cells}</tr>"


def year_rows() -> str:
    out = ""
    for k, v in sorted(R["A_by_year"].items()):
        f5 = v["f5"]
        mark = ' class="hot"' if "(2024,)" in k else ""
        out += (f'<tr{mark}><td>{k.strip("()")}</td><td>{v["n"]}</td>'
                f'<td class="{cls(f5["win_rate"]-0.5)}">{pct(f5["win_rate"])}</td>'
                f'<td class="{cls(f5["mean"])}">{pct(f5["mean"],True)}</td></tr>')
    return out


def depth_rows() -> str:
    out = ""
    for k, v in R["A_by_dropdepth"].items():
        out += (f'<tr><td>{k}</td><td>{v["n"]}</td>'
                f'<td class="{cls(v["win"]-0.5)}">{pct(v["win"])}</td>'
                f'<td class="{cls(v["mean"])}">{pct(v["mean"],True)}</td>'
                f'<td class="{cls(v["median"])}">{pct(v["median"],True)}</td></tr>')
    return out


def grid_rows() -> str:
    out = ""
    for x in R["grid"]:
        good = x["ex24_win"] > 0.5 and x["ex24_mean"] > 0.01
        flag = ' class="hot"' if good else ""
        out += (f'<tr{flag}><td>回撤≥{x["drop"]:.0%} / 持续≥{x["dur"]}日 / 低位≤{x["low"]:.0%}</td>'
                f'<td>{x["n"]}</td><td class="{cls(x["mean"])}">{pct(x["win"])}</td>'
                f'<td class="{cls(x["mean"])}">{pct(x["mean"],True)}</td>'
                f'<td>{x["ex24_n"]}</td>'
                f'<td class="{cls(x["ex24_mean"])}">{pct(x["ex24_win"])}</td>'
                f'<td class="{cls(x["ex24_mean"])}">{pct(x["ex24_mean"],True)}</td></tr>')
    return out


vnew = R["variants"]["new_downtrend"]
vold = R["variants"]["old_range_low"]
vnone = R["variants"]["no_bottom"]
vnodur = R["variants"]["new_no_duration"]

html = f"""<!DOCTYPE html>
<html lang="zh-CN"><head><meta charset="UTF-8"><title>长期下跌底部形态研究</title>
<style>
body {{ font-family: -apple-system,'PingFang SC',sans-serif; max-width:1150px; margin:0 auto; padding:24px; color:#222; background:#fafafa; }}
h1 {{ font-size:24px; border-bottom:3px solid #333; padding-bottom:10px; }}
h2 {{ font-size:18px; margin-top:34px; border-left:4px solid #4caf50; padding-left:10px; }}
h3 {{ font-size:15px; margin-top:20px; color:#444; }}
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
<h1>「较长时间大幅下跌后的底部」+ 杀跌放量上涨</h1>
<p class="small">回测 2015-01-01 ~ 2026-12-14 · 日线 1134 万行 / 5626 只 · 按你的澄清重定义「底部」</p>

<div class="warn"><b>先说最重要的结论：</b>按你说的「较长时间一段大幅下跌」重做底部后，全期数字更好看了（胜率 {pct(vnew['A_win'])}、5日均 {pct(vnew['A_mean'],True)}），
但<b>剔除2024年后只剩 {pct(vnew['A_ex24_win'])} / {pct(vnew['A_ex24_mean'],True)}</b>——而且2024年的490条样本里<b>458条集中在2月单月</b>（胜率99.6%、均+20%）。
换句话说，这个"底部"判据把 2024年2月那波深跌暴力反弹精准地"框"了进来，制造了高胜率假象。作为可复制的常态规律，它<b>不可靠</b>。</div>

<h2>一、「底部」的两种定义</h2>
<table><tr><th>口径</th><th>量化判据</th><th>问题</th></tr>
<tr><td><b>旧：区间低位</b></td><td>收盘价处于近60日 [最低,最高] 区间的下25%</td><td>只要今天跌得多就满足，可能只是"刚跌一两天"，不含"较长时间下跌"</td></tr>
<tr><td><b>新：趋势性下跌底部</b></td><td>① 从近120日高点回撤≥30% ② 高点形成于≥15个交易日前 ③ MA5&lt;MA20&lt;MA60 空头排列 ④ 处于近60日区间下20%</td><td>真正表达"较长时间一段大幅下跌后"；但更依赖特定极端行情</td></tr></table>
<p>信号部分不变（日内V反转：盘中最低较昨收跌≥5%、收盘翻红、放量≥1.5x），只替换底部定义，干净对比"底部"这一步的影响。</p>

<h2>二、新旧底部口径对照（核心）</h2>
<table><tr><th>底部口径</th><th>A样本</th><th>全期胜率</th><th>全期5日均</th><th>剔2024样本</th><th>剔2024胜率</th><th>剔2024均</th></tr>{variant_rows()}</table>
<div class="key"><b>三个层次的解读：</b>
<ol>
<li><b>不加底部约束根本不行</b>：纯杀跌放量信号胜率仅 {pct(vnone['A_win'])}、均 {pct(vnone['A_mean'],True)}——"底部"是必要条件，你的直觉是对的。</li>
<li><b>全期看新口径更强</b>：{pct(vnew['A_win'])} / {pct(vnew['A_mean'],True)} vs 旧口径 {pct(vold['A_win'])} / {pct(vold['A_mean'],True)}——因为新口径在2024年初捕获了那波深跌反弹。</li>
<li><b>剔2024后新口径反而更弱</b>：{pct(vnew['A_ex24_win'])} / {pct(vnew['A_ex24_mean'],True)} vs 旧口径 {pct(vold['A_ex24_win'])} / {pct(vold['A_ex24_mean'],True)}。<b>"较长时间下跌"这个约束本身不产生稳定alpha</b>，它只是让你在极端行情里抄到底。</li>
</ol></div>
<div class="note"><b>关于"持续时长"：</b>去掉≥15日约束后，剔2024表现反而更好（{pct(vnodur['A_ex24_mean'],True)} vs {pct(vnew['A_ex24_mean'],True)}）。
说明"跌得久"不等于"跌到位"——久跌的票可能继续阴跌；真正决定反弹的是<b>跌幅够深 + 当天放量V反转</b>，而不是跌了多久。</div>

<h2>三、新口径前瞻收益（全时间窗）</h2>
<table><tr><th rowspan="2">口径</th><th colspan="2">1日</th><th colspan="2">3日</th><th colspan="2">5日</th><th colspan="2">10日</th><th colspan="2">20日</th></tr>
<tr>{'<th>胜率</th><th>均收益</th>'*5}</tr>
{horizon_row('new_downtrend','长期下跌底部')}
{horizon_row('old_range_low','旧区间低位')}
</table>

<h2>四、跌幅深度分层（新口径）</h2>
<table><tr><th>从高点累计回撤</th><th>样本</th><th>5日胜率</th><th>5日均</th><th>5日中位</th></tr>{depth_rows()}</table>
<div class="key"><b>跌得越深越好，单调成立：</b>回撤≥50%的信号5日胜率74.9%、均+11.47%（中位+12.11%，非极端值拉动）；回撤30~40%只有64.1%/+3.65%。
但——这个单调性同样被2024年2月主导，见下一节。</div>

<h2>五、年度稳定性：2024年2月单月主导了一切</h2>
<table><tr><th>年份</th><th>样本</th><th>5日胜率</th><th>5日均收益</th></tr>{year_rows()}</table>
<div class="warn"><b>2024年：490条、95.9%胜率、+18.84%——其中458条（93%）集中在2月，那个月胜率99.6%、均+20.15%。</b>
这是2024年初微盘股雪球敲入后的极端超跌反弹，不是常态。其余年份：2022年64%/+2.57%最好，2015/2017/2018/2019年份胜率不足50%或收益为负，2026年48.7%/-0.23%。
<b>剔除2024年2月这一个月，整个策略的"高胜率"就不存在了。</b></div>

<h2>六、参数网格稳健性（27组，重点看剔2024列）</h2>
<table><tr><th>参数组合</th><th>样本</th><th>全期胜率</th><th>全期均</th><th>剔2024样本</th><th>剔2024胜率</th><th>剔2024均</th></tr>{grid_rows()}</table>
<div class="note"><b>网格揭示的两点：</b>
<ol>
<li><b>低位约束（low）比回撤幅度（drop）和时长（dur）更关键</b>：low=10%时各组剔2024收益稳定在+0.7~1.1%；low=30%时普遍掉到0%附近甚至为负。</li>
<li><b>回撤和时长在剔2024后几乎无差异</b>：drop从20%→40%、dur从10→30日，剔2024胜率都在52-55%窄幅波动。<b>说明"较长时间+大幅下跌"的边际贡献很小，真正起作用的是"当前处于极低位"。</b></li>
</ol></div>

<h2>七、实操结论</h2>
<ol>
<li><b>你的直觉"底部要经过较长时间大幅下跌"在方向上对，但要拆开看：</b>底部过滤确实必要（无约束胜率仅38%），但"跌得久"这个维度本身不加分，真正有效的是<b>跌得够深 + 当下在极低位</b>。</li>
<li><b>如果坚持用趋势性底部定义</b>，用参数：`从120日高点回撤≥30% + MA空头排列 + 近60日区间下10%`，不必强求"持续≥15日"。但这套东西剔除2024后月均收益仅+1%左右。</li>
<li><b>别拿全期+8%或74%胜率当预期。</b>那是2024年2月那波极端反弹贡献的；常态年份胜率50~64%、5日均+1~3%（且2026年为负）。</li>
<li><b>市场状态择时仍是最优补充：</b>结合上一份深化报告，ignite 启动期做、rally/ebb 不做，比单纯堆底部条件更有效。</li>
<li><b>这套形态的真实定位</b>：它是一个"深跌反弹"信号，在极端超跌后的普涨行情里胜率极高，但在震荡/阴跌市里接近随机。<b>适合作为"牛市抄底"工具，不适合作为常驻策略。</b></li>
</ol>
<div class="warn"><b>方法论说明：</b>新口径的 peak_aged 用 rolling_max(high.shift(dur), peak_window) 近似"峰值形成于dur日前"；均线用复权 close；信号前瞻收益从事件日收盘起算，无前视偏差；已剔除ST与股价<2元样本；2024年2月的事件聚集是数据事实，非脚本错误。</div>
<p class="small">研究脚本 tools/bottom_trend_study.py · 报告 tools/bottom_trend_report.py · 所有阈值可命令行调整</p>
</body></html>"""
out = ROOT / "out" / "bottom_trend_report.html"
out.write_text(html, encoding="utf-8")
print(f"报告生成: {out} ({len(html)} 字符)")
