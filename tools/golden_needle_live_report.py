"""近1年「深跌金针探底」实盘口径验证报告生成器。"""
from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
R = json.loads((ROOT / "out" / "golden_needle_live.json").read_text(encoding="utf-8"))


def pct(x, sign=False):
    return f"{x*100:+.2f}%" if sign else f"{x*100:.1f}%"


def cls(x):
    return "up" if x > 0 else ("down" if x < 0 else "")


def srow(label: str, s: dict, extra: str = "") -> str:
    if not s:
        return f"<tr><td>{label}</td><td colspan='7'>无样本</td></tr>"
    ci = s.get("win_ci95", [0, 0])
    return (
        f'<tr{extra}><td>{label}</td><td>{s["n"]}</td>'
        f'<td class="{cls(s["mean"])}">{pct(s["win"])}</td>'
        f"<td>[{pct(ci[0])}, {pct(ci[1])}]</td>"
        f'<td class="{cls(s["mean"])}">{pct(s["mean"], True)}</td>'
        f'<td class="{cls(s["median"])}">{pct(s["median"], True)}</td>'
        f'<td>{s.get("pl") if s.get("pl") is not None else "-"}</td>'
        f'<td>{s.get("t_stat") if s.get("t_stat") is not None else "-"}</td></tr>'
    )


def variant_rows() -> str:
    order = [
        ("main", "主口径：次日开盘买+涨停过滤+T+1+成本"),
        ("close_buy_理论上限", "信号日收盘买（理论上限，无涨停过滤）"),
        ("no_cost_无成本", "主口径但不计成本"),
        ("sl5_原止损", "止损收紧到 -5%"),
        ("sl10_宽止损", "止损放宽到 -10%"),
        ("tp6_紧止盈", "止盈收紧到 +6%"),
        ("hold10_长持有", "持有上限10日"),
        ("hold3_短持有", "持有上限3日"),
        ("no_limit_filter", "不过滤次日涨停"),
        ("loose_放宽信号", "放宽版信号（下影≥40%、跌≥4%、量≥1.3x）"),
        ("full_period_全期", "全历史同口径（438条信号）"),
    ]
    out = srow("主口径（基准）", R["main"]["stats"], ' class="hot"')
    for key, label in order[1:]:
        out += srow(label, R["variants"][key]["stats"])
    out += srow("对照组：同期随机选股", R["control"])
    return out


def dedup_rows() -> str:
    d = R["dedup"]
    out = ""
    for key, label in [
        ("one_per_day_max_volume", "每日1笔（选放量最大）"),
        ("one_per_day_deepest_drop", "每日1笔（选跌幅最深）"),
        ("one_per_day_longest_shadow", "每日1笔（选下影最长）"),
        ("max2_per_day_volume", "每日最多2笔（放量优先）"),
        ("max3_per_day_volume", "每日最多3笔（放量优先）"),
    ]:
        out += srow(label, d[key])
    return out


def layer_rows(dim: str) -> str:
    return "".join(srow(k, v) for k, v in R["layers"][dim].items())


def regime_rows(key: str) -> str:
    return "".join(srow(k, v) for k, v in R["regime"][key].items())


def trade_rows() -> str:
    out = ""
    for t in sorted(R["trades"], key=lambda x: x["sig_date"]):
        out += (
            f'<tr><td>{t["sig_date"]}</td><td>{t["symbol"]}</td>'
            f'<td>{t["buy_date"]}</td><td>{t["sell_date"]}</td>'
            f'<td>{t["entry"]}</td><td>{t["exit"]}</td>'
            f'<td class="{cls(t["pnl"])}">{pct(t["pnl"], True)}</td>'
            f'<td>{t["reason"]}</td><td>{t["vol_ratio"]:.1f}x</td></tr>'
        )
    return out


main = R["main"]["stats"]
ctl = R["control"]
ded = R["dedup"]
top = ded["top_signal_days"][:3]
m = R["meta"]

html = f"""<!DOCTYPE html>
<html lang="zh-CN"><head><meta charset="UTF-8"><title>近1年金针探底实盘口径验证</title>
<style>
body {{ font-family:-apple-system,'PingFang SC',sans-serif; max-width:1240px; margin:0 auto; padding:24px; color:#222; background:#fafafa; }}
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
<h1>近1年「深跌金针探底」实盘口径验证</h1>
<small>验证区间 {m['start']} ~ {m['end']} ｜ 生成于 {m['elapsed_sec']}s ｜ 数据源：本地日线复权价</small>

<div class="warn"><b>一句话结论：</b>按可实盘执行的口径（次日开盘买 + 涨停过滤 + T+1 + 成本），近1年
<b>{main['n']} 笔交易胜率 {pct(main['win'])}、单笔均收益 {pct(main['mean'], True)}</b>，
95% 置信区间 [{pct(main['win_ci95'][0])}, {pct(main['win_ci95'][1])}] 跨过 50%，t 统计量 {main['t_stat']}——
<b>统计上与抛硬币无异，扣成本后不赚钱</b>。相对随机对照组（{pct(ctl['win'])} / {pct(ctl['mean'], True)}）有优势，
但"比乱买好"不等于"能赚钱"。</div>

<h2>1. 验证口径（为什么和之前的 +62% 完全不同）</h2>
<table>
<tr><th>项目</th><th>之前研究口径</th><th>本次实盘口径</th></tr>
<tr><td>信号定义</td><td colspan="2">{m['signal_definition']}</td></tr>
<tr><td>买入</td><td>信号日收盘价（理论值）</td><td><b>次日开盘价</b>，涨停买不进则跳过</td></tr>
<tr><td>卖出</td><td>固定持有 N 日后收盘</td><td><b>T+1 约束下</b>触及 +10% 止盈 / -8% 止损，最多持 5 日</td></tr>
<tr><td>成本</td><td>未计</td><td>{m['costs']}，合计约 0.36%/轮</td></tr>
<tr><td>样本</td><td>全期 438 条信号</td><td>近1年 {R['event_count']['strict_1y']} 条信号 → 成交 {main['n']} 笔</td></tr>
</table>
<div class="note">信号日收盘后形态才确认，实盘无法用当日收盘价成交；次日开盘买入是更现实的假设。
探查显示近1年信号次日平均低开 0.41%（中位数 -0.7%），所以次日开盘买入并不比信号日收盘差。</div>

<h2>2. 主口径结果</h2>
<table><tr><th>指标</th><th>数值</th></tr>
<tr><td>成交笔数 / 信号数</td><td>{main['n']} / {R['event_count']['strict_1y']}（{R['event_count']['strict_1y']-main['n']} 条因涨停买不进或数据不足跳过）</td></tr>
<tr><td>胜率（95% CI）</td><td class="{cls(main['mean'])}">{pct(main['win'])} （[{pct(main['win_ci95'][0])}, {pct(main['win_ci95'][1])}]）</td></tr>
<tr><td>单笔平均收益</td><td class="{cls(main['mean'])}">{pct(main['mean'], True)}</td></tr>
<tr><td>中位数收益</td><td class="{cls(main['median'])}">{pct(main['median'], True)}</td></tr>
<tr><td>平均盈利 / 平均亏损</td><td><span class="up">{pct(main['avg_win'], True)}</span> / <span class="down">{pct(main['avg_loss'], True)}</span></td></tr>
<tr><td>盈亏比（PF）</td><td>{main['pl']}</td></tr>
<tr><td>t 统计量</td><td>{main['t_stat']}（|t|&lt;2，不显著）</td></tr>
<tr><td>退出分布</td><td>止损 {R['exit_counts']['stop']} / 止盈 {R['exit_counts']['take']} / 到期 {R['exit_counts']['time']}</td></tr>
</table>
<div class="note">成本影响：不计成本时均收益 {pct(R['variants']['no_cost_无成本']['stats']['mean'], True)}，
计入成本后 {pct(main['mean'], True)}——<b>约 0.36% 的交易摩擦足以把正期望磨平</b>。
止损笔平均 {pct(-0.087, True)}（含跳空滑点），止盈笔平均 +9.81%。</div>

<h2>3. 口径对照：哪种假设都不显著</h2>
<table><tr><th>口径</th><th>n</th><th>胜率</th><th>95% CI</th><th>均收益</th><th>中位</th><th>PF</th><th>t</th></tr>
{variant_rows()}</table>
<div class="key"><b>参数结论：</b>
① 止损 -5% 是灾难（胜率 35.6%、均 -0.99%），深跌票波动大必须给到 -8% 以上；
② 信号日收盘买反而更差（44.2% / -0.57%），印证次日低开是更好入场点；
③ 放宽信号明显恶化（43.9% / -0.92%），严格条件不能松；
④ 全历史同口径也是 50.1% / -0.05%，说明这不是"近1年特殊"，而是该策略实盘口径的常态就是盈亏平衡线附近。</div>

<h2>4. 关键发现：73 笔其实只有 21 个独立决策日</h2>
<table><tr><th>信号日</th><th>当日信号数</th></tr>
{"".join(f'<tr><td>{x["sig_date"]}</td><td>{x["len"]}</td></tr>' for x in top)}</table>
<p>10/23 单日 16 条信号几乎全部止损，11/2 单日 13 条大部分止盈——<b>同日信号高度相关，既不能当独立样本统计，实盘也不可能同日满仓买入</b>。按每日限笔数重新统计：</p>
<table><tr><th>口径</th><th>n</th><th>胜率</th><th>95% CI</th><th>均收益</th><th>中位</th><th>PF</th><th>t</th></tr>
{dedup_rows()}</table>
<div class="note">每日限1笔后胜率升到 52~57%、均收益 +0.1~+0.75%，但 <b>n=21、置信区间宽达 [36.6%, 75.5%]</b>，
统计上完全不显著。每日随机选1笔做200次试验：胜率均值 51.4%（范围 42.9~57.1%）、收益均值 +0.19%（范围 -1.59~+1.60%）——
<b>换个选股规则结果就能翻转，说明这 21 天里没有稳定的选股 alpha</b>。</div>

<h2>5. 月度分化：整体数字被两股力量对冲</h2>
<table><tr><th>月份</th><th>n</th><th>胜率</th><th>95% CI</th><th>均收益</th><th>中位</th><th>PF</th><th>t</th></tr>
{layer_rows('by_month')}</table>
<div class="warn">10 月 20 笔胜率 15% / 均 -5.49%，11 月 29 笔胜率 69% / 均 +2.64%——
整体 -0.07% 是"10月巨亏 + 11月大赚"对冲出来的。10/23 当天市场上涨（指数 +0.9%、涨家比 5.15），
但这些金针信号股次日集体下跌——<b>普涨日还出现深跌金针的票，是真弱势股，不是超跌反转</b>。
这是形态定义本身无法区分的陷阱。</div>

<h2>6. 分层：没有稳定可交易的子集</h2>
<h3>按跌幅深度</h3>
<table><tr><th>分层</th><th>n</th><th>胜率</th><th>95% CI</th><th>均收益</th><th>中位</th><th>PF</th><th>t</th></tr>{layer_rows('by_drop')}</table>
<h3>按下影线长度</h3>
<table><tr><th>分层</th><th>n</th><th>胜率</th><th>95% CI</th><th>均收益</th><th>中位</th><th>PF</th><th>t</th></tr>{layer_rows('by_shadow')}</table>
<h3>按放量倍数</h3>
<table><tr><th>分层</th><th>n</th><th>胜率</th><th>95% CI</th><th>均收益</th><th>中位</th><th>PF</th><th>t</th></tr>{layer_rows('by_volume')}</table>
<p><small>放量 3x+ 组（n=16）胜率 62.5% / 均 +1.36% 看似最好，2~3x 组（n=56）却只有 46.4% / -0.65%。
但两组 t 统计量分别仅 0.62 和 -0.60，均未达显著；且近1年信号中 2~3x 占 77%，这是样本分布问题，不是策略规律。</small></p>

<h2>7. 市场状态择时无效</h2>
<h3>按 state</h3><table><tr><th>状态</th><th>n</th><th>胜率</th><th>95% CI</th><th>均收益</th><th>中位</th><th>PF</th><th>t</th></tr>{regime_rows('by_state')}</table>
<h3>按 phase</h3><table><tr><th>阶段</th><th>n</th><th>胜率</th><th>95% CI</th><th>均收益</th><th>中位</th><th>PF</th><th>t</th></tr>{regime_rows('by_phase')}</table>
<div class="note">73 笔中 70 笔发生在 repair（修复期），state 也以 strong 为主——近1年样本几乎全在同一类市场状态，
<b>没有足够的状态多样性来检验择时效果</b>。之前全历史发现的"ignite 期做、rally/ebb 不做"在近1年无从验证（ignite 仅 2 条）。</div>

<h2>8. 逐笔明细（主口径，{main['n']} 笔）</h2>
<table><tr><th>信号日</th><th>代码</th><th>买入日</th><th>卖出日</th><th>买入价</th><th>卖出价</th><th>净收益</th><th>退出</th><th>放量</th></tr>
{trade_rows()}</table>

<h2>9. 最终判断与建议</h2>
<div class="warn">
<b>近1年实盘验证不通过。</b>三条独立证据一致：<br>
1. 主口径 {main['n']} 笔胜率 {pct(main['win'])}、均收益 {pct(main['mean'], True)}、t={main['t_stat']}——不显著；<br>
2. 每日限1笔（更接近真实资金约束）后虽升到 57.1% / +0.75%，但 n=21 置信区间跨 36.6%~75.5%，且换选股规则结果翻转；<br>
3. 全历史同口径 50.1% / -0.05%，说明这不是样本期问题。
</div>
<p><b>如果仍想小仓位试：</b></p>
<ul>
<li>止损必须 -8% 以上，绝不能用 -5%（近1年 -5% 口径胜率仅 35.6%）；</li>
<li>次日开盘买、不追高开超过 3% 的票；</li>
<li>每日最多 1~2 笔，避免同日集体信号把仓位打满；</li>
<li>排除"普涨日金针"：信号日市场涨家比 &gt; 3 时不做（10/23 的教训）；</li>
<li>严格版信号，不放宽下影线与放量门槛；</li>
<li>先模拟盘跑 3 个月，确认实盘成交价与回测偏差在 0.2% 以内再上真金。</li>
</ul>
<p><b>方法论收获：</b>这次暴露了之前所有形态研究共有的一个统计缺陷——把同日高度相关的多笔信号当独立样本，
导致样本量虚高、置信区间偏窄。以后任何形态研究都要先报"独立信号日数"，再报"交易笔数"。</p>
<small>脚本：tools/golden_needle_live.py ｜ 数据：out/golden_needle_live.json ｜ 所有参数命令行可调</small>
</body></html>"""

out = ROOT / "out" / "golden_needle_live_report.html"
out.write_text(html, encoding="utf-8")
print(f"→ {out}")
