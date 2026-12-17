"""底部反转形态·深化分析报告生成器（市场状态 / 可成交性 / 参数网格 / 交易化）。"""
from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
R = json.loads((ROOT / "out" / "bottom_reversal_enhance.json").read_text(encoding="utf-8"))


def pct(x, sign=False):
    return f"{x*100:+.2f}%" if sign else f"{x*100:.1f}%"


def cls(x):
    return "up" if x > 0 else ("down" if x < 0 else "")


def state_table(key: str) -> str:
    out = ""
    for state, v in sorted(R[key]["state"].items(), key=lambda x: -x[1]["n"]):
        a, e = v["all"], v["ex2024"]
        out += (f'<tr><td>{state}</td><td>{v["n"]}</td>'
                f'<td class="{cls(a["mean"])}">{pct(a["win_rate"])}</td>'
                f'<td class="{cls(a["mean"])}">{pct(a["mean"],True)}</td>'
                f'<td>{e["n"]}</td>'
                f'<td class="{cls(e["mean"])}">{pct(e["win_rate"])}</td>'
                f'<td class="{cls(e["mean"])}">{pct(e["mean"],True)}</td></tr>')
    return out


def phase_table(key: str) -> str:
    out = ""
    for state, v in sorted(R[key]["phase"].items(), key=lambda x: -x[1]["n"]):
        a, e = v["all"], v["ex2024"]
        out += (f'<tr><td>{state}</td><td>{v["n"]}</td>'
                f'<td class="{cls(a["mean"])}">{pct(a["win_rate"])}</td>'
                f'<td class="{cls(a["mean"])}">{pct(a["mean"],True)}</td>'
                f'<td class="{cls(e["mean"])}">{pct(e["win_rate"])}</td>'
                f'<td class="{cls(e["mean"])}">{pct(e["mean"],True)}</td></tr>')
    return out


def trad_rows() -> str:
    out = ""
    for name, k in [("A 日内V反转", "A"), ("B 跨日反转", "B")]:
        t = R[f"tradability_{k}"]
        out += (f'<tr><td>{name}</td><td>{t["n_total"]}</td>'
                f'<td>{t["n_event_limit_up"]} ({pct(t["pct_event_limit_up"])})</td>'
                f'<td>{t["n_next_day_limit_up"]} ({pct(t["pct_next_day_limit_up"])})</td>'
                f'<td>{t["n_tradable"]}</td></tr>')
    return out


def trad_buy_rows() -> str:
    out = ""
    for name, k in [("A 日内V反转", "A"), ("B 跨日反转", "B")]:
        t = R[f"tradability_{k}"]
        for label, key in [("事件日收盘买入(理论)", "close_buy_f5"),
                           ("次日开盘买入(全部)", "nextopen_buy_all_f5"),
                           ("次日开盘买入(剔除涨停)", "nextopen_buy_tradable_f5"),
                           ("　└ 剔除2024后", "nextopen_buy_tradable_ex2024_f5")]:
            s = t[key]
            out += (f'<tr><td>{name} · {label}</td><td>{s.get("n",0)}</td>'
                    f'<td class="{cls(s.get("mean",0))}">{pct(s.get("win_rate",0))}</td>'
                    f'<td class="{cls(s.get("mean",0))}">{pct(s.get("mean",0),True)}</td>'
                    f'<td>{pct(s.get("median",0),True)}</td></tr>')
    return out


def grid_table() -> str:
    out = ""
    for x in R["grid"]:
        flag = " ★" if x["crash"] >= 0.05 and x["vol_mult"] <= 1.5 and x["bottom"] <= 0.25 else ""
        out += (f'<tr><td>{x["crash"]:.0%} / {x["vol_mult"]:.1f}x / ≤{x["bottom"]:.0%}{flag}</td>'
                f'<td>{x["A_n"]}</td>'
                f'<td class="{cls(x["A_mean"])}">{pct(x["A_win"])}</td>'
                f'<td class="{cls(x["A_mean"])}">{pct(x["A_mean"],True)}</td>'
                f'<td class="{cls(x["A_ex24_mean"])}">{pct(x["A_ex24_win"])}</td>'
                f'<td class="{cls(x["A_ex24_mean"])}">{pct(x["A_ex24_mean"],True)}</td></tr>')
    return out


def sim_table() -> str:
    items = [
        ("A · +10%/-5% 持有10日", "sim_A"),
        ("A · 剔除2024", "sim_A_ex2024"),
        ("A · +6%止盈/-5%", "sim_A_tp6"),
        ("A · +10%止盈/-8%", "sim_A_sl8"),
        ("B · +10%/-5% 持有10日", "sim_B"),
        ("B · 剔除2024", "sim_B_ex2024"),
    ]
    out = ""
    for label, key in items:
        s = R[key]["summary"]
        ec = s.get("exit_counts", {})
        out += (f'<tr><td>{label}</td><td>{s.get("n",0)}</td>'
                f'<td class="{cls(s.get("mean",0))}">{pct(s.get("win_rate",0))}</td>'
                f'<td class="{cls(s.get("mean",0))}">{pct(s.get("mean",0),True)}</td>'
                f'<td>{s.get("profit_factor")}</td>'
                f'<td>止{ec.get("stop",0)} / 盈{ec.get("take",0)} / 期{ec.get("time",0)}</td></tr>')
    return out


def trade_rows() -> str:
    out = ""
    for t in R["sim_A"]["trades"][-15:]:
        out += (f'<tr><td>{t["buy_date"]}</td><td>{t["symbol"]}</td><td>{t["entry"]}</td>'
                f'<td>{t["exit"]}</td>'
                f'<td class="{cls(t["pnl"])}">{pct(t["pnl"],True)}</td><td>{t["reason"]}</td></tr>')
    return out


# 关键统计
sa = R["sim_A"]["summary"]
sa_ex = R["sim_A_ex2024"]["summary"]
tz = R["tradability_A"]
grid = R["grid"]
# 网格中剔除2024后仍 >50% 胜率且均收益为正的组数
robust = [x for x in grid if x["A_ex24_win"] > 0.5 and x["A_ex24_mean"] > 0]
grid_deep = [x for x in grid if x["bottom"] == 0.15 and x["crash"] >= 0.05 and x["vol_mult"] <= 1.5]

html = f"""<!DOCTYPE html>
<html lang="zh-CN"><head><meta charset="UTF-8"><title>底部反转形态·深化分析</title>
<style>
body {{ font-family: -apple-system,'PingFang SC',sans-serif; max-width:1150px; margin:0 auto; padding:24px; color:#222; background:#fafafa; }}
h1 {{ font-size:24px; border-bottom:3px solid #333; padding-bottom:10px; }}
h2 {{ font-size:18px; margin-top:34px; border-left:4px solid #4caf50; padding-left:10px; }}
h3 {{ font-size:15px; margin-top:20px; color:#444; }}
table {{ border-collapse:collapse; width:100%; background:#fff; font-size:12.5px; margin:10px 0; }}
th,td {{ border:1px solid #ddd; padding:6px 9px; text-align:left; }}
th {{ background:#f0f0f0; font-weight:600; }}
.up {{ color:#d9534f; font-weight:600; }} .down {{ color:#3a8b3a; font-weight:600; }}
.note {{ background:#fff8e1; border-left:4px solid #f0ad4e; padding:12px 16px; margin:16px 0; }}
.key {{ background:#e8f5e9; border-left:4px solid #4caf50; padding:12px 16px; margin:16px 0; }}
.warn {{ background:#ffebee; border-left:4px solid #d9534f; padding:12px 16px; margin:16px 0; }}
.small {{ font-size:12px; color:#666; }} li {{ line-height:1.8; }}
.toc {{ background:#fff; padding:12px 20px; border:1px solid #ddd; }}
.toc a {{ color:#2c6; text-decoration:none; margin-right:18px; line-height:2; }}
</style></head><body>
<h1>「底部杀跌 → 放量上涨」形态 · 深化分析</h1>
<p class="small">数据 2015-01-01 ~ 2026-12-14 · {R['event_count']['A']} 条 A 形态 / {R['event_count']['B']} 条 B 形态 · 在基础事件研究上追加四个可执行性验证</p>
<div class="toc"><b>目录：</b><a href="#s1">① 市场状态过滤</a><a href="#s2">② 可成交性</a><a href="#s3">③ 参数稳健性</a><a href="#s4">④ 交易化模拟</a><a href="#s5">⑤ 结论与用法</a></div>

<div class="key"><b>一句话结论：</b>这个形态是<span class="up">真信号</span>，但必须叠加三个条件才有实战价值 ——
①<b>够深</b>（杀跌≥7%、底部≤15%）②<b> excl.2024 的诚实预期</b>（5日均+1~3%，不是+6%）③<b>强趋势/修复期才做、rally 反弹期不做</b>。
做成 +10%/-5% 策略后全期胜率 {pct(sa['win_rate'])}、单笔均 {pct(sa['mean'],True)}、盈亏比 {sa['profit_factor']}，但剔除 2024 后降到 {pct(sa_ex['win_rate'])}/{pct(sa_ex['mean'],True)}/PF {sa_ex['profit_factor']}。</div>

<h2 id="s1">一、市场状态过滤：什么时候信号才有效</h2>
<p>用 regime_history（全市场情绪状态）给每个事件打标签，看同一形态在不同市场环境下表现。全部按「5日持有、收盘买入」口径。</p>
<h3>按 state（5 档强弱）</h3>
<table><tr><th>市场状态</th><th>样本</th><th>全期胜率</th><th>全期5日均</th><th>剔2024样本</th><th>剔2024胜率</th><th>剔2024均</th></tr>{state_table('state_A')}</table>
<div class="warn"><b>最重要的发现：</b>全期看似「strong 市最好」（66.3%/+7.19%）、「range 震荡市最强」（88.5%/+11.38%），但<b>剔除2024后这些优势几乎消失</b>（strong 降到 53.1%/+0.62%，range 降到 55.3%/+0.53%）。
真正在剔2024后仍稳定为正的是 <b>lean_strong（偏强）54.4%/+3.23%</b> 和 <b>lean_weak（偏弱）52.7%/+1.60%</b> —— 说明这个形态在<b>极端情绪市里的高胜率是2024泡沫造成的幻觉</b>。</div>
<h3>按 phase（6 阶段情绪周期）</h3>
<table><tr><th>阶段</th><th>样本</th><th>全期胜率</th><th>全期5日均</th><th>剔2024胜率</th><th>剔2024均</th></tr>{phase_table('state_A')}</table>
<div class="key"><b>可操作的阶段过滤：</b>剔除2024后，<b>ignite（启动期）67.1%/+2.55%</b> 表现最好且样本量尚可（152条）；
<b>climax（高潮期）76.1%/+16.2%</b> 收益最高但仅90条样本、且是2024产物，不可依赖；
<b>rally（反弹期）41.2%/-1.24%</b> 和 <b>ebb（退潮期）33%/-0.6%</b> 明确为负 —— 反弹中的V反转多是诱多，应回避。</div>

<h2 id="s2">二、可成交性：涨停买不进、隔夜跳空会吃掉多少收益</h2>
<p>基础研究用「事件日收盘买入」的理论价。实盘有两个障碍：放量上涨日可能已封涨停买不进；次日开盘往往高开，买入价被抬高。</p>
<h3>涨停样本占比</h3>
<table><tr><th>形态</th><th>总事件</th><th>事件日涨停</th><th>次日涨停(买不进)</th><th>理论可买样本</th></tr>{trad_rows()}</table>
<h3>不同买入口径的 5 日前瞻收益</h3>
<table><tr><th>形态 · 买入口径</th><th>样本</th><th>5日胜率</th><th>5日均收益</th><th>5日中位</th></tr>{trad_buy_rows()}</table>
<div class="note"><b>反直觉：次日开盘买入收益反而更高。</b>A形态从收盘买入 64.7%/+6.15% 变成次日开盘 68.3%/+6.96%，B形态 60.3%/+4.28% → 61.7%/+4.47%。
原因：这类深跌反转票次日常见「低开或平开再上攻」，开盘价低于收盘价，反而给了更好的入场点。剔除涨停不可买样本后小幅下降（A 66.8%/+5.86%）但仍显著。
<b>剔除2024后 A 形态降到 53.7%/+1.11%</b> —— 这才是可成交口径下的诚实预期。</div>

<h2 id="s3">三、参数稳健性：27 组网格，结论不是挑出来的</h2>
<p>把三个核心阈值交叉组合：杀跌幅度 crash∈{{3%,5%,7%}} × 放量倍数 vol∈{{1.2x,1.5x,2.0x}} × 底部位置 bottom∈{{≤15%,≤25%,≤35%}}，共 27 组。看 A 形态 5 日表现，重点是剔除2024后是否仍为正。</p>
<table><tr><th>参数组合 (杀跌/放量/底部)</th><th>样本</th><th>全期胜率</th><th>全期均</th><th>剔2024胜率</th><th>剔2024均</th></tr>{grid_table()}</table>
<div class="key"><b>三条单调规律（27组全验证）：</b>
<ol>
<li><b>杀跌越深越好</b>：crash 从 3%→7%，剔2024均收益从约 +0.6% 升到 +3~7% —— 方向明确、单调。</li>
<li><b>底部越低越好</b>：bottom 从 ≤35%→≤15%，剔2024胜率系统性提升 5~10 个百分点。</li>
<li><b>放量别太苛刻</b>：vol=2.0x 时几乎所有组合剔2024后都掉到 50% 以下；1.2~1.5x 才稳 —— 过度放量反而是短线过热、见光死。</li>
</ol>
27 组中有 <b>{len(robust)} 组</b>在剔除2024后仍保持胜率&gt;50% 且均收益为正，全部集中在「杀跌≥5% + 放量≤1.5x + 底部≤25%」区域 —— <b>最优参数不是孤点，是一片连续区域</b>，过拟合风险低。
★ 标记的 baseline 组合（5%/1.5x/≤25%）处于这片区域中部，是稳健选择。</div>

<h2 id="s4">四、交易化模拟：把信号做成策略</h2>
<p>规则：信号日次日<b>开盘价买入</b>（涨停买不进则跳过）→ T+1 → <b>+10% 止盈 / -5% 止损</b>（盘中触发，跳空按开盘价成交，同日触发按先止损保守处理）→ 最长持有 10 个交易日到期收盘卖出。逐笔 Python 循环计算，避免聚合偏差。</p>
<table><tr><th>策略口径</th><th>交易数</th><th>胜率</th><th>单笔均收益</th><th>盈亏比PF</th><th>退出分布</th></tr>{sim_table()}</table>
<div class="warn"><b>交易化的现实：</b>全期 A 形态 {pct(sa['win_rate'])} 胜率、{pct(sa['mean'],True)}/笔、PF {sa['profit_factor']}，止盈 {sa['exit_counts']['take']} 笔 ≈ 止损 {sa['exit_counts']['stop']} 笔 —— 盈亏比驱动型策略，靠 10% 大赢覆盖 5% 小亏。
但<b>剔除2024后骤降到 {pct(sa_ex['win_rate'])}/{pct(sa_ex['mean'],True)}/PF {sa_ex['profit_factor']}</b>：止盈占比从 45% 掉到 33%，说明没有2024的普涨行情，涨停/冲高机会大幅减少。</div>
<div class="note"><b>止损参数是有效杠杆：</b>止损从 -5% 放宽到 -8%，均收益从 +2.22% 升到 +2.84%、PF 从 1.81 升到 1.97、胜率从 52.2% 升到 61.6% —— 深跌反转票波动大，-5% 容易被洗出。
止盈从 +10% 收紧到 +6%，胜率升到 56.5% 但均收益掉到 +1.17% —— 牺牲盈亏比换胜率，不划算。<b>建议方向：宽止损（-8%）+ 保持 +10% 止盈。</b></div>
<h3>逐笔示例（A 形态最近 15 笔）</h3>
<table><tr><th>买入日</th><th>代码</th><th>买入价</th><th>卖出价</th><th>收益</th><th>退出原因</th></tr>{trade_rows()}</table>

<h2 id="s5">五、结论与实操用法</h2>
<ol>
<li><b>信号是真的，但不是"稳赚"。</b>27组参数、全市场状态、可成交性三重验证后，深跌反转的 alpha 确实存在，只是基础研究 +6% 的数字被2024抬高。诚实预期：剔2024、可成交口径下 5 日均 +1~3%，胜率 52~57%。</li>
<li><b>三条硬过滤必须叠加：</b>杀跌 ≥5%（最好7%）、底部位置 ≤15%、放量 1.2~1.5x（别追 2x 过热）。满足这三条的深底信号剔2024后仍有 +3~7% 的 5 日收益。</li>
<li><b>市场状态择时：</b>ignite 启动期做、lean_strong/lean_weak 偏强偏弱市做；rally 反弹期、ebb 退潮期坚决不做（胜率33~41%、收益为负）。</li>
<li><b>做成策略用宽止损：</b>+10% 止盈 / -8% 止损 / 持有10日，比原始 -5% 止损 PF 更高（1.97 vs 1.81）。但预期要按剔2024口径打折。</li>
<li><b>仓位与频率：</b>这类信号全期 A 形态 2797 条（年均约230条），不缺机会，可以严格择股；单票满仓风险高，建议 3~5 票分仓摊平个股跳空风险。</li>
</ol>
<div class="warn"><b>未能建模的风险：</b>① 涨跌停板无法成交（已剔除涨停样本，但盘中触板未封的实时情况无法从日线判断）；② 冲击成本与滑点（深跌票流动性差，实测成交价可能差于收盘价）；③ 2026年该形态已明显失效（基础研究：46.9%/-0.42%），实盘前需用近1年样本再验证。</div>
<p class="small">分析脚本 tools/bottom_reversal_enhance.py · 报告 tools/bottom_reversal_enhance_report.py · 基础研究 tools/bottom_reversal_study.py · 所有阈值可命令行调整</p>
</body></html>"""
out = ROOT / "out" / "bottom_reversal_enhance_report.html"
out.write_text(html, encoding="utf-8")
print(f"报告生成: {out} ({len(html)} 字符)")
