#!/usr/bin/env python3
"""流通股本三方审计: 腾讯快照 vs instruments 快照 vs 历史股本表。

为什么需要审计
--------------
enriched 的换手率 = volume(手) * 10000 / 当时的流通股本。分母错了, 换手率就整列都错,
且写进 parquet 后永久留存。流通股本的三个来源各有失效模式:

    1. instruments.float_shares —— 日更管道早间抓取。若数据源当天没更新
       (送转上市、定增上市、限售解禁当日), 当天及之后的换手率会按变更前股本算,
       偏大几倍。
    2. financials/shares —— 东财 F10 股本变动表, 按 period_end(变动日) 生效。
       TSP 的 apply_historical_float_shares 就是用它做 asof 对齐, 是历史换手率的
       真正口径。风险在于 F10 偶尔滞后或写入「股份性质变更」这类财报期记录。
    3. 腾讯快照 (qt.gtimg.cn 第 72 位) —— 交易所口径的实时流通股本, 第三方独立
       来源, 适合做交叉校验, 但**只有当前值, 没有历史**。

    因此本工具的定位是「校验当前值」, 不做历史回算。
    绝不能用当前股本重算历史换手率: 解禁 8 倍的票, 历史换手率会被系统性压低 8 倍。

用法
----
    python -X utf8 tools/qq_share_audit.py                     # 只出报告
    python -X utf8 tools/qq_share_audit.py --fix               # 修正 instruments 滞后股本
    python -X utf8 tools/qq_share_audit.py --json out.json     # 机器可读
"""
from __future__ import annotations

import argparse
import json
import sys
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import date as date_cls
from datetime import datetime
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
DROPS_PATH = DATA / "financials" / "shares" / "_qq_drops.json"
# 清单里记的错值与当前行差多少以内算「同一条脏记录」; 超过视为东财改写过, 需复核
DROP_MATCH_PCT = 1.0
UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"
)
BATCH = 400
# 自动修正的上限: 超过这个倍数判定为数据异常而非滞后, 不自动改
AUTO_FIX_MAX_PCT = 50.0
# 低于这个偏差视为四舍五入/口径噪声, 不动
FIX_MIN_PCT = 0.5


def _code(symbol: str) -> str:
    code, _, ex = symbol.partition(".")
    return ex.lower() + code


def fetch_qq(symbols: list[str]) -> pl.DataFrame:
    def one(chunk: list[str]) -> pl.DataFrame:
        url = "https://qt.gtimg.cn/q=" + ",".join(_code(s) for s in chunk)
        req = urllib.request.Request(url, headers={"User-Agent": UA})
        with urllib.request.urlopen(req, timeout=30) as r:
            body = r.read().decode("gbk", "ignore")
        rows = []
        for line in body.strip().split("\n"):
            if '="' not in line:
                continue
            key, payload = line.split('="', 1)
            f = payload.rstrip('";\n').split("~")
            if len(f) < 76:
                continue
            raw = key.replace("v_", "")
            try:
                rows.append({
                    "symbol": raw[2:] + "." + raw[:2].upper(),
                    "qq_name": f[1],
                    "qq_price": float(f[3]) if f[3] else None,
                    "qq_turnover": float(f[38]) if f[38] else None,
                    "qq_float": float(f[72]) if f[72] else None,
                    "qq_total": float(f[73]) if f[73] else None,
                })
            except ValueError:
                continue
        return pl.DataFrame(rows)

    chunks = [symbols[i:i + BATCH] for i in range(0, len(symbols), BATCH)]
    with ThreadPoolExecutor(max_workers=4) as pool:
        parts = [x for x in pool.map(one, chunks) if not x.is_empty()]
    return pl.concat(parts) if parts else pl.DataFrame()


# ---------------------------------------------------------------- 错误行清单
# 为什么不只靠启发式重判:
#   shares_history_sync 是「全量拉取 → 有差异就整表替换」, 东财几乎每天都有
#   diff(12-02 新增 18 行, 12-03 新增 9 行), 所以删掉的行天天会被写回来。
#   启发式每次重判有两个毛病: ① 依赖当天腾讯快照可拉通, 断网就修不了;
#   ② 判据一旦因为腾讯数值微调而不再命中, 已确认的错误行就悄悄留下来了。
#   把「已确认的错误行」落成清单后, 每次先按清单幂等重删(纯本地, 不发网络),
#   启发式只负责发现新问题。清单是结论, 启发式是发现手段, 两者分开。


def load_drops(path: Path = DROPS_PATH) -> dict:
    """读取已确认的错误行清单; 文件不存在/损坏时返回空清单(不阻断主流程)。"""
    try:
        doc = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {"version": 1, "updated_at": None, "drops": []}
    except Exception as exc:  # noqa: BLE001
        print(f"  ! 错误行清单读取失败({exc}), 按空清单继续")
        return {"version": 1, "updated_at": None, "drops": []}
    doc.setdefault("drops", [])
    return doc


def save_drops(doc: dict, path: Path = DROPS_PATH) -> None:
    doc["version"] = doc.get("version") or 1
    doc["updated_at"] = datetime.now().strftime("%Y-%m-%dT%H:%M:%S")
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(doc, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    tmp.replace(path)


def apply_drops(sh: pl.DataFrame, doc: dict, path: Path, dry_run: bool = False,
                drops_path: Path | None = None) -> tuple[pl.DataFrame, dict]:
    """按清单删除已确认的错误行。

    返回 (清洗后的表, 统计)。统计里 affected 是 [(symbol, since)] —— 删一行会让
    asof 回落到前一条记录, 换手率分母变了, 调用方必须据此定向重算, 否则
    表对了、enriched 里的 turnover_rate 还是旧分母。

    自愈: 若东财把同名 (symbol, period_end) 记录改成了接近 correct_float 的值,
    说明上游自己修好了, 该条目置 resolved 并不再删除, 避免永久否决。
    """
    entries = doc.get("drops") or []
    stat = {"removed": 0, "resolved": 0, "absent": 0, "warn": [], "affected": []}
    if not entries:
        return sh, stat

    drop_keys: list[tuple[str, date_cls]] = []
    for e in entries:
        if e.get("resolved"):
            stat["absent"] += 1
            continue
        sym = e["symbol"]
        pe = date_cls.fromisoformat(e["period_end"])
        row = sh.filter((pl.col("symbol") == sym) & (pl.col("period_end") == pl.lit(pe, dtype=pl.Date)))
        if row.is_empty():
            stat["absent"] += 1          # 已经删过了, 或东财自己撤了这条
            continue
        cur = float(row["float_shares"][0] or 0)
        bad = float(e.get("bad_float") or 0)
        good = float(e.get("correct_float") or 0)
        if good and abs(cur - good) / good * 100 <= DROP_MATCH_PCT:
            e["resolved"] = True
            e["resolved_at"] = date_cls.today().isoformat()
            stat["resolved"] += 1
            print(f"  自愈 {sym} {e['period_end']}: 东财已改为 {cur / 1e8:.2f}亿(≈正确值), 条目失效")
            continue
        if bad and abs(cur - bad) / bad * 100 > DROP_MATCH_PCT:
            stat["warn"].append(
                f"{sym} {e['period_end']} 值已变 {bad / 1e8:.2f}亿→{cur / 1e8:.2f}亿, 仍按清单删除, 建议复核")
        drop_keys.append((sym, pe))

    if not drop_keys:
        if stat["resolved"] and not dry_run:
            save_drops(doc, drops_path or DROPS_PATH)
        return sh, stat

    cond = pl.lit(False)
    for s, p in drop_keys:
        cond = cond | ((pl.col("symbol") == s) & (pl.col("period_end") == pl.lit(p, dtype=pl.Date)))
    out = sh.filter(~cond)
    stat["removed"] = sh.height - out.height

    # 删掉之后 asof 落到哪一天, 换手率就得从那天重算
    for sym, pe in drop_keys:
        prev = out.filter((pl.col("symbol") == sym) & (pl.col("period_end") < pl.lit(pe, dtype=pl.Date)))
        since = prev["period_end"].max() if not prev.is_empty() else pe
        stat["affected"].append((sym, str(since)))

    if not dry_run:
        backup = path.with_suffix(f".parquet.bak{date_cls.today():%Y%m%d}")
        if not backup.exists():
            sh.write_parquet(backup)
            print(f"  已备份原表 → {backup.name}")
        tmp = path.with_suffix(".parquet.tmp")
        out.write_parquet(tmp, compression="zstd")
        tmp.replace(path)
        save_drops(doc, drops_path or DROPS_PATH)
    return out, stat


def record_drops(doc: dict, type_a: list[dict], dry_run: bool = False,
                 drops_path: Path | None = None) -> int:
    """把启发式新确认的类型 A 写进清单, 供以后每次幂等重删。"""
    drops = doc.setdefault("drops", [])
    index = {(e["symbol"], e["period_end"]): e for e in drops}
    added = 0
    for x in type_a:
        key = (x["symbol"], str(x["last_p"]))
        e = index.get(key)
        if e is not None:
            if e.get("resolved"):
                # 上游改过又退回去了: 重新生效
                e["resolved"] = False
                e["resolved_at"] = None
                e["reopened_at"] = date_cls.today().isoformat()
                added += 1
            continue
        e = {
            "symbol": x["symbol"],
            "name": x.get("name") or "",
            "period_end": str(x["last_p"]),
            "bad_float": float(x["last_f"]),
            "bad_total": float(x.get("last_t") or 0),
            "correct_float": float(x["prev_f"]),
            "correct_period": str(x["prev_p"]),
            "qq_float": float(x["qq_f"]),
            "change_reason": x.get("reason") or "",
            "deviation_pct": round(float(x["d"]), 3),
            "source": "type_a",
            "note": "财报期错误覆盖: 该行股本倒退, asof 应回落到 correct_period 那条",
            "created_at": date_cls.today().isoformat(),
        }
        drops.append(e)
        index[key] = e
        added += 1
    if added and not dry_run:
        save_drops(doc, drops_path or DROPS_PATH)
    return added


def _recompute_turnover(pairs: list[tuple[str, str]]) -> bool:
    """按 (symbol, since) 定向重算换手率, 只动 turnover_rate 一列。"""
    if not pairs:
        return True
    syms = sorted({p[0] for p in pairs})
    since = min(p[1] for p in pairs)
    print(f"\n  重算 {len(syms)} 只, 自 {since} 起 ...")
    import subprocess
    proc = subprocess.run(
        [sys.executable, str(ROOT / "tools" / "turnover_refresh.py"),
         "--symbols", *syms, "--since", since],
        capture_output=True, text=True, cwd=str(ROOT),
    )
    out = (proc.stdout or "").strip()
    print("\n".join(out.splitlines()[-8:]) if out else f"(无输出, rc={proc.returncode})")
    if proc.returncode != 0:
        print(f"  ! 重算失败 rc={proc.returncode}: {(proc.stderr or '')[-400:]}")
        return False
    try:
        req = urllib.request.Request(
            "http://127.0.0.1:3018/api/data/refresh-cache",
            data=b"{}", headers={"Content-Type": "application/json"}, method="POST")
        with urllib.request.urlopen(req, timeout=60) as r:
            print(f"  refresh-cache → HTTP {r.status}")
    except Exception as exc:  # noqa: BLE001
        print(f"  refresh-cache 失败(不影响数据): {exc}")
    return True


def _repair(df: pl.DataFrame, sh: pl.DataFrame, path: Path, args,
            drops_doc: dict | None = None,
            carry: list[tuple[str, str]] | None = None,
            drops_path: Path | None = None) -> None:
    """用腾讯股本修复东财 F10 的两类问题。

    两类问题必须分开处理, 混在一起修会伪造历史:

    类型 A「财报期错误覆盖」—— 精确可修
        东财会在财报期末补一条 period_end=6-30 之类的记录, change_reason 多为
        「其他变动原因/股份性质变更/高管股份变动」, 数值却退回到更早的旧股本,
        把前一条真实的「转增股上市」记录盖掉。
        实例: 605499 东鹏饮料 2026-05-18 转增后流通 6.76 亿, 紧接着一条
              2026-06-30「其他变动原因」写回 5.20 亿 → 5 月至今换手率虚高 30%。
        判据: 最后一条 vs 腾讯 差 >5%, 而**倒数第二条 vs 腾讯 差 <1%**。
              (前一条正好等于现状股本, 说明最后一条是错的)
        修法: 删掉最后一条错误记录, asof 自然回落到正确的那一条, 历史不用改。
        效果: 历史区间一次性修好。

    类型 B「整体滞后」—— 只能修今天起
        东财根本没记录后续的股本变动, 没有可回落的正确记录。
        修法: 追加一条 period_end=今天、change_reason=腾讯快照校正 的记录。
        局限: 滞后期间(可能几个月)的历史换手率无法精确修复 —— 腾讯只给当前值,
              不知道真实变动发生在哪一天, 硬改等于编造。
              所以本类只在报告里标明影响区间, 修复从今天开始生效。

    会被覆盖吗
        shares_history_sync.py 是「全量拉取 → 有差异才整表替换」。东财几乎每天都
        有 diff(实测 12-02 新增 18 行 / 12-03 新增 9 行), 所以整表替换是常态:
        删掉的行当天就会被写回来。
        对策: 每次跑之前先按 _qq_drops.json 清单幂等重删(见 apply_drops), 清单是
        结论、不依赖网络和启发式; 本函数只负责用腾讯快照发现**新的**类型 A 并
        追加进清单。顺序上仍应挂在每日股本刷新之后(见 daily_qq_sync.sh)。
    """
    today = date_cls.today()
    live = sh.filter(pl.col("period_end") <= pl.lit(today, dtype=pl.Date))
    tails = (live.sort(["symbol", "period_end"]).group_by("symbol").agg([
        pl.col("float_shares").tail(2).alias("_f2"),
        pl.col("total_shares").tail(2).alias("_t2"),
        pl.col("period_end").tail(2).alias("_p2"),
        pl.col("change_reason").tail(2).alias("_r2"),
    ]).filter(pl.col("_f2").list.len() == 2))

    qq_map = {r["symbol"]: r for r in df.to_dicts()}
    name_map = {
        r["symbol"]: r["name"]
        for r in df.select(["symbol", "name"]).to_dicts() if r["name"]
    }

    type_a, type_b = [], []
    for r in tails.to_dicts():
        sym = r["symbol"]
        q = qq_map.get(sym)
        if not q or not q.get("qq_float"):
            continue
        name = name_map.get(sym) or ""
        if not name or name[0].isdigit() or "退" in name or "ST" in name:
            continue
        if (q.get("qq_price") or 0) <= 1:
            continue
        last_f, prev_f = r["_f2"][1], r["_f2"][0]
        last_t, prev_t = r["_t2"][1], r["_t2"][0]
        last_p, prev_p = r["_p2"][1], r["_p2"][0]
        qf, qt = q["qq_float"], q.get("qq_total")
        d_last = abs(last_f - qf) / qf * 100
        d_prev = abs(prev_f - qf) / qf * 100
        if d_last <= args.patch_min_pct:
            continue
        # 类型 A 必须有「总股本同步倒退」这个铁证:
        #   东鹏饮料 2026-05-18 转增后流通 6.76 亿/总 7.34 亿, 紧接着 2026-06-30
        #   「其他变动原因」写回 5.20 亿/总 5.78 亿 —— 转增不可逆, 总股本倒退 21%
        #   只可能是把更早的快照写了进来。仅流通股本变动(如天洋新材 4.33→4.07 亿,
        #   总股本不变)可能是真实的高管股份锁定, 不能动。
        total_rollback = (
            prev_t and last_t and prev_t > 0
            and abs(last_t - prev_t) / prev_t > 0.02
            and abs(last_t - (qt or last_t)) > abs(prev_t - (qt or prev_t))
        )
        if d_prev < 1.0 and total_rollback:
            type_a.append(dict(symbol=sym, name=name, last_p=last_p, last_f=last_f,
                               last_t=last_t, prev_p=prev_p, prev_f=prev_f, qq_f=qf,
                               reason=(r["_r2"][1] or ""), d=d_last))
        elif d_last <= args.patch_max_pct and (today - last_p).days > args.patch_min_stale:
            type_b.append(dict(symbol=sym, name=name, last_p=last_p, last_f=last_f,
                               qq_f=qf, qq_t=qt, d=d_last))

    carry = list(carry or [])
    if not type_a and not type_b:
        print("[repair] 未发现新的可修标的")
        if carry and not args.dry_run:
            _recompute_turnover(carry)
        else:
            print("      换手率无需重算")
        return

    if type_a:
        print(f"\n[repair] 类型 A 财报期错误覆盖 {len(type_a)} 只 (删除错误记录, 历史一次性修好)")
        for x in sorted(type_a, key=lambda v: -v["d"]):
            print(f"  {x['symbol']} {x['name']:<8} {x['prev_p']} {x['prev_f']/1e8:>6.2f}亿 "
                  f"→ {x['last_p']} {x['last_f']/1e8:>6.2f}亿 | 腾讯 {x['qq_f']/1e8:>6.2f}亿 "
                  f"| 错 {x['d']:>5.1f}% | {x['reason'][:16]}")
    if type_b:
        print(f"\n[repair] 类型 B 整体滞后 {len(type_b)} 只 —— 只报告, 不自动改")
        for x in sorted(type_b, key=lambda v: -v["d"]):
            print(f"  {x['symbol']} {x['name']:<8} 表 {x['last_f']/1e8:>6.2f}亿({x['last_p']}) "
                  f"| 腾讯 {x['qq_f']/1e8:>6.2f}亿 | 差 {x['d']:>5.1f}%")
        print("    不自动改的原因: 东财与腾讯对「首发限售解禁」的口径经常不一致,")
        print("    两边都能和各自市值对上, 无法判定谁对。硬改可能把对的改成错的。")
        print("    需要人眼看 F10 原始公告再定; 确认后加 --force-b 才会追加记录。")

    if args.dry_run:
        print("\n[repair] dry-run, 未写盘")
        return

    # --- 执行: 类型 A 删错误记录; 类型 B 仅在 --force-b 时追加 ---
    if not type_a and not (args.force_b and type_b):
        print("\n[repair] 无需要写盘的修复")
        if carry:
            _recompute_turnover(carry)
        return

    drop_keys = [(x["symbol"], x["last_p"]) for x in type_a]
    kept = sh.filter(~pl.col("symbol").is_in([k[0] for k in drop_keys])
                     | ~pl.col("period_end").is_in([k[1] for k in drop_keys])
                     ) if drop_keys else sh
    if drop_keys:
        # 精确删除 (symbol, period_end) 匹配的行
        cond = pl.lit(False)
        for s, p in drop_keys:
            cond = cond | ((pl.col("symbol") == s) & (pl.col("period_end") == p))
        kept = sh.filter(~cond)

    add_rows = [{
        "symbol": x["symbol"], "period_end": today, "float_shares": x["qq_f"],
        "total_shares": x["qq_t"], "notice_date": today,
        "change_reason": "腾讯快照校正",
    } for x in (type_b if args.force_b else [])]
    if add_rows:
        add = pl.DataFrame(add_rows).select(kept.columns)
        kept = pl.concat([
            kept.filter(~pl.col("symbol").is_in([x["symbol"] for x in add_rows])
                        | (pl.col("period_end") != pl.lit(today, dtype=pl.Date))),
            add,
        ], how="vertical_relaxed")
    merged = kept.sort(["symbol", "period_end"])

    backup = path.with_suffix(f".parquet.bak{today:%Y%m%d}")
    if not backup.exists():
        sh.write_parquet(backup)
        print(f"\n  已备份原表 → {backup.name}")
    tmp = path.with_suffix(".parquet.tmp")
    merged.write_parquet(tmp, compression="zstd")
    tmp.replace(path)
    print(f"  写入 {path.name}: {sh.height:,} → {merged.height:,} 行 "
          f"(删 {len(drop_keys)} 条, 增 {len(add_rows)} 条)")

    # 新确认的类型 A 落进清单, 以后即使启发式不再命中也能幂等重删
    if drops_doc is not None and type_a:
        n = record_drops(drops_doc, type_a, drops_path=drops_path)
        if n:
            print(f"  错误行清单 +{n} 条 → {DROPS_PATH.name} (共 {len(drops_doc['drops'])} 条)")

    pairs = carry + [(x["symbol"], str(x["prev_p"])) for x in type_a] \
        + [(x["symbol"], str(x["last_p"])) for x in (type_b if args.force_b else [])]
    _recompute_turnover(pairs)



def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--fix", action="store_true", help="修正 instruments 中滞后的流通股本")
    ap.add_argument("--json", default="", help="把明细写到 JSON")
    ap.add_argument("--min-pct", type=float, default=1.0, help="报告阈值(%), 默认 1")
    ap.add_argument("--repair", action="store_true",
                    help="用腾讯股本修东财股本表(删错误覆盖/补滞后)并定向重算换手率")
    ap.add_argument("--dry-run", action="store_true", help="配合 --repair 只预览不写盘")
    ap.add_argument("--patch-min-pct", type=float, default=5.0,
                    help="触发修复的最小分歧(%%), 默认 5")
    ap.add_argument("--patch-max-pct", type=float, default=200.0,
                    help="补记录时允许的最大分歧(%%), 超过视为数据异常, 默认 200")
    ap.add_argument("--patch-min-stale", type=int, default=30,
                    help="股本表最新记录至少滞后多少天才报告, 默认 30")
    ap.add_argument("--force-b", action="store_true",
                    help="连类型B(整体滞后)也追加记录; 默认只报告, 因为无法判定东财/腾讯谁对")
    ap.add_argument("--apply-drops", action="store_true",
                    help="只按 _qq_drops.json 清单重删已知错误行并重算换手率(不发网络, 不审计)")
    ap.add_argument("--drops", default=str(DROPS_PATH), help="错误行清单路径")
    args = ap.parse_args()

    inst_path = DATA / "instruments" / "instruments.parquet"
    shares_path = DATA / "financials" / "shares" / "part.parquet"
    sh = pl.read_parquet(shares_path)

    # 先按清单删已确认的错误行: 纯本地、不依赖网络与启发式。
    # 必须在算 latest 之前做, 否则报告里「股本表最新」还是那条脏记录。
    drops_path = Path(args.drops)
    drops_doc = load_drops(drops_path)
    n_entries = len(drops_doc.get("drops") or [])
    sh, dstat = apply_drops(sh, drops_doc, shares_path,
                            dry_run=args.dry_run, drops_path=drops_path)
    if n_entries:
        print(f"[0/3] 错误行清单 {n_entries} 条 → 删 {dstat['removed']} 条, "
              f"自愈 {dstat['resolved']} 条, 不在表内 {dstat['absent']} 条")
        for w in dstat["warn"]:
            print(f"  ! {w}")
    if args.apply_drops:
        if args.dry_run:
            print("\n[apply-drops] dry-run, 未写盘")
            return 0
        _recompute_turnover(dstat["affected"])
        print("[apply-drops] 完成")
        return 0

    inst = pl.read_parquet(inst_path)
    today = pl.lit(date_cls.today(), dtype=pl.Date)
    # 只取「已经生效」的股本记录: 东财 F10 会预置未来的解禁/配售上市日
    # (如 688796 的 period_end=2026-12-10), 拿它和今天的腾讯快照比毫无意义。
    live_sh = sh.filter(pl.col("period_end") <= today)
    latest = (live_sh.sort(["symbol", "period_end"]).group_by("symbol").agg([
        pl.col("float_shares").last().alias("sh_float"),
        pl.col("total_shares").last().alias("sh_total"),
        pl.col("period_end").last().alias("sh_period"),
        pl.col("change_reason").last().alias("sh_reason"),
    ]).with_columns(
        (today - pl.col("sh_period")).dt.total_days().alias("sh_stale_days")
    ))

    pool = inst.filter(
        (pl.col("type") == "stock")
        & pl.col("symbol").str.contains(r"\.(SH|SZ|BJ)$")
    )
    syms = pool["symbol"].to_list()
    print(f"[1/3] 拉取腾讯快照 {len(syms)} 只 ...")
    qq = fetch_qq(syms)
    print(f"      成功 {qq.height} 只")

    df = (qq.join(inst.select(["symbol", "name", "float_shares", "total_shares", "as_of"]),
                  on="symbol", how="left")
            .join(latest, on="symbol", how="left"))
    # 排除退市/无价: 腾讯价 0 或名称含「退」
    df = df.filter((pl.col("qq_price") > 0) | pl.col("qq_price").is_null())

    df = df.with_columns([
        ((pl.col("qq_float") - pl.col("float_shares")) / pl.col("float_shares") * 100)
            .alias("pct_inst"),
        ((pl.col("qq_float") - pl.col("sh_float")) / pl.col("sh_float") * 100)
            .alias("pct_sh"),
    ])

    print("\n[2/3] 一致性汇总 (仅统计股本>0 的标的)")
    for col, label in [("pct_inst", "腾讯 vs instruments"), ("pct_sh", "腾讯 vs 历史股本表最新")]:
        v = df.filter(pl.col(col).is_not_null() & pl.col(col).is_finite())[col].abs()
        if v.len() == 0:
            print(f"      {label}: 无数据")
            continue
        print(f"      {label}: {v.len()} 只 | <0.1% {(v < 0.1).mean() * 100:.2f}% "
              f"| >1% {(v > 1).sum()} ({(v > 1).mean() * 100:.2f}%) "
              f"| >10% {(v > 10).sum()} | 最大 {v.max():.1f}%")

    flagged_inst = df.filter(
        pl.col("pct_inst").is_not_null() & (pl.col("pct_inst").abs() > args.min_pct)
    ).sort(pl.col("pct_inst").abs(), descending=True)
    flagged_sh = df.filter(
        pl.col("pct_sh").is_not_null() & (pl.col("pct_sh").abs() > args.min_pct)
    ).sort(pl.col("pct_sh").abs(), descending=True)

    print(f"\n=== instruments 偏差 >{args.min_pct}%: {flagged_inst.height} 只 ===")
    live_inst = flagged_inst.filter(
        pl.col("float_shares") > 0  # 排除 inst 股本缺失的退市股
    )
    for r in live_inst.head(20).to_dicts():
        nm = r.get("name") or r.get("qq_name")
        print(f"  {r['symbol']} {nm:<8} inst {r['float_shares'] / 1e8:>8.2f}亿 "
              f"| 腾讯 {r['qq_float'] / 1e8:>8.2f}亿 | {r['pct_inst']:>+7.1f}%")
    print(f"      (另有 {flagged_inst.height - live_inst.height} 只 inst 股本为 0, 多为退市股, 不列)")

    print(f"\n=== 历史股本表最新偏差 >{args.min_pct}%: {flagged_sh.height} 只 ===")
    for r in flagged_sh.head(20).to_dicts():
        nm = r.get("name") or r.get("qq_name")
        print(f"  {r['symbol']} {nm:<8} 表 {r['sh_float'] / 1e8:>8.2f}亿({r['sh_period']}) "
              f"| 腾讯 {r['qq_float'] / 1e8:>8.2f}亿 | {r['pct_sh']:>+7.1f}% "
              f"| 滞后{int(r.get('sh_stale_days') or 0)}天 | {str(r.get('sh_reason') or '')[:16]}")

    # 真正需要处理的: 在交易 + 股本表最新记录已经超过 30 天 + 与腾讯分歧 >1%
    stale = df.filter(
        pl.col("pct_sh").is_not_null() & pl.col("pct_sh").is_finite()
        & (pl.col("pct_sh").abs() > args.min_pct)
        & (pl.col("sh_stale_days") > 30)
        & (pl.col("qq_price") > 0)
    ).sort(pl.col("pct_sh").abs(), descending=True)
    print(f"\n=== 需要关注: 股本表滞后>30天 且 与腾讯分歧>{args.min_pct}%: {stale.height} 只 ===")
    print("    (这类标的的近端换手率会按旧股本计算)")
    for r in stale.head(25).to_dicts():
        nm = r.get("name") or r.get("qq_name")
        print(f"  {r['symbol']} {nm:<8} 表 {r['sh_float'] / 1e8:>8.2f}亿({r['sh_period']}, 滞后{int(r['sh_stale_days'])}天) "
              f"| 腾讯 {r['qq_float'] / 1e8:>8.2f}亿 | {r['pct_sh']:>+7.1f}%")

    if args.json:
        Path(args.json).write_text(json.dumps({
            "instrument_mismatch": flagged_inst.to_dicts(),
            "shares_mismatch": flagged_sh.to_dicts(),
        }, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        print(f"\n明细已写入 {args.json}")

    if not args.fix and not args.repair:
        print("\n[3/3] 未修改任何文件 (加 --repair 修股本表 / --fix 修 instruments)")
        return 0

    if args.repair:
        _repair(df, sh, shares_path, args, drops_doc=drops_doc,
                carry=dstat["affected"], drops_path=drops_path)
        return 0

    # 只修「滞后」: 腾讯更大且偏差在 (FIX_MIN_PCT, AUTO_FIX_MAX_PCT] 之间
    fixable = df.filter(
        pl.col("qq_float").is_not_null()
        & (pl.col("qq_float") > 0)
        & pl.col("pct_inst").is_not_null()
        & (pl.col("pct_inst") > FIX_MIN_PCT)
        & (pl.col("pct_inst") <= AUTO_FIX_MAX_PCT)
    )
    if fixable.height == 0:
        print("[3/3] 没有需要修正的标的")
        return 0

    print(f"\n[3/3] 修正 {fixable.height} 只 instruments 流通股本 ...")
    patch = fixable.select([pl.col("symbol"), pl.col("qq_float").alias("_new_float")])
    if fixable.height <= 20:
        for r in fixable.to_dicts():
            nm = r.get("name") or r.get("qq_name")
            print(f"  {r['symbol']} {nm:<8} {r['float_shares'] / 1e8:>8.2f}亿 → "
                  f"{r['qq_float'] / 1e8:>8.2f}亿 ({r['pct_inst']:+.1f}%)")

    updated = inst.join(patch, on="symbol", how="left").with_columns(
        pl.coalesce(["_new_float", "float_shares"]).alias("float_shares")
    ).drop("_new_float")
    # 原子替换, 避免读到半个文件
    tmp = inst_path.with_suffix(".parquet.tmp")
    updated.write_parquet(tmp, compression="zstd", compression_level=3)
    tmp.replace(inst_path)
    print(f"      已写回 {inst_path.name}  ({updated.height} 行)")
    print("      注意: instruments 变了之后, 当天及之后的 enriched 会按新股本算换手率;")
    print("            已经生成的历史分区不受影响 (它们用的是当天的历史股本)。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
