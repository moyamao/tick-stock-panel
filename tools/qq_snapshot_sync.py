#!/usr/bin/env python3
"""腾讯自选股行情快照 → 扩展表 ext_qq_valuation。

数据源: https://qt.gtimg.cn/q=<codes>  (公开接口, 免鉴权, GBK 编码, ~ 分隔)

与 TSP 其他数据源的分工:
    - fuyao / tdxquant: 日K、分钟、财务三表 (TSP 主链路)
    - 腾讯: 估值类字段 (PE/PB/市值/量比/52周位置/精确流通股本)
      fuyao 不提供股本, tdxquant 换手率留空交给 enriched 管道; 腾讯直接给出
      实时流通股本与换手率, 用作独立交叉校验。

字段索引依据实测 (2026-12-03):
    3 现价 4 昨收 5 今开 6 成交量(手) 30 时间戳 31 涨跌 32 涨跌幅
    33 最高 34 最低 36 成交量(手) 37 成交额(万) 38 换手率% 39 PE(TTM)
    43 振幅% 44 流通市值(亿) 45 总市值(亿) 46 PB 47 涨停价 48 跌停价
    49 量比 51 均价 52 PE(动) 53 PE(静) 57 成交额(万, 4位小数)
    67 52周最高 68 52周最低 72 流通股本(股) 73 总股本(股) 76 流通股本(股)

    注意: 北交所返回 87 字段、沪深 88 字段, 但 0~86 索引完全一致
    (87 是沪深独有的尾部空值), 因此统一按索引取, 不用 len 判断字段含义。
    72 是流通股本、73 是总股本 (用 市值/价格 反解确认, 别搞反)。

写入: data/ext_data/ext_qq_valuation/timeseries/date=YYYY-MM-DD/part.parquet
      timeseries 模式 → TSP 按 (symbol, date) 对齐注入因子, 回看历史无未来函数。
"""
from __future__ import annotations

import argparse
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import date as date_cls
from datetime import datetime
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
EXT_ID = "ext_qq_valuation"
EXT_DIR = DATA / "ext_data" / EXT_ID
TS_DIR = EXT_DIR / "timeseries"

UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"
)
BATCH = 400          # 单次请求标的数; 实测 500 只 / 0.26s / 239KB
MAX_RETRY = 3

# 字段定义: (列名, 中文标签, 字段索引, 单位换算)
# 换算 None = 原值; 1e4 = 万→元; 1e8 = 亿→元(保留原值, 这里只做单位说明)
FIELDS: list[tuple[str, str, int]] = [
    ("name",             "名称",             1),
    ("price",            "现价",             3),
    ("prev_close",       "昨收",             4),
    ("open",             "今开",             5),
    ("high",             "最高",             33),
    ("low",              "最低",             34),
    ("volume",           "成交量(手)",       36),
    ("amount_wan",       "成交额(万元)",     37),
    ("turnover_rate",    "换手率%",          38),
    ("pe_ttm",           "市盈率TTM",        39),
    ("amplitude",        "振幅%",            43),
    ("cap_float_yi",     "流通市值(亿)",     44),
    ("cap_total_yi",     "总市值(亿)",       45),
    ("pb",               "市净率",           46),
    ("limit_up",         "涨停价",           47),
    ("limit_down",       "跌停价",           48),
    ("vol_ratio",        "量比",             49),
    ("avg_price",        "均价",             51),
    ("pe_dyn",           "市盈率(动)",       52),
    ("pe_static",        "市盈率(静)",       53),
    ("high_52w",         "52周最高",         67),
    ("low_52w",          "52周最低",         68),
    ("float_shares",     "流通股本(股)",     72),
    ("total_shares",     "总股本(股)",       73),
]

NUMERIC = {f[0] for f in FIELDS if f[0] != "name"}


def _code(symbol: str) -> str:
    """600519.SH -> sh600519; 920641.BJ -> bj920641"""
    code, _, ex = symbol.partition(".")
    return ex.lower() + code


def _symbol(raw: str) -> str:
    """sh600519 -> 600519.SH"""
    raw = raw.replace("v_", "")
    return raw[2:] + "." + raw[:2].upper()


def _num(value: str) -> float | None:
    if not value or value in ("-", "--"):
        return None
    try:
        v = float(value)
    except ValueError:
        return None
    return v if v == v and abs(v) != float("inf") else None


def fetch_batch(codes: list[str]) -> str:
    url = "https://qt.gtimg.cn/q=" + ",".join(codes)
    last: Exception | None = None
    for attempt in range(MAX_RETRY):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=30) as resp:
                return resp.read().decode("gbk", "ignore")
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last = exc
            time.sleep(1.5 * (attempt + 1))
    raise RuntimeError(f"腾讯快照请求失败 {len(codes)} 只: {last}")


def parse(body: str) -> pl.DataFrame:
    rows: list[dict] = []
    for line in body.strip().split("\n"):
        if '="' not in line:
            continue
        key, payload = line.split('="', 1)
        parts = payload.rstrip('";\n').split("~")
        if len(parts) < 76:
            continue
        rec: dict = {"symbol": _symbol(key)}
        for col, _label, idx in FIELDS:
            if idx >= len(parts):
                rec[col] = None
            elif col == "name":
                rec[col] = parts[idx].strip() or None
            else:
                rec[col] = _num(parts[idx])
        rows.append(rec)
    if not rows:
        return pl.DataFrame()
    df = pl.DataFrame(rows)
    # 派生列: 距 52 周高点 / 低点百分比, 以及成交额(元)
    df = df.with_columns([
        pl.when((pl.col("high_52w") > 0) & pl.col("price").is_not_null())
          .then((pl.col("price") / pl.col("high_52w") - 1) * 100)
          .otherwise(None).alias("pct_to_52w_high"),
        pl.when((pl.col("low_52w") > 0) & pl.col("price").is_not_null())
          .then((pl.col("price") / pl.col("low_52w") - 1) * 100)
          .otherwise(None).alias("pct_from_52w_low"),
        (pl.col("amount_wan") * 10_000).alias("amount"),
        # 自检用「流通市值/价格」反推股本: 市值给到 2 位小数, 比换手率(2 位小数、
        # 小换手时相对误差被放大)稳定得多。
        pl.when((pl.col("cap_float_yi") > 0) & (pl.col("price") > 0))
          .then(pl.col("cap_float_yi") * 1e8 / pl.col("price"))
          .otherwise(None).alias("_float_implied"),
    ])
    return df


def universe() -> list[str]:
    inst = pl.read_parquet(DATA / "instruments" / "instruments.parquet")
    syms = inst.filter(pl.col("type") == "stock")["symbol"].to_list()
    return [s for s in syms if s.endswith((".SH", ".SZ", ".BJ"))]


def write_config() -> None:
    """写扩展表配置, 让 TSP 面板 / 因子注入识别这张表。"""
    EXT_DIR.mkdir(parents=True, exist_ok=True)
    cfg = {
        "id": EXT_ID,
        "label": "腾讯估值快照",
        "mode": "timeseries",
        "description": (
            "腾讯自选股公开行情快照: PE/PB/市值/量比/52周高低/换手率/精确流通股本。"
            "每日收盘后追加当天分区, 供选股与回测按日对齐使用。"
        ),
        "fields": [{"name": "symbol", "dtype": "string", "label": "标的代码"}]
        + [{"name": c, "dtype": "string" if c == "name" else "float", "label": lab}
           for c, lab, _ in FIELDS]
        + [
            {"name": "pct_to_52w_high", "dtype": "float", "label": "距52周高%"},
            {"name": "pct_from_52w_low", "dtype": "float", "label": "距52周低%"},
            {"name": "amount", "dtype": "float", "label": "成交额(元)"},
        ],
    }
    path = EXT_DIR / "config.json"
    import json
    path.write_text(json.dumps(cfg, ensure_ascii=False, indent=2), encoding="utf-8")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default=date_cls.today().isoformat(), help="分区日期")
    ap.add_argument("--workers", type=int, default=4, help="并发批次数")
    ap.add_argument("--limit", type=int, default=0, help="只取前 N 只, 调试用")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    t0 = time.time()
    syms = universe()
    if args.limit:
        syms = syms[: args.limit]
    print(f"[1/3] 全市场 {len(syms)} 只, 分 {(len(syms) + BATCH - 1) // BATCH} 批")

    batches = [_code(s) for s in syms]
    chunks = [batches[i:i + BATCH] for i in range(0, len(batches), BATCH)]
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        bodies = list(pool.map(fetch_batch, chunks))

    df = pl.concat([x for x in (parse(b) for b in bodies) if not x.is_empty()])
    print(f"[2/3] 解析 {df.height} 只 ({time.time() - t0:.1f}s)")

    # 数据质量自检: 流通股本 vs 换手率反推值
    chk = df.filter(
        pl.col("_float_implied").is_not_null()
        & pl.col("float_shares").is_not_null()
        & (pl.col("float_shares") > 0)
    ).with_columns(
        ((pl.col("_float_implied") - pl.col("float_shares"))
         / pl.col("float_shares") * 100).abs().alias("_d")
    )
    if chk.height:
        bad = (chk["_d"] > 5).sum()
        print(f"      股本自检 {chk.height} 只, 偏差>5% {bad} 只, 最大 {chk['_d'].max():.1f}%")

    df = df.drop("_float_implied")

    out = TS_DIR / f"date={args.date}"
    part = out / "part.parquet"
    if args.dry_run:
        print(f"[3/3] dry-run: 将写入 {part} ({df.height} 行 × {len(df.columns)} 列)")
        print(df.select(["symbol", "name", "price", "pe_ttm", "pb", "vol_ratio",
                         "turnover_rate", "float_shares"]).head(5))
        return 0

    out.mkdir(parents=True, exist_ok=True)
    df.write_parquet(part, compression="zstd", compression_level=3)
    write_config()

    # 回读校验
    back = pl.read_parquet(part, columns=["symbol"])
    print(f"[3/3] 写入 {part.name}  {df.height} 行 / {back.height} 只  "
          f"({part.stat().st_size / 1024:.0f} KB, {time.time() - t0:.1f}s)")
    print(f"      列: {', '.join(df.columns)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
