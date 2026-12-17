# 美股日内成交量占比曲线

把「盘中已成交多少」折算成「按这个节奏走完全天是多少倍」用的基准曲线。
A 股那条是 `intraday_curve.py`（241 点、成交额），美股这条是 `us_intraday_curve.py`
（391 点、成交股数），两者解决的是同一个问题：**线性折算在早盘会把量能放大 2~4 倍**。

## 为什么必须做

`volume_stats` 原来的 `pace_ratio = 累计 ÷ 中位量 ÷ 时间进度`，等于假设 390 分钟均匀成交。
美股恰恰最不均匀 —— 开盘第一分钟（集合竞价 + market-on-open 全部在这一分钟落袋）：

| 2026-12-04 10:14 ET | 首根占全天累计 | 累计/中位量 | 时间进度 | 线性 pace | 真实情况 |
|---|---|---|---|---|---|
| 标普500 | 25.4% | 18.4% | 11.3% | 1.63× | 略偏放量 |
| 纳斯达克100 | 29.5% | 29.4% | 11.3% | 2.72× | 明显放量 |
| 道琼斯 | 36.2% | 35.2% | 11.3% | 3.29× | 放量 |

三个指数同一天不可能分化到 2 倍，差异几乎全部来自「开盘集中度」。分母换成
「该时点历史典型累计占比」后，同一时刻的横向比较才有意义。

## 数据从哪来（关键约束）

腾讯 `usMinute/query` **只返回当日** 391 根累计量。实测：

- 带 `date=20261203` 参数 → 仍返回当日 49 根（参数被忽略）
- `m1` 分钟K（`usfqkline`/`mkline`）→ 美股无数据
- 东财 `push2his` / `push2` 的 kline 路径 → 本机 `RemoteDisconnected`
- Yahoo `query1.finance.yahoo.com` → **地区性 403**（返回中文拦页，整站不可用）
- 新浪 `US_MinKService` → `Service not valid`
- Nasdaq `api.nasdaq.com` 的 chart → 只有当日分时，历史是日线
- Futu OpenD（11111 是 xray 代理，不是 OpenD）、IBKR → 未运行

结论：**历史分钟量在免费源里拿不到**，只能每天收盘后存一条，靠天数累积。
所以要等满 3 个交易日才有曲线；这期间 `pace_ratio` 为 `null`，前端只显示
「累计 ÷ 中位量」并标注曲线累积进度，绝不拿线性折算顶替。

## 三个文件

| 文件 | 作用 |
|---|---|
| `tools/us_intraday_curve_sync.py` | 抓 3 个指数当日分时 → `data/us_intraday_curve/date=YYYY-MM-DD/part.parquet` |
| `tools/rebuild_us_intraday_curve.py` | 跨日取中位数 → `backend/app/services/_us_intraday_curve_data.py` |
| `backend/app/services/us_intraday_curve.py` | 运行时查表（**带 mtime 热更新**，重建后不用重启后端） |

```bash
# 收盘后手动采一次（盘中会拒绝写盘，只打印）
backend/.venv/bin/python tools/us_intraday_curve_sync.py
# 盘中想留一份观察（写 complete=False，不进基准）
backend/.venv/bin/python tools/us_intraday_curve_sync.py --allow-partial
# 重建曲线
backend/.venv/bin/python tools/rebuild_us_intraday_curve.py
backend/.venv/bin/python tools/rebuild_us_intraday_curve.py --print   # 只看不写
```

## 数据完整性判据

- `complete=True` 的条件：行数 = 391 且最后一根 ≥ `1555`。半日市（感恩节次日）
  停在 1300 附近 → `complete=False`，不参与中位曲线。
- `seq` 由 `hhmm` 反算（不是行号）。2026-12-07 起美股要上 23 小时交易，腾讯分时
  可能混入隔夜 bar，用行号会让整条曲线整体位移。
- `diff_pct` = 分时累计 vs 同日日K 量，实测偏差 0.1~0.6%（日K 会持续更新到今天最后一秒），
  超过 5% 说明分时被截断。
- 重建前按「组」去重：同一 (日期, 指数) 若既有腾讯采集又有回填来源，按
  `tx > av > yahoo` 取一条。注意粒度是组，不是行 —— 对整表 `unique(date, index_code)`
  会把 391 根序列压成 1 行（已踩过）。

## 定时任务

`com.mhy.tsp.us_curve` → `tools/daily_us_curve.sh`，**北京时间 05:40 / 06:40，周二~周六**。

- 16:00 ET 收盘 = 夏令时 04:00 / 冬令时 05:00 北京时间（次日），05:40 两季都在收盘后
- 06:40 是腾讯延迟更新的兜底重跑（同一分区幂等覆盖）
- 周二~周六 覆盖周一~周五的收盘
- 历史回填默认**不跑**（三条路都不通，见下节）；升级 AV premium 后设 `AV_PREMIUM=1` 才会自动回填

注册（沙箱内 `launchctl bootstrap` 会报 `5: I/O error`，需在用户终端执行）：

```bash
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.mhy.tsp.us_curve.plist
launchctl print gui/$(id -u)/com.mhy.tsp.us_curve | head -20   # 应有 10 个触发点
```

## 历史回填：实测三条路都不通（2026-12-04 复核）

| 通道 | 结果 |
|---|---|
| 腾讯 `usMinute` | 只给**当日** 391 根；`date=` 参数被服务端忽略 |
| 腾讯 `m1` 分钟K | 美股无数据（`bad params` / 空） |
| 东财 `push2his` / `push2` | 本机 **RemoteDisconnected**（连报价主机也一样，是网络层不通） |
| Yahoo `query1` 1m | **地区性 403**，返回中文拦页，整站不可用 |
| 新浪 `US_MinKService` | `Service not valid` |
| Nasdaq `api.nasdaq.com` | chart 只有当日分时，历史是日线 |
| Alpha Vantage | 免费档 `month=` 与 `outputsize=full` **都是 premium 端点**；`compact` 只给最近 100 根 1min，撑不起跨日形状 |
| Futu / IBKR | OpenD 未运行（11111 是代理端口）、7497/4001 未监听 |

**结论：历史分钟量只能逐日积累，`min_days=2` 是启用门槛。** 按定时任务节奏：
周五收盘采第 1 天 → 周一第 2 天，**周二早上曲线自动上线**。

2 天而非 3 天的取舍：两天取中位 = 两日均值，抗噪弱于 3 日——若其中一天恰好是
异常放量/缩量日，整条曲线形状会被带偏约 5~10%。启用提前一个交易日，代价是这个精度。
想让某次重建更保守可跑 `--min-days 3`，但**次日定时任务会用默认 2 天重跑覆盖**，
要长期生效需改 `tools/rebuild_us_intraday_curve.py` 的 `DEFAULT_MIN_DAYS`。

未达标时 `pace_ratio` 一律返回 `None`，前端显示「累计 ÷ 中位量」并标注
「曲线累积中 n/2 日」——**不用线性折算兜底**，避免再把开盘集中度误当成量能差异。

### 样本窗口标准：形状曲线 20 日，日均量基线 63 日（别统一）

两者目的不同，窗口不该照搬：

- **日均量基线 `baseline_days=63`**：估的是「水位」，要看住月度季节性、期权到期周、
  季度调仓带来的成交量漂移，63 个交易日 ≈ 一个季度，是之前算过并验证的口径。
- **日内形状曲线**：估的是 391 个时点的 `累计占比`，只需要形状，不需要水位。
  按 `sqrt(n)` 收敛，样本一多精度立刻够用，再往上加几乎白拿，还会把旧形态混进来。

实测依据（2026-12-10，4 日样本 12-04 / 12-07 / 12-08 / 12-09，取各 seq 跨日标准差再对时段平均）：

| 指数 / 时段 | 占比均值 | 日间 SD | CV | 中位标准误 n=20 | n=63 | pace 相对误差 n=20 / n=63 |
|---|---|---|---|---|---|---|
| SPX 开盘 30m | 8.74% | 1.28pp | 15.2% | 0.29pp | 0.16pp | 3.3% / 1.8% |
| SPX 上午 | 22.27% | 2.23pp | 10.3% | 0.50pp | 0.28pp | 2.2% / 1.3% |
| NDX 开盘 30m | 13.22% | 2.72pp | 21.2% | 0.61pp | 0.34pp | 4.6% / 2.6% |
| DJIA 开盘 30m | 14.43% | 3.19pp | 22.4% | 0.71pp | 0.40pp | 4.9% / 2.8% |

结论：20 日已把 `pace` 的估计误差压到 2~5%，63 日只能再降到 1.3~2.8%（`sqrt(63/20)=1.77`），
而单日自身的形状偏离是 **15~22%**（CV 列）——再往下压估计误差对判断「今天放量没有」
没有实质帮助，却要把 3 个月前的四巫日、半日市、旧波动率区间带进来。所以取 20 日滚动。

`--window` 默认 20（0=不限），少于 20 天时全部用上，只是继续攒；`min_days=2` 仍只是启用门槛。
例如 2026-12-10 时点为 4 日，2027-01 上旬攒满 20 日后自动滚动，无需人工干预。

### 若将来升级 Alpha Vantage premium

把 key 写进 `TSP/conf/tsp.env`（注意是项目根目录的 `conf/`，不是 `tick-stock-panel/conf/`）：

```
ALPHAVANTAGE_API_KEY=xxxxxxxx
```

```bash
backend/.venv/bin/python tools/us_intraday_curve_sync.py --backfill-av 20
```

回填用 SPY/QQQ/DIA 代理指数 —— 日内分布由全市场订单流决定，ETF 与指数在这一层
几乎没有差别。回填分区 `source=av`，采集分区 `source=tx`，重建时 tx 优先。

## 已知限制

- 曲线是「平均形状」。放量日的开盘占比通常略高于均值，用它折算会**低估**节奏约
  5~10%（方向保守，不会误报放量），与 A 股那条曲线同一性质。
- 样本 < 20 天时中位数不够稳，`curve_meta().n_days`（实际用了几日）与 `window_days`（窗口上限，默认 20）都会带出来。
- 只修「时间进度」，不修「数据本身滞后」：腾讯分时若延迟 1~2 分钟，节奏仍会偏低。
