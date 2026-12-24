# AI-Polymarket-Data

**Polymarket 钱包数据的获取、校验、对账和筛选工具，只读，不交易。**

给定一个或多个 Polymarket 钱包地址，`pm-data` 取回完整历史，重建每一笔成交和完整账本，算出可以与官方逐市场对账的盈亏，并用链上余额核对全部现金流水。它也能按预设条件筛选盈利钱包。

- 不需要任何密钥：官方 Data API、Gamma 和免密钥的 Polygon 公共节点就够了。
- 只读：不下单、不签名、不授权、不接触私钥，不调用需要交易凭证的接口。
- 结果可以复查：每个数字都能追溯到归档的原始响应；与官方对不上的地方保留差额并说明原因，不调阈值。

## 目录

- [功能与边界](#功能与边界)
- [环境要求与安装](#环境要求与安装)
- [快速开始](#快速开始)
- [使用场景](#使用场景)
- [命令与参数](#命令与参数)
- [配置和环境变量](#配置和环境变量)
- [数据获取与校验的流程](#数据获取与校验的流程)
- [输出文件与字段](#输出文件与字段)
- [筛选标准与指标](#筛选标准与指标)
- [复现验证步骤](#复现验证步骤)
- [常见问题](#常见问题)
- [故障排查](#故障排查)
- [最佳实践](#最佳实践)
- [维护者：发布新版本](#维护者发布新版本)
- [代码来源、许可证与免责声明](#代码来源许可证与免责声明)

## 功能与边界

| 阶段 | 做什么 | 命令 |
|---|---|---|
| A 钱包筛选 | 从清单、近期短周期市场的成交或官方排行榜取候选，先用官方数据快速筛，再拉全量算精确指标 | `screen` |
| B 数据获取与链上校验 | 拉取成交、活动、持仓和官方统计；补全市场元数据；生成事实表；用链上余额核对现金流水，补回接口空洞里的成交，抽样核对回执 | `fetch` `markets` `build` `verify-chain` |
| C 全链路交易解析 | 完整账本，FIFO 和平均成本两种盈亏，持仓变化与每日快照，与官方逐市场对账 | `build` `reconcile` `export` |

不做的事：

- 策略分析、建模、回测、实盘。本项目只把这些分析需要的字段准备好。
- 不安装、不运行任何第三方交易机器人代码。
- “突破平台数据限制”在这里只指正确处理分页、时间窗口和默认参数，拿到接口本来就提供的全部数据；不绕过限速或权限。
- 订单层数据（挂单、撤单）在公开接口中不可得。滑点只给出近似值（见[输出文件与字段](#输出文件与字段)）。

## 环境要求与安装

- Python 3.11 及以上（在 Linux 上用 3.12 验证过）
- 约 1 GB 可用内存；磁盘按钱包大小而定（12 万笔成交的钱包约占 210 MB，含原始响应归档）
- 能访问 `data-api.polymarket.com`、`gamma-api.polymarket.com` 和至少一个 Polygon 节点

```bash
git clone https://github.com/shenchuangwl/AI-Polymarket-Data.git
cd AI-Polymarket-Data
python3 -m venv .venv
.venv/bin/python -m pip install -e ".[test]"
.venv/bin/pm-data --version
```

下面的命令都假设已经激活了这个环境（`source .venv/bin/activate`），或者把 `pm-data` 换成 `.venv/bin/pm-data`。

也可以从 [Releases](https://github.com/shenchuangwl/AI-Polymarket-Data/releases) 页面下载 wheel 安装：`pip install ai_polymarket_data-<版本>-py3-none-any.whl`。

## 快速开始

先检查环境：

```bash
pm-data doctor
```

```text
pm-data 1.0.0 自检
  [正常] Data API v2：HTTP 200
  [正常] Gamma：HTTP 200
  [正常] CLOB：HTTP 200
  [正常] Polygon 节点 polygon.drpc.org：HTTP 200
  [正常] Polygon 节点 polygon-bor-rpc.publicnode.com：HTTP 200
  [正常] 至少一个 Polygon 节点可用：2 个可用
  [正常] 磁盘空间：数据目录所在分区剩余 21.3 GB
  [正常] DuckDB：版本 2.0.1
  [正常] 配置：默认配置；数据目录 data
  [正常] 环境变量 POLYGON_RPC_URL：未设置（可选，不影响必做功能）
  [正常] 环境变量 ETHERSCAN_API_KEY：未设置（可选，不影响必做功能）
结论：一切正常，可以开始使用。
```

然后对一个钱包跑完整流程（下面是 2026-12-24 的真实输出，过程日志已省略；这个钱包有 2,158 笔成交，用时约 1 分钟）：

```bash
pm-data -q run 0x788f2cceaa0ff7d7039f1810a1659fe9efe4801b --seed 20261224
```

```text
== 0x788f2cceaa0ff7d7039f1810a1659fe9efe4801b ==
拉取完成 0x788f…801b：activity 返回 3,489 行、新增 3,489 行；trades_all 返回 2,158 行、新增 2,158 行；trades_taker 返回 2,158 行、新增 2,158 行；持仓 OPEN 391、CLOSED 1,343；用时 15.6 秒
  已入库：activity 3,489 行，trades 2,158 行（其中吃单 2,158 行）
市场元数据 0x788f…801b：需要 1,686 个，本次取回 1,686 个，已有 0 个，缺 0 个
构建完成 0x788f…801b：成交 2,158 笔（吃单 2,158、挂单 0、链上补回 0），市场 1,686 个，手续费 72.313890
  完整性：完整
  官方笔数 2,158，官方市场数 1686
  成交盈亏（FIFO）0.54：已实现 907.61，已结算未赎回 -907.07，未实现 0.00；返佣奖励 10.00；自检通过
链上核对 0x788f…801b：现金余额核对 passed（22 个时间点，最大差额 0.000000 USDC，节点请求 66 次）
  抽样 60 笔（成交 40、其他 20）：一致 60（100.0%），不一致 0，节点失败 0，链上不存在 0；角色核对 40/40
对账 0x788f…801b：达标。市场 1,686 个，差额 ≤1 USDC 100.00%、≤5 USDC 100.00%，最大差额 0.00；我方 0.54，官方逐市场合计 0.52，相差 0.02 USDC（官方盈亏绝对值不到 100 USDC，按相差 ≤ 1 USDC 判定）
  user-stats：position_pnl 0.55（我方 0.54），economic_pnl 10.55（我方 10.54），fees_paid 72.31（我方 72.31）
导出 0x788f…801b -> data/export/0x788f2cceaa0ff7d7039f1810a1659fe9efe4801b
  …
  运行清单：data/manifests/20261224T063618Z-788f2cce.json
  报告目录：data/reports/0x788f2cceaa0ff7d7039f1810a1659fe9efe4801b
```

结果都在当前目录的 `data/` 里（已被 `.gitignore` 忽略）：

- `data/reports/<钱包>/`：完整性报告、质检报告、对账表、现金余额核对和抽样结果
- `data/export/<钱包>/`：标准导出文件
- `data/manifests/`：运行清单
- `data/pm_data.duckdb`：全部表，可以用 DuckDB 直接查询
- `data/raw/<钱包>/`：原始响应的压缩归档

## 使用场景

### 单个钱包（全部历史）

```bash
pm-data run 0x钱包地址
```

`run` 依次执行 `fetch → markets → build → verify-chain → reconcile → export`。分步执行也可以，每一步都能单独重跑：

```bash
pm-data fetch 0x钱包地址            # 可以随时中断；重新执行会从断点继续，只补新增
pm-data markets 0x钱包地址
pm-data build 0x钱包地址
pm-data verify-chain 0x钱包地址 --sample 60 --seed 1
pm-data reconcile 0x钱包地址 --explain-top 10
pm-data export 0x钱包地址 --format csv,json,jsonl,parquet
```

一个成交较多的例子（公开的链上地址，12.4 万笔，2026-12-24 的真实结果）：拉取 137 秒；成交 124,205 笔、市场 2,738 个，与官方完全一致；差额不超过 1 USDC 的市场占 100%，最大差额 0.97 USDC；复算盈亏 174,836.21，官方 174,885.88，误差 −0.03%；现金余额核对没有差额；链上抽样 60 笔全部一致。

```bash
pm-data run 0xecd55daa7c6900683b804d1d4db935fbfabe43f4 --seed 2
pm-data reconcile 0xecd55daa7c6900683b804d1d4db935fbfabe43f4 --snapshot-dates 2025-12-31,2026-01-03,2026-01-06
```

```text
对账 0xecd5…43f4：达标。市场 2,738 个，差额 ≤1 USDC 100.00%、≤5 USDC 100.00%，最大差额 0.97；我方 174,836.21，官方逐市场合计 174,885.87，误差 -0.03%
  user-stats：position_pnl 174,885.88（我方 174,836.21），economic_pnl 174,885.88（我方 174,836.21），fees_paid 0.73（我方 0.73）
  收盘持仓 2025-12-31：官方 10 个，我方 10 个，不一致 0 个
  收盘持仓 2026-01-03：官方 10 个，我方 10 个，不一致 0 个
  收盘持仓 2026-01-06：官方 10 个，我方 10 个，不一致 0 个
```

### 多个钱包

```bash
pm-data run 0x钱包A 0x钱包B 0x钱包C
```

逐个处理，互不影响；只要有一个钱包没达标，整条命令的退出码就是 4。每个钱包的原始响应单独放在 `data/raw/<钱包>/`，核对完可以单独删除。

### 时间窗口（成交很多或仍在交易的钱包）

```bash
pm-data run 0x钱包地址 --since 7d          # 也可以写 2026-12-01 这样的日期
```

`--since` 不是 `all` 时，窗口之前取得的份额不在账本里，所以**不给出全历史盈亏，也不做逐市场对账**；只做完整性检查和链上核对，所有输出都标明“仅时间窗口”：

- 笔数：窗口内的入库行数等于接口返回的行数，两个成交接口逐笔配对。
- 份额：只比较首次买入在窗口内的代币。
- 现金余额核对：以窗口内第一组活动的差额为基准，到最后一组应当不变。

之后想要全量：`pm-data fetch 0x钱包地址 --since all`，它只补更早的那一段。

### 筛选盈利钱包

候选来自清单文件（每行一个地址，或带 `wallet` 列的 CSV，例如 AI-Polymarket-Information 导出的 `wallet_mentions.csv`）：

```bash
pm-data screen --candidates config/wallets.example.txt --as-of last-trade
```

候选来自近期的短周期市场和官方排行榜：

```bash
pm-data screen --from-markets 20 --leaderboard --preset crypto15m      # 15 分钟涨跌市场
pm-data screen --from-markets 20 --leaderboard --preset crypto5m       # 5 分钟涨跌市场
```

输出在 `data/screening/<运行编号>/`：`profitable_wallets.csv`、`wallet_profiles.csv`、`wallet_rejection_reasons.csv`、`screening_report.md`。口径见[筛选标准与指标](#筛选标准与指标)。

### 定时执行

在自己的配置文件里写任务（参考 `config/config.example.yaml`）：

```yaml
schedule:
  alert_command: "/path/to/notify.sh"        # 任务失败时调用，参数：任务名、退出码、日志路径
  jobs:
    - name: "daily-window"
      every_minutes: 1440
      command: ["run", "0x钱包地址", "--since", "7d"]
    - name: "morning"
      at: "02:30"                             # 每天 UTC 02:30
      command: ["fetch", "0x钱包地址"]
```

```bash
pm-data --config my.yaml schedule --once      # 执行一轮到期的任务后退出，适合放进 cron
pm-data --config my.yaml schedule --loop      # 一直运行，每 30 秒检查一次
```

每个任务的输出写进 `data/logs/schedule/<任务名>-<时间>.log`。同一个时段内再次执行不会重跑。

## 命令与参数

全局参数写在命令之前：`--config 文件`、`--data-dir 目录`、`-q`（只输出结果）、`--version`。

| 命令 | 作用 | 主要参数 |
|---|---|---|
| `doctor` | 检查各接口、节点、磁盘空间和配置 | — |
| `fetch 钱包…` | 拉取成交、活动、持仓、已平仓、官方统计 | `--since all\|90d\|日期`（默认 `all`）；`--force` 整个窗口重新拉取 |
| `markets 钱包…` | 从 Gamma 补全市场和代币元数据，并核对每个市场都取到了 | — |
| `build 钱包…` | 生成阶段 B 和阶段 C 的表，做笔数和份额核对 | `--offline` 不联网取未结算持仓的价格 |
| `verify-chain 钱包` | 现金余额核对；找到漏掉的成交就补回并重新 `build`；再抽样与链上回执核对 | `--sample N`（默认 60）；`--seed N`；`--no-known-gaps` 不用配置里的空洞清单 |
| `reconcile 钱包` | 与官方逐市场对账并给出是否达标 | `--explain-top N`（默认 10）；`--snapshot-dates 日期,日期`；`--offline` |
| `screen` | 阶段 A 筛选 | `--candidates 文件`、`--from-markets N`、`--leaderboard`、`--preset v2\|v1\|crypto15m\|crypto5m`、`--as-of 日期\|last-trade`、`--window-days N`、`--timeframe 5m\|15m`、`--max-full N`、`--keep-raw` |
| `export 钱包` | 导出标准文件（数据不完整时不导出，退出码 4；只拉了时间窗口时在目录里写 `SCOPE.txt`） | `--format csv,json,jsonl,parquet`（默认 `csv,parquet`） |
| `run 钱包…` | 一条命令执行全部步骤并写运行清单 | `--since`、`--sample`、`--seed`、`--explain-top`、`--format` |
| `schedule` | 按配置定时执行 | `--once`（默认）或 `--loop` |

退出码：

| 退出码 | 含义 |
|---|---|
| 0 | 成功 |
| 1 | 运行错误（含磁盘空间不足） |
| 2 | 参数错误 |
| 3 | 接口或节点不可用 |
| 4 | 数据质量或对账未达标（数据不完整时不给出盈亏） |

## 配置和环境变量

默认配置随包安装（`src/pm_data/defaults/config.yaml`）。要改某一项，新建一个只写这一项的 YAML，用 `--config` 指定（或设环境变量 `PM_DATA_CONFIG`）。常改的几项：

| 键 | 默认 | 说明 |
|---|---|---|
| `storage.duckdb_memory_limit` | `1GB` | DuckDB 的内存上限；内存紧张时调小 |
| `storage.ledger_batch_markets` | `500` | 账本每批处理的市场数（不把整个钱包一次读进内存） |
| `storage.min_free_gb` | `5` | 剩余磁盘空间低于这个数就停止写入 |
| `apis.data.positions_page_size` | `500` | `/v2/positions` 每页行数；持仓极多的钱包出现 503 时调小 |
| `chain.rpc_urls` | 两个免密钥公共节点 | 回执和日志依次尝试 |
| `chain.api_gaps` | 两段 | 官方成交接口已知的空洞（时间和区块范围），发现新的就加在这里 |
| `chain.cash_check.tolerance_usdc` | `0.05` | 现金余额核对的容差 |
| `reconcile.*` | 1%、95%、99.9% | 达标标准：总额误差、差额 ≤ 1 USDC 和 ≤ 5 USDC 的市场占比 |
| `screen.max_fills_full` | `500000` | 超过这个笔数的钱包不拉全量 |
| `screen.presets.*` | — | 各筛选预设的阈值 |
| `schedule.jobs` | 空 | 定时任务 |

环境变量全部可选，也可以写在当前目录的 `.env` 文件里（参考 `.env.example`；已有的环境变量优先）：

| 变量 | 用途 |
|---|---|
| `POLYGON_RPC_URL` | 你自己的 Polygon 归档节点；设置后回执、日志和历史余额都先用它 |
| `ETHERSCAN_API_KEY` | 预留给链上全量核对；不设置不影响任何必做功能 |
| `PM_DATA_DIR` | 数据目录（默认是当前目录下的 `data/`） |
| `PM_DATA_CONFIG` | 配置文件路径 |
| `HTTPS_PROXY` / `HTTP_PROXY` | 代理 |

密钥只从环境变量读取；日志、异常信息和落盘的请求记录在写出前会隐去这些值。

## 数据获取与校验的流程

```text
官方统计、持仓 ──┐
activity（全部类型）─┤ fetch：按时间戳整组入库，断点记录“最后一个完整的时间戳”
trades（全部 + 吃单）─┘        │
                              ▼
Gamma 市场元数据 ──► markets（每批 50 个编号，已结束和未结束各查一次，核对每个市场都取到）
                              │
                              ▼
build：两个成交接口逐笔配对 → fact_trades（份额、现金、手续费、角色）→ 完整账本 → FIFO / 平均成本盈亏
                              │
                              ▼
verify-chain：补已知空洞 → 现金余额核对（链上余额）→ 抽样核对回执
                              │
                              ▼
reconcile：与官方逐市场 total_pnl 对账，差额最大的市场用链上回执判断哪边正确
```

### 官方接口的默认参数陷阱（都已处理）

| 现象 | 处理 |
|---|---|
| `/v2/activity` 和 `/v2/trades` 不带 `start`（或传 0）只返回最近三年 | 总是发送 `start ≥ 1` |
| `/v2/trades` 默认 `taker_only=true`，只给吃单成交 | 全部成交显式传 `false`；再用 `true` 取一次，做计数差集得到挂单/吃单 |
| `/v2/trades` 默认 `filter_amount=0.01`，隐去更小的成交，传 0 也一样 | 传 `filter_type=TOKENS&filter_amount=0.000001` |
| `/v2/activity` 默认去掉充值和提现 | 显式传 `exclude_deposits_withdrawals=false` |
| `/v2/activity` 的 `TIP`（用户之间的直接转账）默认不返回 | 在 `type` 里写明全部 18 种类型；`TIP` 按资金进出入账，不算盈亏 |
| 完全相同的多笔成交分到两页时容易被当成重复 | 按时间戳整组入库，同一秒的行到齐后再编号 |
| `/v2/positions` 的 `CLOSED` 默认按盈亏从高到低排序 | 读完所有页再计算 |
| `/v2/positions` 的查询耗时随每页行数增加：超大钱包每页 1000 行会超过服务端超时，返回 503；游标里带着每页行数，中途改不了 | 持仓每页取 500 行；某一页重试后仍是 503，就把行数减半、从第一页重新翻（最低 50 行） |
| Gamma 的 `condition_ids` 用逗号连成一个会返回空列表（状态码仍是 200）；不写 `limit` 只返回 20 个 | 每个编号写一次参数，写明 `limit=50`，核对返回内容 |

### 两个成交接口合起来用

- **配对**：`/v2/activity?type=TRADE` 和 `/v2/trades` 按（交易哈希、代币、方向、价格、时间）分组，组内按数量从小到大一一对应。配不上说明数据没拿全。
- **份额**取 `trades` 的 `size`（已扣除以份额收取的手续费）。
- **现金**以 2026-04-28 11:02（UTC，新旧交易所合约的分界）为界：之后用 `activity` 的 `usdc_size`（已含手续费）；之前用 `size × price`。
- **手续费**（`fee_usdc`）单独列示，来源记在 `fee_basis`：

| `fee_basis` | 含义 |
|---|---|
| `none` | 没有手续费 |
| `cash_diff` | V2 合约：`usdc_size` 与 `size × price` 的差额 |
| `share_diff` | 旧合约买入：两个接口的份额差 × 价格 |
| `schedule` | 旧合约吃单卖出：按费率表计算（crypto 市场） |
| `chain` | 从链上回执的净转账得到（补回的成交） |
| `unknown` | 无法确定（其他类别的旧合约吃单卖出，要以回执为准），不猜 |

旧合约吃单卖出的费率表（p 是成交价，q = p × (1 − p)；费率项由市场的 `feeType` 决定：`crypto_15_min`、`crypto_fees` 为 0.25 × q²，`crypto_fees_v2` 为 0.072 × q）：

| 成交时间（UTC） | 卖出的手续费 |
|---|---|
| 2026-01-07 00:01 之前 | 不收 |
| 2026-01-07 00:01 至 01-08 01:04 | 份额 × 费率项 |
| 01-08 01:04 至 03-31 04:28 | 份额 × 费率项 × p |
| 03-31 04:28 至 04-28 11:02 | 份额 × 费率项 |
| 04-28 11:02 起 | 已包含在 `usdc_size` 里 |

### 完整性检查

每次 `build` 之后都会做，结果写进 `data_integrity_report.md`：

1. **笔数**：入库的成交笔数不少于官方笔数（只比不晚于官方统计截止时刻的成交）。少于官方是没拿全；多于官方且份额核对没有问题时，记为“官方少计”。
2. **份额**：每个代币“买入份额 + 拆分所得份额”与官方 `total_size` 相差不超过 0.001。
3. **按日期定位**：笔数少于官方时，用 `/v2/user-pnl` 每天的累计笔数找出缺口出现在哪一天。
4. **现金余额核对**（`verify-chain`）：把全部现金流水按时间累加，应当等于同一时刻链上 USDC.e 与 pUSD 的余额之和。比较首尾两组活动，中间再均匀取 20 组；某一段两端的差额不同，就在这一段里二分到相邻两组活动，再按区块二分找到造成变化的交易，并归类：

| 类别 | 含义 | 处理 |
|---|---|---|
| `missed_fill` / `missed_ctf_event` | 接口漏掉的成交，或拆分、合并、赎回 | 从回执补回，重新构建 |
| `erc20_transfer` | 接口没有列出的直接转进转出 | 记为 `ERC20_TRANSFER`，不算盈亏 |
| `deposit_withdrawal_mismatch` | 充值、提现行的金额与回执净变动不符（例如钱包内换币） | 按接口金额入账，差额单独列示 |
| `third_party_commission` | 第三方应用在成交后另收的佣金 | 单独列示，不算提现 |
| `unexplained` | 归不进以上任何一类 | 按数据不完整处理 |

`cash_check` 的结果：

| 结果 | 含义 |
|---|---|
| `passed` | 没有差额 |
| `explained` | 有差额，全部归了类，补得回来的已经补回 |
| `failed` | 有无法归类的差额，按数据不完整处理 |
| `not_applicable` | 差额处处都有，抽样定位的多数是转给同一个地址的佣金：不再逐处定位，完整性以笔数、份额和按日期定位三项为准 |
| `api_gap` | 差额已经定位到交易，但取不到回执，补不回来：照常计算和对账，所有输出都写明缺了什么 |
| `unavailable` | 节点查不到历史余额：这一项没有核对，退出码 3 |

已经停止活动一天以上的钱包，还会比较最后一组活动之后到最新区块的余额，找出此后接口没有列出的转账。没有差额的钱包，现金余额核对约需 45 至 70 次节点请求、10 秒左右。

`verify-chain` 还做两件要靠回执才能确定的事：旧合约上非 crypto 类别的吃单卖出，用回执的实收现金倒推手续费（`fee_basis` 从 `unknown` 变成 `chain`）；多结果市场的转换（`CONVERSION`），按回执里本钱包的净转账入账。这两类在取到回执之前都算“数据不完整”。

完整性结论（`data_integrity_report.md` 的第一行）：

| 结论 | 含义 | 能否给出盈亏 |
|---|---|---|
| 完整 | 笔数等于官方，份额核对通过 | 能 |
| 完整（官方少计） | 笔数多于官方，份额核对通过，现金余额核对为 `passed` 或 `explained` | 能 |
| 笔数多于官方，待现金余额核对 | 同上，但还没有执行 `verify-chain` | 不能 |
| 有已定位但补不回来的缺口 | 见 `api_gap` | 能，涉及的市场单独列出 |
| 仅时间窗口 | 用了 `--since` | 不给全历史盈亏 |
| 数据不完整 | 两个接口配不上、笔数少于官方、缺买入份额、手续费或转换还没用回执确定，或现金余额核对有无法归类的差额 | 不能，退出码 4 |

钱包仍在交易时，官方统计和持仓是实时的，而三个数据流只取到“现在减 10 分钟”：这之后有变动的代币不参加份额核对，官方笔数的截止时刻晚于数据流时也不据此判断缺数据。

### 对账口径

- 官方逐市场盈亏取 `/v2/positions` 的 `total_pnl`（不是 `realized_pnl`）。`CLOSED` 和 `OPEN` 都取，按（`proxy_wallet`、`token_id`）去重，两边都有时留 `OPEN` 那一行。
- 总额对照 `/v2/user-stats`：成交盈亏对 `position_pnl`，加上返佣奖励后对 `economic_pnl`，手续费对 `fees_paid`，笔数对 `trade_count`。
- 默认达标标准：总额误差 ≤ 1%（官方盈亏绝对值不到 100 USDC 时改为相差 ≤ 1 USDC），差额 ≤ 1 USDC 的市场占比 ≥ 95%，≤ 5 USDC 的占比 ≥ 99.9%。
- 官方的逐市场盈亏也会错：差额超过 1 USDC 的市场按差额从大到小取前 10 个，用该市场全部交易的链上回执重算；我方的现金和份额与链上一致、并且这个市场已经没有剩余份额（或剩余份额的结算价经 `/v2/tokens` 确认）时，原因记为 `official_error`，单独列出。

## 输出文件与字段

### 数据库里的表（`data/pm_data.duckdb`）

| 表 | 内容 |
|---|---|
| `api_activity`、`api_trades`、`api_positions`、`api_user_stats`、`api_user_pnl` | 接口原样行（只增不改） |
| `dim_markets`、`dim_tokens` | 市场与代币：结算结果、结束时间、手续费参数、周期和币种 |
| `fact_trades` | 每笔成交一行（字段见下） |
| `fact_activity` | 成交以外的全部活动（没见过的新类型也原样保存并计数） |
| `ledger_full` | 完整账本：`TRADE_FILL`、`CTF_SPLIT`、`CTF_MERGE`、`CTF_REDEEM`、`CONVERSION`、`ERC1155_TRANSFER`、`ERC20_TRANSFER`、`DEPOSIT`、`WITHDRAWAL`、`FEE`、`REWARD`、`UNKNOWN` |
| `positions_event_driven`、`positions_event_driven_costed` | 每个事件后的持仓变化（后者带成本） |
| `positions_snapshot_daily` | 每日收盘持仓快照 |
| `pnl_decomposition` | 逐代币盈亏分解（已实现、已结算未赎回、未实现；FIFO 和平均成本） |
| `closings` | 每次平仓一行（筛选指标的基础） |
| `holding_period_breakdown`、`wallet_pnl_timeseries_daily` | 持仓周期分解、每日盈亏序列 |
| `raw_rpc_receipts`、`chain_erc20_transfers`、`chain_erc1155_transfers` | 链上抽样的回执原文与哈希、解码后的转账 |
| `chain_tx_checks` | 逐笔与回执核对的结果（重新 `build` 时自动套用，核对过的行不会变回 `api_only`） |
| `chain_extra_events` | 从链上补回的成交，现金余额核对发现的转账，回执倒推的手续费，转换的各条腿 |
| `api_gaps` | 已定位但补不回来的缺口：市场、代币、缺少的份额 |
| `reconciliation`、`anomalies_full`、`cash_check_points` | 对账结果、异常清单、现金余额核对的各个时间点 |

`fact_trades` 的字段：

| 字段 | 说明 |
|---|---|
| `chain_id` | 137（Polygon） |
| `tx_hash`、`fill_seq` | 交易哈希；同一交易内的行用 `fill_seq` 区分 |
| `event_index`、`event_index_source`、`block_number`、`maker`、`taker`、`gas_used`、`gas_price` | 接口不返回这些：只有经过链上核对或从链上补回的行才有，其余留空，不编造 |
| `timestamp_utc`、`source_timestamp` | 接口给的时间；链上核对后前者改用区块时间 |
| `wallet`、`role` | 钱包；`taker` 或 `maker` |
| `token_id`、`condition_id`、`market_id`、`outcome`、`side`、`price` | 代币（字符串）、条件编号、市场编号、结果、方向、成交价 |
| `token_amount`、`usdc_amount` | 实际收付的份额和现金（已含手续费的影响） |
| `fee_usdc`、`fee_basis` | 手续费及其来源（见上文） |
| `source`、`source_version`、`ingest_run_id` | `data_api_v2` 或 `chain`；代码版本；拉取批次 |
| `recon_status`、`recon_detail` | `api_only`、`verified_chain`、`mismatch_amount`、`missing_onchain`、`timestamp_shift` 等 |

这些字段支持 9 类后续分析：交易频率（时间）、持仓周期（时间、代币）、价格模式（价格）、仓位规模（份额、现金）、盈亏（现金流）、市场分散度（代币、条件）、gas 成本（只有链上核对过的行才有）、做市识别（角色）、套利链路（角色、同一交易的多行）。

### 报告（`data/reports/<钱包>/`）

| 文件 | 内容 |
|---|---|
| `data_integrity_report.md` / `.json` | 覆盖起止、行数与官方笔数对照、份额核对、现金余额核对、异常 |
| `stage_c_qc_report.md`、`wallet_summary.json` | 账本自检、盈亏分解、持仓周期 |
| `reconciliation.csv`、`recon_summary.csv`、`reconcile_summary.md` | 逐市场：我方、官方、差额、可能原因；汇总结论 |
| `cash_check.json`、`chain_sample.json` | 现金余额核对和抽样核对的结果 |
| `anomalies_full.csv` | 全部异常 |

### 导出文件（`data/export/<钱包>/`）

`pm-data export` 产出五类文件，每类支持 CSV、JSON、JSONL、Parquet（默认只导出 CSV 和 Parquet；JSON 和 JSONL 每笔约 0.9 KB，成交多的钱包会很大）。`token_id` 一律按字符串保存，CSV 里加引号，不会丢失精度。

| 文件 | 内容 |
|---|---|
| `trades` | `fact_trades` 的字段，另加 `slug`、`ref_price`、`ref_price_staleness`、`slippage_bps`、`slippage_cost_usdc` |
| `transfers` | 成交以外的账本行：拆分、合并、赎回、充值、提现、转账、奖励 |
| `positions` | 逐代币的买入、卖出、拆分、合并、赎回份额和净持仓 |
| `prices` | 估值用的价格、来源和时间（结算价或市价） |
| `pnl_summary` | 逐市场盈亏汇总 |

滑点是近似值：参考价取本钱包同一代币此前最近一笔成交价（5 分钟内；没有就放宽到 1 小时、1 天，并在 `ref_price_staleness` 标明）。买入时 `slippage_bps = (成交价 − 参考价) / 参考价 × 10000`，卖出时相反；`slippage_cost_usdc` 只计不利的部分。它含行情波动，只作参考，不从盈亏里扣。

### 盈亏口径

- 净持仓 = 买入 + 拆分 + 转入 − 卖出 − 合并 − 赎回 − 转出；总盈亏 = 已实现 + 未实现。
- 已结算但未赎回的持仓按结算结果估值（赢为 1，输为 0，偶尔是 0.5）。
- 未结算持仓的价格分层获取：官方持仓里的当前价 → CLOB 盘口中间价或最近成交价 → 历史价格。都拿不到就标 `price_missing` 并单独列出，不用 0.5 之类的默认值。
- 有些赎回行的 `token_id` 是空的：按条件编号加 `outcome_index` 找到被赎回的代币，并把同一市场另一侧的余额清零。
- 充值、提现和转账是资金进出，不算盈亏；奖励和返佣单独列示。
- 自检（任何一项失败，退出码为 4）：现金流恒等式、持仓不为负、FIFO 与平均成本的总盈亏一致、每日序列末值等于总额。

## 筛选标准与指标

分两步：先**快速筛**，只用能从官方数据准确得到的条件淘汰（成交笔数、已实现盈利、最大回撤）；通过的再**拉全量**，按每次平仓计算精确指标。只做了第一步的钱包标 `needs_review`，不会标成 `selected`。

- 快速筛用到的官方数据：`v2`、`v1` 用 `/v2/user-stats` 和 `/v2/user-pnl` 的每日曲线；`crypto15m`、`crypto5m` 另外读 `/v2/positions` 的逐市场记录，按市场的开始时间算窗口内的盈利和回撤。
- 成交超过 `screen.max_fills_full`（默认 50 万笔）的钱包不拉全量，直接标 `needs_review`（原因 `too_large_for_full_history`），也不去读它的全部持仓：大户的持仓有上百页，是很重的查询。

| 预设 | 范围 | 条件 |
|---|---|---|
| `v2`（默认） | 全部市场，窗口默认 180 天（不能少于 60 天） | 成交 ≥ 200 或卖出 ≥ 80；已实现盈利 ≥ 1,000；胜率 ≥ 55%；最大回撤 ≤ 35%；外部流入 ≥ 5,000 且 ≥ 盈利的 0.5 倍时转人工复核；利润集中度 < 0.25 才算低风险 |
| `v1` | 全部市场 | 成交 ≥ 30、活跃天数 ≥ 20、市场 ≥ 3；评分 = 0.35 收益率 + 0.25 收益因子 + 0.15 稳定性 + 0.15 风险逆指标 + 0.10 资金效率（各项先归一化） |
| `crypto15m` | 只统计 crypto 15 分钟涨跌市场，窗口默认 365 天 | 窗口内盈利 ≥ 50,000；日均成交 ≥ 10；胜率 ≥ 60%；最大回撤 ≤ 20%；另列最近 180 天和 90 天的表现 |
| `crypto5m` | 只统计 crypto 5 分钟涨跌市场 | 同 `crypto15m` |

指标口径：

- **胜率** = 盈利的平仓次数 / 全部平仓次数；**利润集中度** = 单次最大盈利 / 全部正盈利之和；**收益因子** = 总盈利 / 总亏损。
- **回撤**按已实现盈亏的累计曲线计算，每次平仓取一个点，百分比 = 回撤额 / 历史峰值。峰值还不到 1,000 USDC 的阶段只列回撤额、不算百分比。
- **怎样数平仓**：每笔卖出算一次；同一笔交易里对同一市场的赎回（赢、输两行）合成一次；合并按“交易加市场”算一次；已结算但没有赎回的持仓，在市场结算时按结算价记一次（输掉的份额很多人从不赎回，漏掉它们会高估盈利）。
- 统计窗口的终点默认是今天；`--as-of last-trade` 以该钱包最后一次成交那天的结束为终点，适合早已停止交易的钱包。最后一次成交距今不少于 7 天（`screen.stopped_after_days`）的钱包，报告里标“已停止交易”，随后的结算和赎回也算进窗口；还在交易的钱包不这样标。
- 报告里另外列出按市场统计的胜率和集中度，以及最大回撤的金额和发生时间，只供参考，不参与判定。两种口径可能相差很大。

状态：`selected`、`needs_review`、`rejected`。原因代码包括 `too_few_trades`、`profit_below_min`、`win_rate_below_min`、`drawdown_above_max`、`daily_trades_below_min`、`too_large_for_full_history`、`official_pnl_unreliable`、`same_entity_suspected`、`external_inflow_review`、`data_incomplete`、`full_history_not_run`。

筛选不做链上核对。拉了全量但笔数或份额与官方对不上、或有转换和手续费要从链上回执确定的钱包，标 `needs_review`（原因 `data_incomplete`），表里的指标只供参考；对其中感兴趣的，用 `pm-data run <地址>` 做完链上核对再判断。每个钱包算完就删掉它的原始响应和明细表（加 `--keep-raw` 保留），所以筛选占用的磁盘不会随钱包数增长。

疑似同一人的钱包（候选之间有互转，或共用同一个充值来源）归为一组，每组只保留盈利最高的 1–2 个。没有 `ETHERSCAN_API_KEY` 时只核对充值、提现交易的对手方，报告里注明 `token_transfers_unchecked`。

## 复现验证步骤

仓库带一个端到端的验证脚本：对一个钱包地址跑完整流程，再逐项检查。默认地址是 `0x788f2cceaa0ff7d7039f1810a1659fe9efe4801b`（公开的链上地址，主要交易 crypto 5 分钟涨跌市场）。

```bash
git clone https://github.com/shenchuangwl/AI-Polymarket-Data.git
cd AI-Polymarket-Data
python3 -m venv .venv
.venv/bin/python -m pip install -e ".[test]"
.venv/bin/python -m pytest                                   # 离线测试，不访问网络
.venv/bin/python scripts/verify_wallet.py --out verification_summary.json
```

脚本检查的项目：三个数据流都从最早的历史拉取完成；两个成交接口逐笔配对；每笔成交都有角色；账本自检；成交笔数、市场数、手续费对官方；份额核对；现金余额核对（链上）；链上抽样一致率 ≥ 98%；与官方逐市场对账；五类文件四种格式齐全；标准字段和运行清单。全部通过时退出码为 0。

2026-12-24 的一次真实结果在 `examples/verification_summary.json`：成交 2,158 笔（官方 2,158），市场 1,686 个（官方 1,686），手续费 72.313890（官方 72.31389），复算盈亏 0.544548（官方 0.54955），现金余额核对没有差额，链上抽样 60/60 一致，对账达标。这个钱包以后如果再有成交，数字会随之变化。

换一个地址验证：`.venv/bin/python scripts/verify_wallet.py --wallet 0x钱包地址`。

## 常见问题

**需要 API 密钥吗？** 不需要。全部功能只用公开接口和免密钥的公共节点。

**会不会动我的资金？** 不会。工具不接触私钥，不发送任何交易；JSON-RPC 只允许白名单里的只读方法。

**为什么我方的盈亏和官方网页差一点？** 官方统计每小时更新一次；官方对单个市场有舍入累积；少数市场官方记录本身有误。`reconcile` 会逐市场列出差额和可能原因，差额大的用链上回执判断哪边正确。

**“数据不完整”是什么意思？** 两个成交接口配不上、笔数少于官方、份额核对发现缺买入，或现金余额核对有无法归类的差额。这时不给出盈亏，退出码为 4。先执行 `verify-chain`，它会从链上找出并补回漏掉的成交。

**中断了怎么办？** 重新执行同一条命令。成交和活动从“最后一个完整的时间戳”继续，持仓从失败那一页继续，不会重复入库。

**为什么胜率和别的网站不一样？** 这里按每次平仓计算，并且把从不赎回的输仓在结算时计入。按市场统计的胜率在报告里另外列出。

**能处理仍在交易的钱包吗？** 能。三个数据流共用同一个截止时刻（现在减 10 分钟）；成交特别多的钱包建议用 `--since` 只取时间窗口。

**组合投注和多结果市场？** 组合投注的盈亏单独列出，不进入逐市场对账。多结果市场的转换（`CONVERSION`）由 `verify-chain` 取链上回执后入账（换出份额的成本先减去返还的现金，再平均分给得到的每个代币）；在那之前标 `conversion_unresolved`，算数据不完整。同一事件的市场在对账时合在一起比。

**账户名下有多个钱包？** 成交、活动和已平仓持仓会包含该账户的全部钱包，每行写明是哪一个。现金余额核对需要逐个钱包分开做，当前版本对这种账户返回 `unavailable`。

## 故障排查

| 现象 | 原因与处理 |
|---|---|
| `doctor` 报“必需的接口不可用”，退出码 3 | 网络或代理问题。检查 `HTTPS_PROXY`；确认能访问 `data-api.polymarket.com` |
| `接口不可用（HTTP 429）` | 触发限速。工具会按 `Retry-After` 等待并重试；仍然失败就稍后重新执行，会从断点继续 |
| 持仓接口反复 `HTTP 503`，拉取很慢或以退出码 3 结束 | 这个钱包的持仓太多，单页查询超过了服务端超时。工具会自动把每页行数减半后重翻；也可以在配置里直接调小 `apis.data.positions_page_size`。同时在跑别的大钱包时更容易出现，错开执行 |
| `现金余额核对 unavailable` | 公共节点暂时查不到历史余额。稍后重试，或设置 `POLYGON_RPC_URL` 用自己的归档节点 |
| `磁盘空间不足` | 剩余空间低于 `storage.min_free_gb`。删掉核对完的钱包的 `data/raw/<钱包>/`，或换一个 `--data-dir` |
| `markets` 报缺少元数据，退出码 4 | Gamma 查不到这些条件编号。重试一次；仍然缺就查看 `anomalies_full.csv`，这些市场的旧合约吃单卖出手续费会标 `unknown` |
| 内存不够 | 调小 `storage.duckdb_memory_limit`（例如 `512MB`）和 `storage.ledger_batch_markets` |
| 两个 `pm-data` 同时写同一个数据目录时报数据库被占用 | DuckDB 同一时刻只允许一个进程写。给并行的任务各用一个 `--data-dir` |

## 最佳实践

- 第一次对一个钱包运行，先看 `data_integrity_report.md`，确认“完整”之后再用盈亏数字。
- 成交超过几十万笔的钱包，先用 `--since 30d` 试跑，确认磁盘和时间够用再拉全量。
- 抽样核对时给 `--seed`，结果可以复现。
- 核对完的钱包可以删掉 `data/raw/<钱包>/` 节省空间，数据库里的表不受影响。
- 定时任务用 `--since 7d` 之类的窗口做增量；需要全历史盈亏时再对全量数据执行 `build` 和 `reconcile`。
- 不同用途分开数据目录（例如筛选和单个钱包的深入核对）。
- 发现式筛选（`--from-markets`、`--leaderboard`）有几百个候选，短周期预设的快速筛要读每个候选的全部持仓，默认设置（并发 2）比较保守，可能要两个小时以上。持仓接口每页的耗时与行数成正比，所以想加快就同时调大并发、调小每页行数：配置里写 `screen.threads: 6` 和 `apis.data.positions_page_size: 250`。2026-12-24 实测（385 个候选、约 1.4 万页持仓）速度约为默认设置的 3 倍，没有出现 503；503 变多时调回去。

## 维护者：发布新版本

版本号遵循语义化版本：修复用补丁号，兼容的新功能用次版本号，不兼容的改动用主版本号。标签形如 `v1.0.0`，预发布形如 `v1.1.0-rc.1`。

1. 平时把变更写进 `CHANGELOG.md` 的“未发布”章节，分“新增功能”“功能优化”“问题修复”“其他重要变更”四类。
2. 发版时：

   ```bash
   python scripts/release.py prepare 1.0.1        # 把“未发布”变成带日期的正式版本，并更新两处版本号
   python scripts/release.py check v1.0.1
   git add CHANGELOG.md pyproject.toml src/pm_data/__init__.py
   git commit -m "chore(release): v1.0.1"
   git push origin main                            # 等 CI 通过
   gh workflow run release.yml --ref main -f version=1.0.1     # 可选：预演，只检查、测试、构建，不发布
   git tag -a v1.0.1 -m "v1.0.1" && git push origin v1.0.1
   ```

3. 推送标签后，`.github/workflows/release.yml` 自动检查版本一致性、跑测试、构建 wheel 和源码包、生成 `SHA256SUMS.txt`，并创建 GitHub Release（标题是版本号，正文是发布日期和这个版本的更新日志）。
4. 已发布的标签和 Release 不修改、不删除；发现问题就用新的补丁版本号重新发布。

提交前运行 `python scripts/check_repo.py`：它检查即将提交的内容里有没有密钥、本机路径、数据文件和白名单以外的文档。

## 代码来源、许可证与免责声明

- 代码移植自 [shenchuangwl/polymarket_data_crypto](https://github.com/shenchuangwl/polymarket_data_crypto)（提交 `04c5993fec53bed204535309c8ea206582994eed`，MIT 许可证），移植后独立，不依赖原仓库。移植时修正了 8 处会漏数据或算错金额的问题，每处都有回归测试（`tests/`）。
- 本项目使用 [MIT 许可证](LICENSE)。
- 本项目与 Polymarket 没有关联。数据来自公开接口和公开的链上记录，接口行为可能随时变化。
- **非投资建议**：本工具的输出只用于数据核对与研究，不构成任何投资建议；据此作出的决定由使用者自行负责。
