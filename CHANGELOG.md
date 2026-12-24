# 更新日志

本项目遵循[语义化版本](https://semver.org/lang/zh-CN/)。每个版本的变更分四类列出：新增功能、功能优化、问题修复、其他重要变更（没有内容的小标题省略）。

## [未发布]

## [1.0.0] - 2026-12-24

### 新增功能

- `pm-data fetch`：拉取钱包的成交、活动、持仓和官方统计。可中断续传，重复执行只补新增；总是发送 `start >= 1`，不会只拿到最近三年的数据。持仓每页取 500 行，某一页一直返回 503 时自动减半重翻（超大钱包每页 1000 行会超过服务端超时）。
- `pm-data markets`：从 Gamma 补全市场和代币元数据，并核对每个市场都取到了。
- `pm-data build`：生成事实表（`fact_trades`、`fact_activity`）和完整账本，同时按 FIFO 和平均成本计算盈亏；已结算未赎回的持仓按结算结果估值。
- `pm-data verify-chain`：用链上余额核对全部现金流水，从链上补回官方成交接口空洞里的成交，并抽样与交易回执核对；还用回执确定旧合约上非 crypto 类别吃单卖出的手续费，并把多结果市场的转换入账。免密钥的公共节点即可。
- `pm-data reconcile`：与官方逐市场对账，差额最大的市场用链上回执判断哪边正确。
- `pm-data screen`：按 `v2`、`v1`、`crypto15m`、`crypto5m` 预设筛选盈利钱包，候选可来自清单文件、近期短周期市场的成交和官方排行榜。
- `pm-data export`：导出 trades、transfers、positions、prices、pnl_summary，支持 CSV、JSON、JSONL、Parquet。
- `pm-data run`：一条命令依次执行以上步骤并写运行清单；`--since` 不是 `all` 时只做时间窗口的核对。
- `pm-data schedule`：按配置定时执行，失败写日志并可调用告警命令。
- `pm-data doctor`：检查接口、节点、磁盘空间和配置。

### 其他重要变更

- 代码移植自 [polymarket_data_crypto](https://github.com/shenchuangwl/polymarket_data_crypto)（MIT），移植时修正了 8 处会漏数据或算错金额的问题，每处都有回归测试。
- 只读工具：不下单、不签名、不接触私钥。不需要任何密钥就能完成全部功能。

