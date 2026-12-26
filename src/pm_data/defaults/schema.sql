-- pm_data 的 DuckDB 表结构（随包安装）。金额和份额一律 DECIMAL(38,6)，价格保留接口给出的全部位数。
-- token_id 一律按字符串保存。

-- ---------------------------------------------------------------- 请求记录与断点
CREATE TABLE IF NOT EXISTS fetch_log (
  source VARCHAR, endpoint VARCHAR, params_hash VARCHAR, params_json VARCHAR, page INTEGER, cursor VARCHAR,
  rows INTEGER, status VARCHAR, http_status INTEGER, error VARCHAR, archive_path VARCHAR,
  fetched_at_utc TIMESTAMP, seq BIGINT
);
CREATE TABLE IF NOT EXISTS feed_state (
  wallet VARCHAR, feed VARCHAR,
  status VARCHAR,                -- running | complete
  window_start BIGINT, window_end BIGINT,
  boundary BIGINT,               -- 最后一个完整入库的时间戳（按拉取方向）
  covered_from BIGINT, covered_to BIGINT,
  rows_returned BIGINT, rows_stored BIGINT,
  run_id VARCHAR, updated_at_utc TIMESTAMP,
  PRIMARY KEY (wallet, feed)
);
CREATE TABLE IF NOT EXISTS wallet_runs (
  run_id VARCHAR, wallet VARCHAR, command VARCHAR, args_json VARCHAR, since VARCHAR,
  window_start BIGINT, window_end BIGINT, started_at_utc TIMESTAMP, finished_at_utc TIMESTAMP,
  status VARCHAR, detail_json VARCHAR
);
CREATE TABLE IF NOT EXISTS build_state (
  -- 每个钱包的构建做到哪一步。status：building 是正在重写成交表、账本和报告（中途被杀就停在这里）| checking 是 verify-chain
  -- 得出了结论、还没写进完整性报告 | complete 是全部写完了。export、reconcile、chain-recover 只读 complete 的
  wallet VARCHAR PRIMARY KEY, status VARCHAR, command VARCHAR, run_id VARCHAR, started_at_utc TIMESTAMP,
  finished_at_utc TIMESTAMP,     -- 最近一次做完的构建。下面两项也是那时记下的
  tables_mark VARCHAR,           -- 成交表、活动表、账本的行数和现金合计。与现在的不同，就是后来又被改过或删掉了
  events_mark VARCHAR,           -- 已经入账的链上结论。与现在的 chain_extra_events 不同，就是有结论还没入账
  cash_feeds_end BIGINT,         -- 最近一次现金余额核对的时候，数据流取到了哪个时刻
  -- 现金余额核对还欠着什么：failed 是有归不了类的差额 | recovered 是补回过成交，之后没有再核对通过 | checking 是 verify-chain 改过账、
  -- 还没有做完。有它就不算完整；之后有一次范围不比它小的核对得出了着落才清掉，节点查不到、账本又变了、只抽了样
  -- 而没有看过那一处（cash_open_at），都不算
  cash_open VARCHAR,
  cash_open_from BIGINT,         -- 欠着的是从哪个时刻起的账（时间窗口的起点）；0 或者没有值是全部历史
  cash_open_at VARCHAR,          -- 归不了类的差额在哪几段时间里：[[起, 止], …]；没有值是说不出在哪里
  window_from BIGINT,            -- 这份账是按哪个时间窗口构建的（起点）；没有值是全部历史
  feeds_end BIGINT               -- 构建的时候，数据流取到了哪个时刻
);
ALTER TABLE build_state ADD COLUMN IF NOT EXISTS cash_open VARCHAR;
ALTER TABLE build_state ADD COLUMN IF NOT EXISTS cash_open_from BIGINT;
ALTER TABLE build_state ADD COLUMN IF NOT EXISTS cash_open_at VARCHAR;
ALTER TABLE build_state ADD COLUMN IF NOT EXISTS window_from BIGINT;
ALTER TABLE build_state ADD COLUMN IF NOT EXISTS feeds_end BIGINT;

-- ---------------------------------------------------------------- 接口原样行（只增不改）
CREATE TABLE IF NOT EXISTS api_activity (
  wallet VARCHAR, proxy_wallet VARCHAR, ts BIGINT, row_key VARCHAR, dup_seq INTEGER,
  type VARCHAR, side VARCHAR, token_id VARCHAR, condition_id VARCHAR, outcome VARCHAR, outcome_index INTEGER,
  size DECIMAL(38,6), usdc_size DECIMAL(38,6), price DECIMAL(38,18), tx_hash VARCHAR,
  slug VARCHAR, event_slug VARCHAR, title VARCHAR, is_combo BOOLEAN,
  source VARCHAR, ingest_run_id VARCHAR, raw_ref VARCHAR,
  PRIMARY KEY (wallet, row_key, dup_seq)
);
CREATE TABLE IF NOT EXISTS api_trades (
  wallet VARCHAR, variant VARCHAR,       -- all（taker_only=false）| taker（taker_only=true）
  proxy_wallet VARCHAR, ts BIGINT, row_key VARCHAR, dup_seq INTEGER,
  side VARCHAR, token_id VARCHAR, condition_id VARCHAR, outcome VARCHAR, outcome_index INTEGER,
  size DECIMAL(38,6), price DECIMAL(38,18), tx_hash VARCHAR,
  slug VARCHAR, event_slug VARCHAR, title VARCHAR,
  source VARCHAR, ingest_run_id VARCHAR, raw_ref VARCHAR,
  PRIMARY KEY (wallet, variant, row_key, dup_seq)
);
CREATE TABLE IF NOT EXISTS api_combo_activity (
  wallet VARCHAR, proxy_wallet VARCHAR, ts BIGINT, id VARCHAR, type VARCHAR, tx_hash VARCHAR,
  combo_condition_id VARCHAR, combo_position_id VARCHAR, amount_usdc DECIMAL(38,6), payout_usdc DECIMAL(38,6),
  block_number BIGINT, raw_json VARCHAR, ingest_run_id VARCHAR,
  PRIMARY KEY (wallet, id)
);
CREATE TABLE IF NOT EXISTS api_positions (
  wallet VARCHAR, status_query VARCHAR,  -- OPEN | CLOSED
  proxy_wallet VARCHAR, token_id VARCHAR, condition_id VARCHAR, status VARCHAR,
  current_size DECIMAL(38,6), total_size DECIMAL(38,6), avg_price DECIMAL(38,18),
  entry_cost_usdc DECIMAL(38,6), entry_fees_usdc DECIMAL(38,6), total_cost_usdc DECIMAL(38,6),
  current_price DECIMAL(38,18), current_value DECIMAL(38,6),
  realized_pnl DECIMAL(38,6), unrealized_pnl DECIMAL(38,6), total_pnl DECIMAL(38,6),
  redeemable BOOLEAN, mergeable BOOLEAN, negative_risk BOOLEAN, module VARCHAR,
  slug VARCHAR, event_slug VARCHAR, event_id VARCHAR, title VARCHAR, outcome VARCHAR, outcome_index INTEGER,
  opposite_token_id VARCHAR, end_date VARCHAR, first_entry_at BIGINT, last_event_at BIGINT,
  snapshot_at_utc TIMESTAMP, ingest_run_id VARCHAR, raw_ref VARCHAR,
  page_no INTEGER                -- 这一行在第几页（从 0 数）：续传之后靠它确认是从第一页开始、一页不缺的；再翻一遍补进来的行是空的
);
-- 早期版本建的库没有这一列
ALTER TABLE api_positions ADD COLUMN IF NOT EXISTS page_no INTEGER;
CREATE TABLE IF NOT EXISTS api_user_stats (
  wallet VARCHAR, fetched_at_utc TIMESTAMP, as_of_ts BIGINT, source_block BIGINT, stats_json VARCHAR,
  ingest_run_id VARCHAR
);
CREATE TABLE IF NOT EXISTS api_user_pnl (
  wallet VARCHAR, ts BIGINT, source_block BIGINT, trade_count BIGINT, realized_market_pnl DECIMAL(38,6),
  position_pnl DECIMAL(38,6), economic_pnl DECIMAL(38,6), point_json VARCHAR, fetched_at_utc TIMESTAMP,
  PRIMARY KEY (wallet, ts)
);
CREATE TABLE IF NOT EXISTS api_position_snapshots (
  wallet VARCHAR, date_utc VARCHAR, token_id VARCHAR, condition_id VARCHAR, size DECIMAL(38,6),
  avg_price DECIMAL(38,18), cost_basis DECIMAL(38,6), price DECIMAL(38,18), module VARCHAR, slug VARCHAR,
  fetched_at_utc TIMESTAMP
);

-- ---------------------------------------------------------------- 维度表
CREATE TABLE IF NOT EXISTS dim_markets (
  condition_id VARCHAR PRIMARY KEY, market_id VARCHAR, question VARCHAR, slug VARCHAR,
  event_id VARCHAR, event_slug VARCHAR, category VARCHAR, fee_type VARCHAR, fees_enabled BOOLEAN,
  maker_rebates_fee_share_bps VARCHAR, neg_risk BOOLEAN, version VARCHAR, active BOOLEAN,
  closed BOOLEAN, closed_time TIMESTAMP, end_date TIMESTAMP, start_date TIMESTAMP,
  outcomes_json VARCHAR, outcome_prices_json VARCHAR, clob_token_ids_json VARCHAR,
  uma_resolution_status VARCHAR, timeframe VARCHAR, coin VARCHAR, window_start_ts BIGINT,
  source VARCHAR, fetched_at_utc TIMESTAMP
);
CREATE TABLE IF NOT EXISTS dim_tokens (
  token_id VARCHAR PRIMARY KEY, condition_id VARCHAR, outcome_index INTEGER, outcome VARCHAR,
  resolved BOOLEAN, final_price DECIMAL(38,18), module VARCHAR, neg_risk BOOLEAN, source VARCHAR,
  fetched_at_utc TIMESTAMP
);

-- ---------------------------------------------------------------- 阶段 B：事实表
CREATE TABLE IF NOT EXISTS fact_trades (
  chain_id INTEGER, tx_hash VARCHAR, event_index INTEGER, fill_seq INTEGER, event_index_source VARCHAR,
  block_number BIGINT, timestamp_utc TIMESTAMP, source_timestamp TIMESTAMP,
  wallet VARCHAR, role VARCHAR, maker VARCHAR, taker VARCHAR,
  token_id VARCHAR, condition_id VARCHAR, market_id VARCHAR, outcome VARCHAR, side VARCHAR,
  price DECIMAL(38,18), token_amount DECIMAL(38,6), usdc_amount DECIMAL(38,6),
  fee_usdc DECIMAL(38,6), fee_basis VARCHAR, gas_used BIGINT, gas_price BIGINT,
  source VARCHAR, source_version VARCHAR, ingest_run_id VARCHAR, recon_status VARCHAR, recon_detail VARCHAR,
  -- 辅助列
  ts BIGINT, gross_size DECIMAL(38,6), outcome_index INTEGER, slug VARCHAR, event_slug VARCHAR,
  is_combo BOOLEAN, query_wallet VARCHAR
);
CREATE TABLE IF NOT EXISTS fact_activity (
  chain_id INTEGER, tx_hash VARCHAR, seq INTEGER, timestamp_utc TIMESTAMP, ts BIGINT, wallet VARCHAR,
  type VARCHAR, token_id VARCHAR, condition_id VARCHAR, outcome_index INTEGER,
  size DECIMAL(38,6), usdc_size DECIMAL(38,6), price DECIMAL(38,18), slug VARCHAR, event_slug VARCHAR,
  is_combo BOOLEAN, source VARCHAR, source_version VARCHAR, ingest_run_id VARCHAR,
  recon_status VARCHAR, recon_detail VARCHAR, query_wallet VARCHAR,
  side VARCHAR                   -- TIP 的方向（IN / OUT）；其他类型为空
);

-- ---------------------------------------------------------------- 链上证据
CREATE TABLE IF NOT EXISTS raw_rpc_receipts (
  tx_hash VARCHAR PRIMARY KEY, block_number BIGINT, block_ts BIGINT, gas_used BIGINT,
  effective_gas_price BIGINT, receipt_sha256 VARCHAR, receipt_json VARCHAR, rpc_host VARCHAR,
  fetched_at_utc TIMESTAMP
);
CREATE TABLE IF NOT EXISTS chain_address_facts (
  -- 筛选核对“疑似同一人”时问过的共用地址：合约代码几个字节（0 是没有代码）、是不是 EIP-7702 委托、发出过几笔交易（合约为空）
  address VARCHAR PRIMARY KEY, code_bytes INTEGER, delegated BOOLEAN, sent BIGINT, fetched_at_utc TIMESTAMP
);
CREATE TABLE IF NOT EXISTS chain_erc20_transfers (
  tx_hash VARCHAR, log_index INTEGER, block_number BIGINT, token VARCHAR, from_addr VARCHAR, to_addr VARCHAR,
  amount DECIMAL(38,6), PRIMARY KEY (tx_hash, log_index)
);
CREATE TABLE IF NOT EXISTS chain_erc1155_transfers (
  tx_hash VARCHAR, log_index INTEGER, sub_index INTEGER, block_number BIGINT, contract VARCHAR,
  operator VARCHAR, from_addr VARCHAR, to_addr VARCHAR, token_id VARCHAR, amount DECIMAL(38,6),
  PRIMARY KEY (tx_hash, log_index, sub_index)
);
CREATE TABLE IF NOT EXISTS chain_extra_events (
  -- 从链上补回或由现金余额核对发现的行：补回的成交、拆分/合并/赎回，以及接口没有列出的转账。FEE_FIX 是按回执定的卖出
  -- 手续费（fee_usdc），log_index 对应 fact_trades.fill_seq，build 套用到那一笔成交上，自己不入账。
  -- kind 以 API_ 开头的不是事件，是用回执对接口行作的判断，build 按它剔除、不入账：API_DUPLICATE、API_NOT_ONCHAIN 每行是要剔除
  -- 的一个时刻（ts）；API_TIME_CHECK 每笔交易一行，category 是结论，ts 是最终的区块时间，没有可靠的回执时为空
  wallet VARCHAR, kind VARCHAR, tx_hash VARCHAR, block_number BIGINT, ts BIGINT, log_index INTEGER,
  token_id VARCHAR, condition_id VARCHAR, side VARCHAR, role VARCHAR, maker VARCHAR, taker VARCHAR,
  token_amount DECIMAL(38,6), usdc_amount DECIMAL(38,6), price DECIMAL(38,18), fee_usdc DECIMAL(38,6),
  counterparty VARCHAR, category VARCHAR, note VARCHAR, found_by VARCHAR, created_at_utc TIMESTAMP,
  api_rows VARCHAR               -- 附加在接口已有的交易上的行（差额调整、另付的佣金）：算它的时候接口那几行的指纹，行变了就不再入账
);
ALTER TABLE chain_extra_events ADD COLUMN IF NOT EXISTS api_rows VARCHAR;
CREATE TABLE IF NOT EXISTS chain_tx_checks (
  -- 逐笔与链上回执核对的结果。单独存一张表：重新生成 fact_trades 时再套用，核对过的行不会变回 api_only
  query_wallet VARCHAR, tx_hash VARCHAR, status VARCHAR, detail VARCHAR, block_number BIGINT, block_ts BIGINT,
  gas_used BIGINT, gas_price BIGINT, maker VARCHAR, taker VARCHAR, event_index INTEGER, timestamp_shift BOOLEAN,
  checked_at_utc TIMESTAMP, PRIMARY KEY (query_wallet, tx_hash)
);
CREATE TABLE IF NOT EXISTS api_gaps (
  -- 已经定位、但从链上补不回来的缺口（取不到回执等）：涉及的市场在对账时单独列出
  wallet VARCHAR, condition_id VARCHAR, token_id VARCHAR, missing_shares DECIMAL(38,6), detail VARCHAR,
  found_at_utc TIMESTAMP
);
CREATE TABLE IF NOT EXISTS cash_check_points (
  wallet VARCHAR, run_id VARCHAR, ts BIGINT, block_number BIGINT, ledger_cash DECIMAL(38,6),
  chain_balance DECIMAL(38,6), diff DECIMAL(38,6), note VARCHAR
);

-- ---------------------------------------------------------------- 链上重建（chain-recover）
CREATE TABLE IF NOT EXISTS chain_scan_state (
  -- 断点：某个钱包、某个来源（rpc-logs / etherscan）、某一路（日志扫描的主题位置，或账户接口的接口名）
  -- 已经连续取到哪个区块。start_block 是这一段连续范围的起点。
  wallet VARCHAR, source VARCHAR, stream VARCHAR, topic_pos INTEGER, start_block BIGINT, scanned_to_block BIGINT,
  updated_at_utc TIMESTAMP, PRIMARY KEY (wallet, source, stream)
);
CREATE TABLE IF NOT EXISTS chain_scan_segments (
  -- 日志扫描：哪一段区块是哪个节点扫的（同一个节点首尾相接的段合成一行）。交叉核对按它选“另一个节点”，
  -- 不拿扫过这一段的节点核对它自己
  wallet VARCHAR, topic_pos INTEGER, from_block BIGINT, to_block BIGINT, host VARCHAR, updated_at_utc TIMESTAMP
);
CREATE TABLE IF NOT EXISTS chain_logs (
  -- 按“钱包地址出现在日志的索引主题里”扫描到的原始日志：不限定合约，不限定事件
  wallet VARCHAR, block_number BIGINT, log_index INTEGER, tx_hash VARCHAR, tx_index INTEGER, address VARCHAR,
  topic0 VARCHAR, topics_json VARCHAR, data VARCHAR, block_ts BIGINT, removed BOOLEAN, source_host VARCHAR,
  fetched_at_utc TIMESTAMP, PRIMARY KEY (wallet, tx_hash, log_index)
);
CREATE TABLE IF NOT EXISTS chain_account_rows (
  -- 区块浏览器账户接口的原样行（txlist、txlistinternal、tokentx、token1155tx）
  wallet VARCHAR, source_action VARCHAR, block_number BIGINT, tx_hash VARCHAR, ts BIGINT, row_json VARCHAR,
  fetched_at_utc TIMESTAMP
);

CREATE TABLE IF NOT EXISTS chain_block_times (
  -- 区块时间：日志没带区块时间时取区块头得到的，或区块浏览器账户接口自带的 timeStamp。存下来以后不用再取
  block_number BIGINT PRIMARY KEY, ts BIGINT, fetched_at_utc TIMESTAMP
);

-- ---------------------------------------------------------------- 阶段 C：账本与盈亏
CREATE TABLE IF NOT EXISTS ledger_full (
  wallet VARCHAR, seq BIGINT, ts BIGINT, timestamp_utc TIMESTAMP, event_type VARCHAR, subtype VARCHAR,
  tx_hash VARCHAR, condition_id VARCHAR, token_id VARCHAR,
  cash_delta DECIMAL(38,6), share_delta DECIMAL(38,6), price DECIMAL(38,18), fee_usdc DECIMAL(38,6),
  realized_fifo DECIMAL(38,6), realized_avg DECIMAL(38,6), position_after DECIMAL(38,6),
  category VARCHAR, evidence_ref VARCHAR, flags VARCHAR
);
CREATE TABLE IF NOT EXISTS positions_event_driven (
  as_of_timestamp_utc TIMESTAMP, wallet VARCHAR, token_id VARCHAR, condition_id VARCHAR,
  delta_size DECIMAL(38,6), position_size DECIMAL(38,6), seq BIGINT
);
CREATE TABLE IF NOT EXISTS positions_event_driven_costed (
  as_of_timestamp_utc TIMESTAMP, wallet VARCHAR, token_id VARCHAR, condition_id VARCHAR,
  delta_size DECIMAL(38,6), position_size DECIMAL(38,6), cost_basis_fifo_usdc DECIMAL(38,6),
  avg_cost_usdc DECIMAL(38,18), realized_fifo_usdc DECIMAL(38,6), event_type VARCHAR, seq BIGINT
);
CREATE TABLE IF NOT EXISTS positions_snapshot_daily (
  date_utc DATE, wallet VARCHAR, token_id VARCHAR, condition_id VARCHAR, position_size DECIMAL(38,6),
  avg_cost_usdc DECIMAL(38,18)
);
CREATE TABLE IF NOT EXISTS closings (
  -- 每次平仓一行（卖出；同一交易同一市场的赎回/合并合成一次；未赎回的持仓在结算时记一次）
  wallet VARCHAR, ts BIGINT, tx_hash VARCHAR, condition_id VARCHAR, kind VARCHAR,
  pnl_fifo DECIMAL(38,6), pnl_avg DECIMAL(38,6), qty DECIMAL(38,6), proceeds DECIMAL(38,6),
  hold_seconds_wavg DOUBLE, slug VARCHAR
);
CREATE TABLE IF NOT EXISTS pnl_decomposition (
  wallet VARCHAR, condition_id VARCHAR, token_id VARCHAR, slug VARCHAR, event_slug VARCHAR, outcome VARCHAR,
  bought_shares DECIMAL(38,6), sold_shares DECIMAL(38,6), split_shares DECIMAL(38,6),
  merged_shares DECIMAL(38,6), redeemed_shares DECIMAL(38,6), transfer_in_shares DECIMAL(38,6),
  transfer_out_shares DECIMAL(38,6), net_position DECIMAL(38,6),
  buy_cost_usdc DECIMAL(38,6), sell_proceeds_usdc DECIMAL(38,6), redeem_proceeds_usdc DECIMAL(38,6),
  merge_proceeds_usdc DECIMAL(38,6), split_cost_usdc DECIMAL(38,6), fees_usdc DECIMAL(38,6),
  realized_fifo DECIMAL(38,6), realized_avg DECIMAL(38,6),
  settled_unredeemed_fifo DECIMAL(38,6), settled_unredeemed_avg DECIMAL(38,6),
  unrealized_fifo DECIMAL(38,6), unrealized_avg DECIMAL(38,6),
  total_pnl_fifo DECIMAL(38,6), total_pnl_avg DECIMAL(38,6),
  mark_price DECIMAL(38,18), mark_source VARCHAR, mark_time_utc TIMESTAMP, status VARCHAR, flags VARCHAR
);
CREATE TABLE IF NOT EXISTS holding_period_breakdown (
  wallet VARCHAR, bucket VARCHAR, lots BIGINT, qty DECIMAL(38,6), pnl_fifo DECIMAL(38,6)
);
CREATE TABLE IF NOT EXISTS wallet_pnl_timeseries_daily (
  wallet VARCHAR, date_utc DATE, realized_fifo_day DECIMAL(38,6), realized_fifo_cum DECIMAL(38,6),
  income_day DECIMAL(38,6), income_cum DECIMAL(38,6), fees_day DECIMAL(38,6), closings BIGINT, fills BIGINT
);
CREATE TABLE IF NOT EXISTS wallet_summary (
  wallet VARCHAR PRIMARY KEY, summary_json VARCHAR, built_at_utc TIMESTAMP, run_id VARCHAR
);
CREATE TABLE IF NOT EXISTS anomalies_full (
  wallet VARCHAR, kind VARCHAR, severity VARCHAR, condition_id VARCHAR, token_id VARCHAR, tx_hash VARCHAR,
  ts BIGINT, amount DECIMAL(38,6), detail VARCHAR
);
CREATE TABLE IF NOT EXISTS reconciliation (
  wallet VARCHAR, condition_id VARCHAR, event_slug VARCHAR, slug VARCHAR, ours_usdc DECIMAL(38,6),
  official_usdc DECIMAL(38,6), diff_usdc DECIMAL(38,6), reason VARCHAR, detail VARCHAR, in_scope BOOLEAN
);
CREATE TABLE IF NOT EXISTS mark_prices (
  token_id VARCHAR, price DECIMAL(38,18), source VARCHAR, as_of_utc TIMESTAMP, wallet VARCHAR
);
