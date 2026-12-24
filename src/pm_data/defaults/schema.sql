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
  snapshot_at_utc TIMESTAMP, ingest_run_id VARCHAR, raw_ref VARCHAR
);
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
  -- 从链上补回或由现金余额核对发现的行：补回的成交、拆分/合并/赎回，以及接口没有列出的转账
  wallet VARCHAR, kind VARCHAR, tx_hash VARCHAR, block_number BIGINT, ts BIGINT, log_index INTEGER,
  token_id VARCHAR, condition_id VARCHAR, side VARCHAR, role VARCHAR, maker VARCHAR, taker VARCHAR,
  token_amount DECIMAL(38,6), usdc_amount DECIMAL(38,6), price DECIMAL(38,18), fee_usdc DECIMAL(38,6),
  counterparty VARCHAR, category VARCHAR, note VARCHAR, found_by VARCHAR, created_at_utc TIMESTAMP
);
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
