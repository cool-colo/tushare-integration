CREATE OR REPLACE VIEW dwdview_ricequant_stock_securities_margin AS
WITH transform(margin.exchange, ['XSHG', 'XSHE', 'BJSE'], ['SH', 'SZ', 'BJ'], margin.exchange) AS normalized_exchange
SELECT
    margin.trading_date AS trade_date,
    concat(splitByChar('.', margin.order_book_id)[1], '.', normalized_exchange) AS ts_code,
    names.symbol AS name,
    margin.margin_balance AS rzye,
    margin.short_balance AS rqye,
    margin.buy_on_margin_value AS rzmre,
    margin.short_balance_quantity AS rqyl,
    margin.margin_repayment AS rzche,
    margin.short_repayment_quantity AS rqchl,
    margin.short_sell_quantity AS rqmcl,
    margin.total_balance AS rzrqye,
    concat('stock:', ts_code) AS instrument_id,
    margin.instrument_type AS instrument_type,
    normalized_exchange AS exchange,
    ts_code AS source_code,
    margin.event_date AS event_date,
    CAST(margin.available_trade_date AS Date32) AS available_trade_date,
    margin.sys_from AS sys_from,
    margin.sys_to AS sys_to,
    margin.source AS source,
    margin.source_table AS source_table,
    margin.source_batch_id AS source_batch_id,
    margin.source_record_hash AS source_record_hash
FROM dwd_ricequant_stock_securities_margin AS margin
LEFT ANY JOIN (
    SELECT snapshot_date, order_book_id, symbol
    FROM ricequant_instrument
    WHERE snapshot_date = toDate(_ingest_time)
) AS names
    ON margin.trading_date = names.snapshot_date AND margin.order_book_id = names.order_book_id
SETTINGS cast_keep_nullable = 0;
