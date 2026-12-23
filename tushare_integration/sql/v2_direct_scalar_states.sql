direct_benchmark AS (
    SELECT event_date, available_trade_date, picked.1 / 100 AS value,
           picked.2 AS source_batch_id, picked.3 AS source_record_hash
    FROM (
        SELECT event_date, available_trade_date,
               argMax(tuple(pct_chg, source_batch_id, source_record_hash),
                      tuple(sys_from, source_record_hash)) AS picked
        FROM {db}.dwd_index_eod_price
        WHERE source_code = 'H00985.CSI'
          AND event_date BETWEEN (SELECT first_day FROM direct_bounds) AND (SELECT last_day FROM direct_bounds)
          AND available_trade_date <= (SELECT last_cutoff FROM direct_bounds)
        GROUP BY event_date, available_trade_date
    )
),
direct_industry_intervals AS (
    SELECT concat('stock:', ts_code) AS instrument_id,
           greatest(in_date, available_date) AS valid_from, end_date AS valid_to,
           l1_code, source_batch_id, source_record_hash
    FROM {db}.dwd_ci_industry_member
    WHERE end_date > (SELECT first_cutoff FROM direct_bounds)
      AND concat('stock:', ts_code) IN (SELECT arrayJoin(instruments) FROM direct_bounds)
      AND greatest(in_date, available_date) <= (SELECT last_cutoff FROM direct_bounds)
      AND greatest(in_date, available_date) < end_date
),
direct_industry_edges AS (
    SELECT instrument_id, arrayJoin([valid_from, valid_to]) AS state_date
    FROM direct_industry_intervals
    WHERE state_date <= (SELECT last_cutoff FROM direct_bounds)
    GROUP BY instrument_id, state_date
),
direct_industry AS (
    SELECT e.instrument_id AS instrument_id, e.state_date AS available_trade_date,
           if(uniqExactIf(r.l1_code, r.l1_code != '') = 1,
              anyIf(toNullable(r.l1_code), r.l1_code != ''), CAST(NULL, 'Nullable(String)')) AS value,
           arrayStringConcat(arraySort(groupUniqArrayIf(r.source_batch_id, r.source_batch_id != '')), '|') AS source_batch_id,
           hex(MD5(arrayStringConcat(arraySort(groupUniqArrayIf(r.source_record_hash, r.source_record_hash != '')), '|'))) AS source_record_hash
    FROM direct_industry_edges e LEFT JOIN direct_industry_intervals r
      ON e.instrument_id = r.instrument_id AND r.valid_from <= e.state_date AND e.state_date < r.valid_to
    GROUP BY e.instrument_id, e.state_date
),
direct_market_sessions AS (
    SELECT DISTINCT event_date AS trade_date
    FROM {db}.dwd_trade_calendar
    WHERE exchange = 'SSE' AND is_open = 1
      AND sys_to = toDateTime64('9999-12-31 00:00:00', 3)
),
direct_st_sessions AS (
    SELECT trade_date,
           lagInFrame(trade_date, 59, toDate32('1970-01-01')) OVER (
               ORDER BY trade_date ROWS BETWEEN 59 PRECEDING AND CURRENT ROW
           ) AS window_start
    FROM direct_market_sessions
    WHERE trade_date <= (SELECT last_day FROM direct_bounds)
),
direct_st_start AS (
    SELECT minIf(window_start, trade_date >= (SELECT first_day FROM direct_bounds)) AS first_window_start
    FROM direct_st_sessions
),
direct_st_daily AS (
    SELECT instrument_id, trade_date, picked.1 AS available_trade_date, 1 AS present,
           picked.2 AS source_batch_id, picked.3 AS source_record_hash
    FROM (
        SELECT instrument_id, trade_date,
               argMax(tuple(available_trade_date, source_batch_id, source_record_hash),
                      tuple(available_trade_date, sys_from, source_record_hash)) AS picked
        FROM {db}.dwd_stock_st
        WHERE type = 'ST' AND sys_to = toDateTime64('9999-12-31 00:00:00', 3)
          AND instrument_id IN (SELECT arrayJoin(instruments) FROM direct_bounds)
          AND trade_date BETWEEN (SELECT first_window_start FROM direct_st_start) AND (SELECT last_day FROM direct_bounds)
          AND available_trade_date <= trade_date
        GROUP BY instrument_id, trade_date
    )
),
direct_st_history AS (
    SELECT instrument_id, trade_date, source_batch_id, source_record_hash
    FROM direct_st_daily
),
direct_st_covered_dates AS (
    -- stock_st collects the complete list per date. An absent response cannot
    -- establish a negative.
    SELECT DISTINCT trade_date, 1 AS covered
    FROM {db}.dwd_stock_st AS whole_market
    WHERE type = 'ST' AND sys_to = toDateTime64('9999-12-31 00:00:00', 3)
      AND trade_date BETWEEN (SELECT first_window_start FROM direct_st_start) AND (SELECT last_day FROM direct_bounds)
      AND available_trade_date <= trade_date
),
direct_st_calendar AS (
    SELECT s.trade_date AS trade_date, s.window_start AS window_start, d.covered AS day_covered,
           countIf(d.covered = 1) OVER (
               ORDER BY s.trade_date ROWS BETWEEN 59 PRECEDING AND CURRENT ROW
           ) = 60 AS complete_window
    FROM direct_st_sessions s LEFT JOIN direct_st_covered_dates d ON s.trade_date = d.trade_date
    WHERE s.trade_date >= (SELECT first_window_start FROM direct_st_start)
),
direct_year_end_sessions AS (
    SELECT toYear(trade_date) AS fiscal_year, max(trade_date) AS last_session
    FROM direct_market_sessions
    WHERE fiscal_year BETWEEN toYear(addDays((SELECT first_cutoff FROM direct_bounds), 1)) - 4
                          AND toYear(addDays((SELECT last_cutoff FROM direct_bounds), 1)) - 1
    GROUP BY fiscal_year
),
direct_float_states AS (
    SELECT instrument_id, toYear(event_date) AS fiscal_year, available_trade_date,
           picked.1 * 10000 AS value, picked.2 AS source_batch_id, picked.3 AS source_record_hash
    FROM (
        SELECT instrument_id, event_date, available_trade_date,
               argMax(tuple(float_share, source_batch_id, source_record_hash),
                      tuple(sys_from, source_record_hash)) AS picked
        FROM {db}.dwd_stock_eod_quote_metrics
        WHERE event_date IN (SELECT last_session FROM direct_year_end_sessions)
          AND instrument_id IN (SELECT arrayJoin(instruments) FROM direct_bounds)
          AND available_trade_date <= (SELECT last_cutoff FROM direct_bounds)
        GROUP BY instrument_id, event_date, available_trade_date
    )
),
direct_dividend_versions AS (
    SELECT instrument_id, end_date, ex_date, available_trade_date,
           picked.1 AS div_proc, picked.2 AS imp_ann_date, picked.3 AS amount,
           picked.4 AS source_batch_id, picked.5 AS source_record_hash
    FROM (
        SELECT instrument_id, end_date, ex_date, available_trade_date,
               argMax(tuple(div_proc, imp_ann_date, cash_div_tax, source_batch_id, source_record_hash),
                      tuple(sys_from, source_record_hash)) AS picked
        FROM {db}.dwd_stock_dividend
        WHERE ex_date > subtractMonths((SELECT first_cutoff FROM direct_bounds), 12)
          AND instrument_id IN (SELECT arrayJoin(instruments) FROM direct_bounds)
          AND ex_date <= (SELECT last_cutoff FROM direct_bounds)
          AND available_trade_date <= (SELECT last_cutoff FROM direct_bounds)
        GROUP BY instrument_id, end_date, ex_date, available_trade_date
    )
),
direct_dividend_intervals AS (
    SELECT instrument_id, source_batch_id, source_record_hash, amount,
           greatest(available_trade_date, ex_date, addDays(imp_ann_date, 1)) AS starts,
           least(next_version, addDays(addMonths(ex_date, 12),
                 toUInt8(subtractMonths(addMonths(ex_date, 12), 12) < ex_date))) AS stops
    FROM (
        SELECT instrument_id, end_date, ex_date, available_trade_date, div_proc, imp_ann_date, amount,
               source_batch_id, source_record_hash,
               leadInFrame(available_trade_date, 1, toDate32('2299-12-31')) OVER (
                   PARTITION BY instrument_id, end_date, ex_date ORDER BY available_trade_date
                   ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING
               ) AS next_version
        FROM direct_dividend_versions
    )
    WHERE div_proc = '实施' AND imp_ann_date > toDate32('1970-01-01')
      AND starts < stops AND stops > (SELECT first_cutoff FROM direct_bounds)
),
direct_dividend_changes AS (
    SELECT instrument_id, edge.1 AS available_trade_date, sum(edge.2) AS events_change,
           sumIf(edge.2, amount IS NULL OR NOT isFinite(amount) OR amount < 0) AS unknown_change,
           sumIf(amount * edge.2, isFinite(amount) AND amount >= 0) AS amount_change,
           groupBitXor(cityHash64(source_record_hash)) AS hash_change,
           arrayStringConcat(arraySort(groupUniqArray(source_batch_id)), '|') AS source_batch_id
    FROM direct_dividend_intervals
    ARRAY JOIN [(starts, toInt8(1)), (stops, toInt8(-1))] AS edge
    WHERE edge.1 <= (SELECT last_cutoff FROM direct_bounds)
    GROUP BY instrument_id, available_trade_date
),
direct_dividend_states AS (
    SELECT instrument_id, available_trade_date,
           if(sum(events_change) OVER w > 0 AND sum(unknown_change) OVER w = 0,
              toNullable(sum(amount_change) OVER w), CAST(NULL, 'Nullable(Float64)')) AS value,
           source_batch_id, hex(groupBitXor(hash_change) OVER w) AS source_record_hash
    FROM direct_dividend_changes
    WINDOW w AS (
        PARTITION BY instrument_id ORDER BY available_trade_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    )
),
direct_forecast_reports AS (
    SELECT instrument_id, org_name, forecast_year, visible_date,
           argMax(tuple(np, report_date, source_batch_id, source_record_hash),
                  tuple(report_date, available_trade_date, create_time, sys_from, source_record_hash)) AS update_value,
           max(tuple(report_date, available_trade_date, create_time, sys_from, source_record_hash)) AS update_order
    FROM (
        SELECT instrument_id, org_name, toYear(forecast_period_end) AS forecast_year, report_date,
               available_trade_date, greatest(available_trade_date, report_date) AS visible_date,
               create_time, sys_from, source_batch_id, source_record_hash, np
        FROM {db}.dwd_stock_research_report
        WHERE org_name IS NOT NULL AND trimBoth(org_name) != ''
          AND instrument_id IN (SELECT arrayJoin(instruments) FROM direct_bounds)
          AND toMonth(forecast_period_end) = 12 AND toDayOfMonth(forecast_period_end) = 31
          AND forecast_year BETWEEN toYear((SELECT first_cutoff FROM direct_bounds))
                                AND toYear((SELECT last_cutoff FROM direct_bounds))
          AND report_date > subtractDays(subtractMonths((SELECT first_cutoff FROM direct_bounds), 3), 180)
          AND visible_date <= subtractMonths((SELECT last_cutoff FROM direct_bounds), 3)
    )
    GROUP BY instrument_id, org_name, forecast_year, visible_date
),
direct_forecast_updates AS (
    SELECT instrument_id, org_name, forecast_year, visible_date,
           argMax(update_value, update_order) OVER (
               PARTITION BY instrument_id, org_name, forecast_year ORDER BY visible_date
               ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
           ) AS picked,
           leadInFrame(visible_date, 1, toDate32('2299-12-31')) OVER (
               PARTITION BY instrument_id, org_name, forecast_year ORDER BY visible_date
               ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING
           ) AS next_date
    FROM direct_forecast_reports
),
direct_forecast_changes AS (
    SELECT instrument_id, forecast_year, edge.1 AS available_trade_date,
           sum(edge.2) AS org_change, sum(picked.1 * edge.2) AS np_change,
           groupBitXor(cityHash64(picked.4)) AS hash_change,
           arrayStringConcat(arraySort(groupUniqArray(picked.3)), '|') AS source_batch_id
    FROM (
        SELECT instrument_id, forecast_year, visible_date, picked,
               least(next_date, addDays(picked.2, 180)) AS stops
        FROM direct_forecast_updates
        WHERE stops > visible_date AND picked.1 IS NOT NULL AND isFinite(picked.1)
    )
    ARRAY JOIN [(visible_date, toInt8(1)), (stops, toInt8(-1))] AS edge
    WHERE edge.1 <= subtractMonths((SELECT last_cutoff FROM direct_bounds), 3)
    GROUP BY instrument_id, forecast_year, available_trade_date
),
direct_forecast_states AS (
    SELECT instrument_id, forecast_year, available_trade_date,
           if(sum(org_change) OVER w >= 3, toNullable(sum(np_change) OVER w * 10000 / (sum(org_change) OVER w)),
              CAST(NULL, 'Nullable(Float64)')) AS value,
           source_batch_id, hex(groupBitXor(hash_change) OVER w) AS source_record_hash
    FROM direct_forecast_changes
    WINDOW w AS (
        PARTITION BY instrument_id, forecast_year ORDER BY available_trade_date
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    )
)
