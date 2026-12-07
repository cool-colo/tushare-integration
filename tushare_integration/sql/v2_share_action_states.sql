v2_share_action_coverage AS (
    SELECT instrument_id, baseline, covered_through, evidence
    FROM values('instrument_id String, baseline Date32, covered_through Date32, evidence String',
        {coverage_rows})
),
v2_share_action_source AS (
    SELECT src.instrument_id AS instrument_id, src.end_date AS plan_period, src.ann_date AS plan_ann_date,
           ifNull(nullIf(src.available_trade_date, toDate32('1970-01-01')), c.baseline) AS version_date,
           src.ex_date AS ex_date, src.stk_div AS stk_div, src.imp_ann_date AS implementation_date,
           src.source_batch_id AS source_batch_id,
           src.source_record_hash AS source_record_hash,
           ifNull(src.ann_date > toDate32('1970-01-01') AND src.end_date > toDate32('1970-01-01')
               AND src.imp_ann_date >= src.ann_date AND src.available_trade_date >= src.imp_ann_date
               AND src.ex_date >= src.ann_date, 0) AS valid_dates
    FROM (
        SELECT instrument_id, end_date, ann_date, imp_ann_date, ex_date, available_trade_date, stk_div,
               source_batch_id, source_record_hash
        FROM {db}.dwd_stock_dividend
        WHERE div_proc = '实施'
          AND instrument_id IN (SELECT instrument_id FROM v2_share_action_coverage)
          AND (available_trade_date <= (SELECT last_cutoff FROM direct_bounds) OR available_trade_date IS NULL)
    ) src INNER JOIN v2_share_action_coverage c ON c.instrument_id = src.instrument_id
    WHERE version_date <= c.covered_through
),
v2_share_action_reported_versions AS (
    SELECT instrument_id, plan_period, plan_ann_date, version_date,
           groupUniqArray(tuple(ex_date, stk_div, valid_dates, implementation_date)) AS terms,
           arraySort(groupUniqArray(source_batch_id)) AS batches,
           arraySort(groupUniqArray(source_record_hash)) AS hashes,
           min(version_date) OVER (PARTITION BY instrument_id, plan_period, plan_ann_date) AS first_version
    FROM v2_share_action_source
    GROUP BY instrument_id, plan_period, plan_ann_date, version_date
),
v2_share_action_announcement_aliases AS (
    -- The same plan may be filed under both its board and shareholder meeting dates.
    -- Link aliases only when both first become visible together with identical implementation terms.
    SELECT instrument_id, plan_period, plan_ann_date, version_date, terms, batches, hashes,
           minIf(first_announcement, version_date = first_version)
               OVER (PARTITION BY instrument_id, plan_period, plan_ann_date) AS canonical_announcement
    FROM (
        SELECT instrument_id, plan_period, plan_ann_date, version_date, terms, batches, hashes, first_version,
               if(version_date = first_version AND length(terms) = 1 AND terms[1].3 AND terms[1].2 > 0,
                   minIf(plan_ann_date, version_date = first_version AND length(terms) = 1)
                       OVER (PARTITION BY instrument_id, plan_period, version_date, terms[1]),
                   plan_ann_date) AS first_announcement
        FROM v2_share_action_reported_versions
    )
),
v2_share_action_versions AS (
    SELECT instrument_id, plan_period, canonical_announcement AS plan_ann_date, version_date,
           arrayDistinct(arrayFlatten(groupArray(terms))) AS terms,
           arraySort(arrayDistinct(arrayFlatten(groupArray(batches)))) AS batches,
           arraySort(arrayDistinct(arrayFlatten(groupArray(hashes)))) AS hashes
    FROM v2_share_action_announcement_aliases
    GROUP BY instrument_id, plan_period, canonical_announcement, version_date
),
v2_share_action_intervals AS (
    SELECT instrument_id,
           if(zero_terms, version_date, arrayMin(arrayMap(t ->
               if(t.3, greatest(version_date, assumeNotNull(t.1)), version_date), terms))) AS starts,
           leadInFrame(version_date, 1, toDate32('2299-12-31')) OVER (
               PARTITION BY instrument_id, plan_period, plan_ann_date ORDER BY version_date
               ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING
           ) AS stops,
           if(single_term AND term.3, term.1, NULL) AS effective_ex_date,
           multiIf(zero_terms, toNullable(1.0),
                   single_term AND term.3 AND isFinite(term.2) AND term.2 > 0, 1.0 + term.2,
                   CAST(NULL, 'Nullable(Float64)')) AS multiplier,
           batches, hashes,
           max(NOT zero_terms) OVER (
               PARTITION BY instrument_id, plan_period, plan_ann_date ORDER BY version_date
               ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
           ) AS seen_possible_action
    FROM (
        SELECT instrument_id, plan_period, plan_ann_date, version_date, terms,
               length(terms) = 1 AS single_term, terms[1] AS term, batches, hashes,
               arrayAll(t -> ifNull(t.2 = 0, 0), terms) AS zero_terms
        FROM v2_share_action_versions
    )
),
v2_share_action_by_stock AS (
    SELECT r.instrument_id AS instrument_id,
           arraySort(groupArray(tuple(starts, stops, effective_ex_date, multiplier, batches, hashes))) AS events
    FROM v2_share_action_intervals r INNER JOIN v2_share_action_coverage c ON c.instrument_id = r.instrument_id
    WHERE starts < stops AND stops > c.baseline AND starts <= c.covered_through
      AND (effective_ex_date >= c.baseline OR multiplier IS NULL OR multiplier = 1.0)
      AND seen_possible_action
    GROUP BY r.instrument_id
),
v2_share_action_states AS (
    SELECT instrument_id, state_date AS available_trade_date, covered_through,
           if(arrayExists(e -> isNull(e.4), active)
               OR length(arrayDistinct(action_dates)) != length(action_dates)
               OR NOT isFinite(product), CAST(NULL, 'Nullable(Float64)'), toNullable(product)) AS value,
           arrayStringConcat(arraySort(arrayDistinct(arrayFlatten(arrayMap(e -> e.5, active)))), '|') AS source_batch_id,
           hex(MD5(toJSONString(tuple(baseline, covered_through, evidence,
               arraySort(arrayDistinct(arrayFlatten(arrayMap(e -> e.6, active)))))))) AS source_record_hash
    FROM (
        SELECT instrument_id, baseline, covered_through, evidence, state_date, active,
               arrayMap(e -> e.3, arrayFilter(e -> e.4 > 1.0, active)) AS action_dates,
               arrayProduct(arrayPushBack(arrayMap(e -> assumeNotNull(e.4), active), 1.0)) AS product
        FROM (
            SELECT c.instrument_id AS instrument_id, c.baseline AS baseline, c.covered_through AS covered_through,
                   c.evidence AS evidence, state_date,
                   arrayFilter(e -> e.1 <= state_date AND state_date < e.2, r.events) AS active
            FROM v2_share_action_coverage c LEFT JOIN v2_share_action_by_stock r
                ON c.instrument_id = r.instrument_id
            ARRAY JOIN arrayDistinct(arrayConcat([c.baseline],
                arrayFilter(d -> d > c.baseline AND d <= c.covered_through,
                    arrayConcat(arrayMap(e -> e.1, r.events), arrayMap(e -> e.2, r.events))))) AS state_date
        )
    )
)
