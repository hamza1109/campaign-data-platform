-- Anomaly detection: compare each campaign-day with the same campaign's
-- previous 14 days.
--
-- Method: ratio to the rolling MEDIAN (robust), not a z-score. Ad data is noisy
-- (weekends, random swings), which inflates the standard deviation, so z-scores
-- gave many false alarms when tested (precision 0.12). The median isn't pulled
-- around by outliers.
--
--   spend spike:   cost  > 3x   its usual level
--   traffic drop:  cost or clicks < 0.3x its usual level

with daily as (

    select
        f.campaign_key,
        c.platform,
        c.campaign_id,
        c.campaign_name,
        f.date_day,
        f.clicks,
        f.cost_eur
    from {{ ref('fct_campaign_daily') }} as f
    join {{ ref('dim_campaign') }} as c on f.campaign_key = c.campaign_key

),

history as (

    -- The previous 14 values, sorted, so the middle one is the median.
    select
        *,
        array_sort(collect_list(cost_eur) over last_14_days) as cost_history,
        array_sort(collect_list(clicks) over last_14_days) as clicks_history,
        count(*) over last_14_days as history_days
    from daily
    window last_14_days as (
        partition by campaign_key
        order by date_day
        rows between 14 preceding and 1 preceding  -- previous days only, not today
    )

),

baseline as (

    select
        * except (cost_history, clicks_history),
        {{ array_median('cost_history') }} as cost_median_14d,
        {{ array_median('clicks_history') }} as clicks_median_14d
    from history

),

scored as (

    select
        *,
        try_divide(cost_eur, cost_median_14d) as cost_ratio,
        try_divide(clicks, clicks_median_14d) as clicks_ratio
    from baseline

)

select
    *,
    case
        when history_days < 7 then null  -- not enough history to judge
        when cost_ratio > 3 then 'spend_spike'
        when cost_ratio < 0.3 or clicks_ratio < 0.3 then 'traffic_drop'
    end as anomaly_type,
    history_days >= 7
        and (cost_ratio > 3 or cost_ratio < 0.3 or clicks_ratio < 0.3) as is_anomaly
from scored
