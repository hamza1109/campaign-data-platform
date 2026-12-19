-- How good is the anomaly detection? Compare detected anomalies with the
-- ground truth the data generator recorded.
--
--   precision = of everything we flagged, how much was really an anomaly?
--   recall    = of all real anomalies, how many did we catch?

with detected as (

    select platform, campaign_id, date_day as report_date
    from {{ ref('anomaly_campaign_daily') }}
    where is_anomaly

),

actual as (

    -- Only rows that reached gold can be detected (some are quarantined by DQX).
    select t.platform, t.campaign_id, t.report_date
    from {{ source('bronze', 'anomaly_ground_truth') }} as t
    join {{ ref('anomaly_campaign_daily') }} as a
        on t.platform = a.platform
        and t.campaign_id = a.campaign_id
        and t.report_date = a.date_day
    where a.history_days >= 7

),

compared as (

    select
        d.platform is not null as flagged,
        a.platform is not null as real_anomaly
    from detected as d
    full outer join actual as a
        on d.platform = a.platform
        and d.campaign_id = a.campaign_id
        and d.report_date = a.report_date

)

select
    count_if(flagged and real_anomaly) as true_positives,
    count_if(flagged and not real_anomaly) as false_positives,
    count_if(not flagged and real_anomaly) as false_negatives,
    round(try_divide(count_if(flagged and real_anomaly), count_if(flagged)), 2) as precision,
    round(try_divide(count_if(flagged and real_anomaly), count_if(real_anomaly)), 2) as recall
from compared
