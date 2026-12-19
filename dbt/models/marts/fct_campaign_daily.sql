-- Fact: daily performance per campaign. Only additive numbers live here
-- (impressions, clicks, cost); ratios like CTR and CPC are calculated later
-- from the sums, never stored per row and averaged.

select
    md5(concat_ws('|', platform, campaign_id)) as campaign_key,
    report_date as date_day,
    platform,
    impressions,
    clicks,
    cost_eur,
    utm_source,
    utm_medium,
    has_quality_warning
from {{ ref('stg_campaign_performance') }}
