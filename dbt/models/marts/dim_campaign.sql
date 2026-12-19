-- Dimension: one row per campaign, with its descriptive attributes.

with campaigns as (

    select
        platform,
        campaign_id,
        -- If a campaign was renamed, keep its most recent name.
        max_by(campaign_name, report_date) as campaign_name,
        max_by(country, report_date) as country,
        max_by(product, report_date) as product,
        max_by(channel, report_date) as channel,
        max_by(objective, report_date) as objective,
        max_by(follows_naming_convention, report_date) as follows_naming_convention,
        min(report_date) as first_seen_date,
        max(report_date) as last_seen_date
    from {{ ref('stg_campaign_performance') }}
    group by platform, campaign_id

)

select
    md5(concat_ws('|', platform, campaign_id)) as campaign_key,  -- surrogate key
    *
from campaigns
