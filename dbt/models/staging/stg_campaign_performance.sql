-- Staging: one clean row per platform, campaign and day.
-- Splits the campaign naming convention COUNTRY_PRODUCT_CHANNEL_OBJECTIVE_YYYYMM
-- into separate columns. Names that break the convention get NULLs.

with source as (

    select * from {{ source('silver', 'campaign_performance') }}

),

parsed as (

    select
        platform,
        campaign_id,
        campaign_name,
        report_date,
        impressions,
        clicks,
        cost_eur,
        landing_url,
        utm_source,
        utm_medium,
        utm_campaign,
        utm_content,
        campaign_name rlike '^[A-Z]{2}_[A-Za-z]+_[A-Za-z]+_[A-Za-z]+_[0-9]{6}$' as follows_naming_convention,
        _warnings is not null as has_quality_warning,
        _ingested_at
    from source

)

select
    *,
    case when follows_naming_convention then split_part(campaign_name, '_', 1) end as country,
    case when follows_naming_convention then split_part(campaign_name, '_', 2) end as product,
    case when follows_naming_convention then split_part(campaign_name, '_', 3) end as channel,
    case when follows_naming_convention then split_part(campaign_name, '_', 4) end as objective
from parsed
