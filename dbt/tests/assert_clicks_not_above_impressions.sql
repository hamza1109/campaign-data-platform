-- Business rule: a campaign can never get more clicks than impressions.
-- DQX already quarantines these rows; this test proves none reached gold.
-- A dbt test passes when this query returns 0 rows.

select *
from {{ ref('fct_campaign_daily') }}
where clicks > impressions
