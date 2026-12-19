-- KPI table: monthly performance per campaign, ready for dashboards and Genie.
--
-- CTR and CPC are ratios, so they are calculated from SUMS:
--   correct:  sum(clicks) / sum(impressions)
--   wrong:    avg(clicks / impressions)  -> gives small days the same weight as big days
-- See docs/kpi_dax_vs_databricks.md for the same KPI in Power BI DAX.

select
    d.year_month,
    c.platform,
    c.campaign_name,
    c.country,
    c.product,
    c.channel,
    sum(f.impressions) as impressions,
    sum(f.clicks) as clicks,
    round(sum(f.cost_eur), 2) as cost_eur,
    round(try_divide(sum(f.clicks), sum(f.impressions)), 4) as ctr,
    round(try_divide(sum(f.cost_eur), sum(f.clicks)), 2) as cpc_eur
from {{ ref('fct_campaign_daily') }} as f
join {{ ref('dim_campaign') }} as c on f.campaign_key = c.campaign_key
join {{ ref('dim_date') }} as d on f.date_day = d.date_day
group by all
