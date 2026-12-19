-- Dimension: one row per calendar day covered by the data.

with bounds as (

    select min(report_date) as start_date, max(report_date) as end_date
    from {{ ref('stg_campaign_performance') }}

),

days as (

    select explode(sequence(start_date, end_date, interval 1 day)) as date_day
    from bounds

)

select
    date_day,
    year(date_day) as year,
    month(date_day) as month,
    date_format(date_day, 'yyyy-MM') as year_month,
    weekofyear(date_day) as iso_week,
    date_format(date_day, 'EEEE') as day_name,
    dayofweek(date_day) in (1, 7) as is_weekend  -- 1 = Sunday, 7 = Saturday
from days
