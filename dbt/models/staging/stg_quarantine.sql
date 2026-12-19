-- One row per broken record and failed rule, for data quality reporting.

select
    q.platform,
    q.campaign_id,
    q.report_date,
    e.name as rule_name,
    e.message as rule_message
from {{ source('silver', 'campaign_performance_quarantine') }} as q
lateral view explode(q._errors) as e
