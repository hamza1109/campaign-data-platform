-- Data quality monitoring: how many broken rows per platform, day and rule.
-- This is what campaign managers need to fix their tracking links.

select
    platform,
    report_date,
    rule_name,
    any_value(rule_message) as rule_message,
    count(*) as failed_rows
from {{ ref('stg_quarantine') }}
group by platform, report_date, rule_name
