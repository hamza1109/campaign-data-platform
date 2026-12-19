# One KPI, two places: Power BI DAX vs Databricks SQL

**KPI: Cost per click (CPC)** = total cost / total clicks

## In Power BI (DAX measure)

```dax
CPC = DIVIDE ( SUM ( fct_campaign_daily[cost_eur] ), SUM ( fct_campaign_daily[clicks] ) )
```

- Calculated **inside Power BI**, at the moment someone looks at the report
- Reacts to filters automatically: pick "France" in a slicer and it recalculates for France
- Lives in **one .pbix file**. Other reports, notebooks or AI tools (like Genie) can't see it

## In Databricks (SQL, dbt model `kpi_campaign_monthly`)

```sql
round(try_divide(sum(cost_eur), sum(clicks)), 2) as cpc_eur
```

- Calculated **in the data platform**, once, when the pipeline runs
- **Defined once, used everywhere**: Power BI, notebooks and Genie all read the same number
- Version-controlled in Git and tested with dbt

## The trap in both: average of ratios

| Day | Clicks | Cost | CPC that day |
|---|---|---|---|
| Mon | 1,000 | 500 € | 0.50 € |
| Tue | 10 | 50 € | 5.00 € |

- **Correct** (ratio of sums): 550 € / 1,010 clicks = **0.54 €**
- **Wrong** (average of daily CPC): (0.50 + 5.00) / 2 = **2.75 €**

That's why the fact table stores only additive numbers (clicks, cost) and ratios are computed from the sums.

## When to use which

| | DAX | Databricks SQL |
|---|---|---|
| Logic shared by many reports / AI | | ✅ |
| Must react to any filter combination | ✅ | (needs pre-aggregation or a metric view) |
| Version control and tests | (harder) | ✅ |

**Rule of thumb:** business definitions live in the data platform; DAX handles only presentation-specific calculations. If the same KPI exists in both places, the numbers will eventually drift apart.
