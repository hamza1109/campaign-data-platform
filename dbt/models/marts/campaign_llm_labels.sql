-- AI in the pipeline: an LLM reads campaign names that break the naming
-- convention (e.g. "BondPro PL test campaign") and extracts country, product,
-- channel and objective, so these campaigns still show up correctly in reports.
--
-- Only off-convention names are sent to the model (a handful), and the result is
-- stored as a table, so dashboards never wait for the LLM.

with off_convention as (

    select distinct platform, campaign_id, campaign_name
    from {{ ref('stg_campaign_performance') }}
    where not follows_naming_convention

),

labelled as (

    select
        platform,
        campaign_id,
        campaign_name,
        ai_query(
            'databricks-meta-llama-3-3-70b-instruct',
            concat(
                'Extract fields from a marketing campaign name. ',
                'Allowed values - country: DE, FR, ES, IT, PL, NL; ',
                'product: BondPro, ShinePlus, FreshCare, FixIt; ',
                'channel: Search, Social, Email; ',
                'objective: Awareness, Leads, Traffic, Conversions. ',
                'The ad platform tells you the channel: google_ads = Search, ',
                'meta and linkedin = Social, marketo = Email. ',
                'Use null if a value is not in the name. ',
                'Answer with JSON only, like ',
                '{"country": "DE", "product": "FixIt", "channel": "Search", "objective": null}. ',
                'Platform: ', platform, '. Campaign name: "', campaign_name, '"'
            ),
            modelParameters => named_struct('temperature', 0.0, 'max_tokens', 100)
        ) as llm_reply
    from off_convention

)

select
    platform,
    campaign_id,
    campaign_name,
    upper(parsed.country) as country,
    parsed.product,
    parsed.channel,
    parsed.objective,
    llm_reply
from (
    select
        *,
        from_json(
            regexp_extract(llm_reply, '\\{.*\\}', 0),  -- the JSON part of the reply
            'country STRING, product STRING, channel STRING, objective STRING'
        ) as parsed
    from labelled
)
