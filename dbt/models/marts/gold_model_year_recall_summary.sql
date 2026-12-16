{{ config(materialized='table') }}

select
    model_year,
    count(*) as recall_count,
    count(distinct recall_key) as unique_recall_count,
    count(distinct campaign_number) as campaign_count,
    count(distinct manufacturer_name) as manufacturer_count,
    count(distinct component_name) as component_count
from {{ ref('stg_silver_recalls') }}
where model_year is not null
group by model_year
