{{ config(materialized='table') }}

select
    manufacturer_name,
    count(*) as recall_count,
    count(distinct recall_key) as unique_recall_count,
    count(distinct campaign_number) as campaign_count,
    count(distinct model) as vehicle_model_count,
    count(distinct model_year) as model_year_count
from {{ ref('stg_silver_recalls') }}
where manufacturer_name is not null
group by manufacturer_name
