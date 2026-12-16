{{ config(materialized='table') }}

select
    count(*) as recall_count,
    count(distinct recall_key) as unique_recall_count,
    count(distinct campaign_number) as campaign_count,
    count(distinct manufacturer_name) as manufacturer_count,
    count(distinct model) as vehicle_model_count,
    count(distinct model_year) as model_year_count,
    count(distinct component_name) as component_count
from {{ ref('stg_silver_recalls') }}
