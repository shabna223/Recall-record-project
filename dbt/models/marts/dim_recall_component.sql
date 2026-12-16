{{ config(materialized='table') }}

select
    md5(component_name) as component_key,
    component_name
from {{ ref('stg_silver_recalls') }}
where component_name is not null
group by component_name
