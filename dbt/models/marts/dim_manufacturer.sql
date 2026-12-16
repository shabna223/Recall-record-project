{{ config(materialized='table') }}

select
    md5(manufacturer_name) as manufacturer_key,
    manufacturer_name,
    min(manufacturer_source) as manufacturer_source
from {{ ref('stg_silver_recalls') }}
where manufacturer_name is not null
group by manufacturer_name
