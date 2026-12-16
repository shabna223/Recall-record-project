{{ config(materialized='table') }}

select
    md5(concat_ws('||', make, model, cast(model_year as varchar))) as vehicle_key,
    make,
    model,
    model_year
from {{ ref('stg_silver_recalls') }}
where make is not null
  and model is not null
  and model_year is not null
group by make, model, model_year
