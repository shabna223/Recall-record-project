{{ config(materialized='table') }}

with recalls as (
    select *
    from {{ ref('stg_silver_recalls') }}
)

select
    recall_key,
    campaign_number,
    md5(manufacturer_name) as manufacturer_key,
    md5(concat_ws('||', make, model, cast(model_year as varchar))) as vehicle_key,
    md5(component_name) as component_key,
    recall_date as date_key,
    action_number,
    summary,
    consequence,
    remedy,
    park_it,
    park_outside,
    over_the_air_update,
    record_fingerprint,
    change_status,
    source_object,
    silver_processed_at
from recalls
