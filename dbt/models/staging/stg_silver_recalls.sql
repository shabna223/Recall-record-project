{{ config(materialized='view') }}

with source_rows as (
    select *
    from {{ source('recall', 'silver_recall_records') }}
),

cleaned as (
    select
        cast(NHTSACampaignNumber as varchar) as campaign_number,
        cast(
            coalesce(
                nullif(trim(ManufacturerCanonical), ''),
                nullif(lower(trim(Manufacturer)), ''),
                nullif(lower(trim(Make)), '')
            ) as varchar
        ) as manufacturer_name,
        cast(
            coalesce(
                nullif(trim(ManufacturerSource), ''),
                nullif(lower(trim(Manufacturer)), '')
            ) as varchar
        ) as manufacturer_source,
        cast(nullif(lower(trim(Make)), '') as varchar) as make,
        cast(nullif(lower(trim(Model)), '') as varchar) as model,
        cast(ModelYear as integer) as model_year,
        cast(nullif(lower(trim(Component)), '') as varchar) as component_name,
        cast(ReportReceivedDate as date) as recall_date,
        cast(NHTSAActionNumber as varchar) as action_number,
        cast(Summary as varchar) as summary,
        cast(Consequence as varchar) as consequence,
        cast(Remedy as varchar) as remedy,
        cast(Notes as varchar) as notes,
        cast(parkIt as boolean) as park_it,
        cast(parkOutSide as boolean) as park_outside,
        cast(overTheAirUpdate as boolean) as over_the_air_update,
        cast(record_fingerprint as varchar) as record_fingerprint,
        cast(change_status as varchar) as change_status,
        cast(_source_object as varchar) as source_object,
        cast(silver_processed_at as varchar) as silver_processed_at
    from source_rows
)

select
    *,
    md5(concat_ws(
        '||',
        manufacturer_name,
        campaign_number,
        make,
        model,
        cast(model_year as varchar),
        component_name
    )) as recall_key
from cleaned
