{{ config(materialized='table') }}

select
    recall_date as date_key,
    extract(year from recall_date)::integer as year,
    extract(month from recall_date)::integer as month,
    extract(quarter from recall_date)::integer as quarter,
    strftime(recall_date, '%Y-%m') as year_month
from {{ ref('stg_silver_recalls') }}
where recall_date is not null
group by recall_date
