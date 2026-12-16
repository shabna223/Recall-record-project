{{ config(materialized='table') }}

select
    extract(year from recall_date)::integer as recall_year,
    extract(month from recall_date)::integer as recall_month,
    strftime(recall_date, '%Y-%m') as year_month,
    count(*) as recall_count,
    count(distinct recall_key) as unique_recall_count,
    count(distinct campaign_number) as campaign_count
from {{ ref('stg_silver_recalls') }}
where recall_date is not null
group by recall_year, recall_month, year_month
