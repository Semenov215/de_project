{{ config(materialized='table', schema='marts') }}

select
    country,
    brewery_type,
    count(brewery_id) as total_breweries,
    current_timestamp as updated_at
from {{ ref('stg_breweries') }}
group by country, brewery_type