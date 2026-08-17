{{ config(materialized='table', schema='staging') }}

select
    id as brewery_id,
    trim(name) as brewery_name,
    lower(trim(brewery_type)) as brewery_type,
    coalesce(nullif(trim(city), ''), 'Unknown') as city,
    coalesce(nullif(trim(state), ''), 'N/A') as state,
    trim(country) as country,
    current_timestamp as processed_at
from {{ source('public', 'raw_breweries') }}