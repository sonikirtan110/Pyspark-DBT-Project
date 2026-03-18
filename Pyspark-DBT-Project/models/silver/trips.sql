{{ 
    config( 
        materialized = 'incremental',
        unique_key = 'trip_id'
        )
}}
SELECT 
    *
FROM 
    {{ source('source_bronze','trips') }}
{% if is_incremental() %}
WHERE
    last_updated_timestamp >= (SELECT coalesce(MAX(last_updated_timestamp),'1900-01-01') FROM {{this}})
{% endif %}