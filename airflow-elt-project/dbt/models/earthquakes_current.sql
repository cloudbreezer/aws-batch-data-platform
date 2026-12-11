{{ config(
    materialized="table",
    tags=["pipeline:usgs_earthquake_pipeline"]
) }}

with ranked_events as (
    select
        event_id,
        magnitude,
        place,
        event_time,
        updated_at,
        longitude,
        latitude,
        depth_km,
        ingestion_date,
        row_number() over (
            partition by event_id
            order by updated_at desc, ingestion_date desc
        ) as row_num
    from {{ source("usgs", "earthquake_events") }}
)

select
    event_id,
    magnitude,
    place,
    event_time,
    updated_at,
    longitude,
    latitude,
    depth_km,
    ingestion_date
from ranked_events
where row_num = 1
