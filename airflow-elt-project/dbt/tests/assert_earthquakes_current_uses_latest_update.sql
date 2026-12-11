{{ config(tags=["pipeline:usgs_earthquake_pipeline"]) }}

with latest_source_updates as (
    select
        event_id,
        max(updated_at) as latest_updated_at
    from {{ source("usgs", "earthquake_events") }}
    group by event_id
)

select
    coalesce(model.event_id, latest.event_id) as event_id
from latest_source_updates as latest
full outer join {{ ref("earthquakes_current") }} as model
    on model.event_id = latest.event_id
where
    model.event_id is null
    or latest.event_id is null
    or model.updated_at <> latest.latest_updated_at
