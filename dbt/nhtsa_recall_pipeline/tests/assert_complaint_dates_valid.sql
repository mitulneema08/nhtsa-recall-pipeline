-- stg_complaints dates must be plausible after cleaning: nothing before 1950, and no incident after the
-- complaint was received. Returns the offending rows.
{{ config(tags=['flat_weekly']) }}

select complaint_id, received_date, incident_date, purchase_date, manufacture_date
from {{ ref('stg_complaints') }}
where incident_date > received_date
    or incident_date < date '1950-01-01'
    or purchase_date < date '1950-01-01'
    or manufacture_date < date '1950-01-01'
    or received_date < date '1950-01-01'
