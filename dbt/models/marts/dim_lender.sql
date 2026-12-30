-- One row per lender (respondent id + supervising agency).
select
    lender_key,
    respondent_id,
    agency_code,
    agency_name,
    count(*) as applications
from {{ ref('stg_applications') }}
group by lender_key, respondent_id, agency_code, agency_name
