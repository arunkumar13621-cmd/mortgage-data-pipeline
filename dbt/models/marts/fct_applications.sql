-- Fact table: one row per application, keyed to the lender and geography dimensions.
select
    application_key,
    lender_key,
    tract_geoid,
    action_taken,
    loan_type,
    loan_purpose,
    lien_status,
    property_type,
    owner_occupancy,
    purchaser_type,
    loan_amount_usd,
    applicant_income_usd,
    rate_spread,
    hoepa_status,
    race_ethnicity_group,
    case when is_decision then 1 else 0 end   as decision_flag,
    case when is_denied then 1 else 0 end     as denied_flag,
    case when is_originated then 1 else 0 end as originated_flag,
    case when is_sold then 1 else 0 end       as sold_flag,
    case when dq_status = 'flagged' then 1 else 0 end as quality_flag
from {{ ref('stg_applications') }}
