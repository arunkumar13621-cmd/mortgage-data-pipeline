-- Gold layer: a small star schema plus reporting marts, built from silver.
-- {min_cell} is the privacy threshold from config: smaller cells are suppressed (NULL).

-- name: dim_lender
select lender_key,
       respondent_id,
       agency_code,
       any_value(agency_name) as agency_name,
       count(*)               as records
from silver
group by 1, 2, 3
order by records desc;

-- name: dim_geography
select distinct on (tract_geoid)
       tract_geoid, county_fips, county_name, msamd, msamd_name, census_tract_number,
       tract_population, tract_minority_pct, area_median_family_income, tract_to_area_income_pct,
       tract_owner_occupied_units, tract_1_to_4_family_units
from silver
where tract_geoid is not null
order by tract_geoid;

-- name: fact_lar
select application_key, lender_key, county_fips, tract_geoid, as_of_year,
       loan_type, property_type, loan_purpose, owner_occupancy, preapproval, action_taken,
       purchaser_type, lien_status, hoepa_status,
       loan_amount_000s, applicant_income_000s, rate_spread, loan_to_income,
       race_ethnicity_group, applicant_sex, has_co_applicant, is_natural_person,
       is_application, is_decision, is_denied, is_originated, is_purchased, is_sold,
       denial_reason_1, denial_reason_2, denial_reason_3,
       dq_status, quality_rules
from silver;

-- name: mart_market_summary
select loan_purpose, loan_type,
       count(*)                                         as records,
       count(*) filter (where is_application)           as applications,
       count(*) filter (where is_originated)            as originations,
       count(*) filter (where is_decision)              as decisions,
       count(*) filter (where is_denied)                as denials,
       case when count(*) filter (where is_decision) >= {min_cell}
            then round(100.0 * count(*) filter (where is_denied)
                       / count(*) filter (where is_decision), 2) end as denial_rate_pct,
       count(*) filter (where is_purchased)             as purchased_loans,
       sum(loan_amount_000s) filter (where is_originated) as originated_amount_000s
from silver
group by 1, 2
order by 1, 2;

-- name: mart_lender_summary
with s as (
    select lender_key,
           count(*)                                           as records,
           count(*) filter (where is_application)             as applications,
           count(*) filter (where is_originated)              as originations,
           count(*) filter (where is_decision)                as decisions,
           count(*) filter (where is_denied)                  as denials,
           count(*) filter (where is_originated and is_sold)  as originations_sold,
           count(*) filter (where dq_status = 'flagged')      as flagged_rows
    from silver
    group by 1
)
select s.*, d.respondent_id, d.agency_code, d.agency_name,
       case when s.decisions >= {min_cell} then round(100.0 * s.denials / s.decisions, 2) end                as denial_rate_pct,
       case when s.originations >= {min_cell} then round(100.0 * s.originations_sold / s.originations, 2) end as share_sold_pct,
       round(100.0 * s.flagged_rows / s.records, 2)                                                           as flagged_pct
from s join dim_lender d using (lender_key)
order by s.records desc;

-- name: mart_county_summary
select county_fips,
       any_value(county_name)                              as county_name,
       count(*) filter (where is_application)              as applications,
       count(*) filter (where is_originated)               as originations,
       case when count(*) filter (where is_decision) >= {min_cell}
            then round(100.0 * count(*) filter (where is_denied)
                       / count(*) filter (where is_decision), 2) end as denial_rate_pct,
       median(loan_amount_000s) filter (where is_originated)       as median_originated_amount_000s,
       median(applicant_income_000s) filter (where is_originated)  as median_income_000s
from silver
where county_fips is not null
group by 1
order by applications desc;

-- name: mart_denial_by_group
-- Standard screening sample: conventional, home purchase, first lien, owner-occupied,
-- one-to-four family, applications that reached a credit decision (action 1, 2 or 3).
select race_ethnicity_group,
       count(*)                                  as decisions,
       count(*) filter (where is_denied)         as denials,
       case when count(*) >= {min_cell}
            then round(100.0 * count(*) filter (where is_denied) / count(*), 2) end as denial_rate_pct
from silver
where loan_type = 1 and loan_purpose = 1 and lien_status = 1 and owner_occupancy = 1
  and property_type = 1 and is_decision
group by 1
order by decisions desc;

-- name: mart_dq_followup
-- Which filers need a follow-up, and for which checks: rows held in quarantine (error)
-- and rows published with a flag (quality). agency_name is the filer's supervising agency.
with flagged as (
    select lender_key, unnest(quality_rules) as rule_id, 'quality' as severity
    from silver where quality_rules is not null
), held as (
    select respondent_id || '-' || agency_code as lender_key, unnest(failed_error_rules) as rule_id, 'error' as severity
    from quarantine
), names as (
    select lender_key, any_value(agency_name) as agency_name from silver group by 1
    union all
    select respondent_id || '-' || agency_code, any_value(agency_name) from quarantine group by 1
)
select f.lender_key, any_value(n.agency_name) as agency_name, f.severity, f.rule_id, count(*) as rows_affected
from (select * from flagged union all select * from held) f
left join names n using (lender_key)
group by f.lender_key, f.severity, f.rule_id
order by case f.severity when 'error' then 0 else 1 end, rows_affected desc;
