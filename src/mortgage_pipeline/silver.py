"""Step 5: build the typed, standardized silver table and the quarantine table.

Rows that fail an error-level edit go to quarantine with the reasons attached.
Nothing is deleted: bronze row count = silver rows + quarantined rows.
"""
from __future__ import annotations

import pyarrow as pa

from .common import RunContext, connect, write_delta

SILVER_SQL = """
with fails as (
    select _row_id,
           list(distinct rule_id order by rule_id) filter (where severity = 'error')   as error_rules,
           list(distinct rule_id order by rule_id) filter (where severity = 'quality') as quality_rules
    from failures group by _row_id
),
typed as (
    select
        b._row_id                                               as application_key,
        b._source_sha256                                        as source_sha256,
        cast(b.as_of_year as smallint)                          as as_of_year,
        b.respondent_id,
        cast(b.agency_code as utinyint)                         as agency_code,
        b.agency_name,
        b.respondent_id || '-' || b.agency_code                 as lender_key,
        try_cast(b.loan_type as utinyint)                       as loan_type,
        try_cast(b.property_type as utinyint)                   as property_type,
        try_cast(b.loan_purpose as utinyint)                    as loan_purpose,
        try_cast(b.owner_occupancy as utinyint)                 as owner_occupancy,
        cast(num(b.loan_amount_000s) as integer)                as loan_amount_000s,
        cast(num(b.loan_amount_000s) * 1000 as bigint)          as loan_amount_usd,
        try_cast(b.preapproval as utinyint)                     as preapproval,
        try_cast(b.action_taken as utinyint)                    as action_taken,
        nullif(trim(b.msamd), '')                               as msamd,
        nullif(trim(b.msamd_name), '')                          as msamd_name,
        b.state_code,
        nullif(trim(b.county_name), '')                         as county_name,
        case when not blank(b.county_code)
             then b.state_code || lpad(trim(b.county_code), 3, '0') end                       as county_fips,
        nullif(trim(b.census_tract_number), '')                 as census_tract_number,
        case when not blank(b.census_tract_number) and not blank(b.county_code)
             then b.state_code || lpad(trim(b.county_code), 3, '0')
                  || replace(trim(b.census_tract_number), '.', '') end                        as tract_geoid,
        try_cast(b.applicant_ethnicity as utinyint)             as applicant_ethnicity,
        try_cast(b.co_applicant_ethnicity as utinyint)          as co_applicant_ethnicity,
        try_cast(b.applicant_race_1 as utinyint)                as applicant_race_1,
        try_cast(nullif(trim(b.applicant_race_2), '') as utinyint) as applicant_race_2,
        try_cast(nullif(trim(b.applicant_race_3), '') as utinyint) as applicant_race_3,
        try_cast(nullif(trim(b.applicant_race_4), '') as utinyint) as applicant_race_4,
        try_cast(nullif(trim(b.applicant_race_5), '') as utinyint) as applicant_race_5,
        try_cast(b.co_applicant_race_1 as utinyint)             as co_applicant_race_1,
        try_cast(b.applicant_sex as utinyint)                   as applicant_sex,
        try_cast(b.co_applicant_sex as utinyint)                as co_applicant_sex,
        cast(num(b.applicant_income_000s) as integer)           as applicant_income_000s,
        cast(num(b.applicant_income_000s) * 1000 as bigint)     as applicant_income_usd,
        try_cast(b.purchaser_type as utinyint)                  as purchaser_type,
        try_cast(nullif(trim(b.denial_reason_1), '') as utinyint) as denial_reason_1,
        try_cast(nullif(trim(b.denial_reason_2), '') as utinyint) as denial_reason_2,
        try_cast(nullif(trim(b.denial_reason_3), '') as utinyint) as denial_reason_3,
        cast(num(b.rate_spread) as decimal(5, 2))               as rate_spread,
        try_cast(b.hoepa_status as utinyint)                    as hoepa_status,
        try_cast(b.lien_status as utinyint)                     as lien_status,
        cast(num(b.population) as integer)                      as tract_population,
        num(b.minority_population)                              as tract_minority_pct,
        cast(num(b.hud_median_family_income) as integer)        as area_median_family_income,
        num(b.tract_to_msamd_income)                            as tract_to_area_income_pct,
        cast(num(b.number_of_owner_occupied_units) as integer)  as tract_owner_occupied_units,
        cast(num(b.number_of_1_to_4_family_units) as integer)   as tract_1_to_4_family_units,
        f.error_rules,
        f.quality_rules
    from bronze b left join fails f using (_row_id)
)
select *,
    action_taken between 1 and 5                         as is_application,
    action_taken in (1, 2, 3)                            as is_decision,
    action_taken = 3                                     as is_denied,
    action_taken = 1                                     as is_originated,
    action_taken = 6                                     as is_purchased,
    purchaser_type between 1 and 9                       as is_sold,
    applicant_sex <> 4                                   as is_natural_person,
    co_applicant_ethnicity <> 5                          as has_co_applicant,
    case when applicant_income_000s > 0
         then round(loan_amount_000s / applicant_income_000s, 3) end as loan_to_income,
    -- Simplified FFIEC-style grouping (see docs/data_dictionary.md for the exact rule)
    case
        when applicant_race_1 = 7 or applicant_ethnicity = 4             then 'Not applicable'
        when applicant_ethnicity = 1                                      then 'Hispanic (any race)'
        when applicant_ethnicity = 3 or applicant_race_1 = 6              then 'Not provided'
        when applicant_race_2 is not null                                 then 'Other or multiple races'
        when applicant_race_1 = 5                                         then 'Non-Hispanic White'
        when applicant_race_1 = 3                                         then 'Non-Hispanic Black'
        when applicant_race_1 = 2                                         then 'Non-Hispanic Asian'
        else 'Other or multiple races'
    end                                                   as race_ethnicity_group,
    case when error_rules is not null then 'quarantined'
         when quality_rules is not null then 'flagged'
         else 'pass' end                                  as dq_status
from typed
"""


def build_silver(ctx: RunContext, bronze: pa.Table) -> dict:
    con = connect()
    con.register("bronze", bronze)
    con.register("failures", ctx.state["_failures"])
    con.execute(f"create temp table silver_all as {SILVER_SQL}")
    silver = con.execute("select * exclude (error_rules) from silver_all where dq_status <> 'quarantined' "
                         "order by application_key").to_arrow_table()
    quarantine = con.execute("""
        select b.*, s.error_rules as failed_error_rules, s.quality_rules as failed_quality_rules
        from silver_all s join bronze b on b._row_id = s.application_key
        where s.dq_status = 'quarantined' order by b._row_id""").to_arrow_table()
    status = dict(con.execute("select dq_status, count(*) from silver_all group by 1").fetchall())

    v_s = write_delta(ctx.lake("silver", "hmda_lar"), silver, run_id=ctx.run_id,
                      description="Typed, standardized filing rows that passed error-level edits")
    v_q = write_delta(ctx.lake("quarantine", "hmda_lar"), quarantine, run_id=ctx.run_id,
                      description="Rows held back by error-level edits, with reasons")
    result = {"silver_rows": silver.num_rows, "quarantine_rows": quarantine.num_rows,
              "pass_rows": status.get("pass", 0), "flagged_rows": status.get("flagged", 0),
              "delta_versions": {"silver": v_s, "quarantine": v_q}}
    ctx.state["silver"] = result
    ctx.state["_silver"] = silver
    ctx.state["_quarantine"] = quarantine
    ctx.log("silver_written", **{k: v for k, v in result.items() if k != "delta_versions"})
    return result


def monitor_thresholds(ctx: RunContext) -> dict:
    """Circuit breaker: stop before publishing if error-level failures exceed the limit."""
    total = ctx.state["silver"]["silver_rows"] + ctx.state["silver"]["quarantine_rows"]
    error_rate = ctx.state["silver"]["quarantine_rows"] / total if total else 0.0
    flag_rate = ctx.state["silver"]["flagged_rows"] / total if total else 0.0
    limits = ctx.cfg["monitoring"]
    result = {"error_rate": round(error_rate, 6), "quality_flag_rate": round(flag_rate, 6),
              "max_error_rate": limits["max_error_rate"], "max_quality_flag_rate": limits["max_quality_flag_rate"],
              "error_threshold_ok": error_rate <= limits["max_error_rate"],
              "quality_threshold_ok": flag_rate <= limits["max_quality_flag_rate"]}
    ctx.state["monitoring"] = result
    if not result["quality_threshold_ok"]:
        ctx.log("quality_flag_rate_high", level="WARN", **result)
    if not result["error_threshold_ok"]:
        ctx.log("error_rate_breached", level="ERROR", **result)
        raise RuntimeError(f"error rate {error_rate:.2%} exceeds limit {limits['max_error_rate']:.2%}; gold not published")
    ctx.log("thresholds_ok", **result)
    return result
