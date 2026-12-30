-- Lender scorecard. Rates on fewer than var('min_cell_size') records are suppressed (null).
with agg as (
    select
        lender_key,
        count(*)                              as applications,
        sum(decision_flag)                    as decisions,
        sum(denied_flag)                      as denials,
        sum(originated_flag)                  as originations,
        sum(sold_flag)                        as originations_sold,
        sum(quality_flag)                     as flagged_rows,
        sum(loan_amount_usd)                  as loan_amount_usd
    from {{ ref('fct_applications') }}
    group by lender_key
)
select
    a.*,
    l.agency_name,
    case when a.decisions >= {{ var('min_cell_size') }}
         then round(100.0 * a.denials / a.decisions, 2) end                  as denial_rate_pct,
    case when a.originations >= {{ var('min_cell_size') }}
         then round(100.0 * a.originations_sold / a.originations, 2) end     as share_sold_pct,
    round(100.0 * a.flagged_rows / a.applications, 2)                         as flagged_pct
from agg a
join {{ ref('dim_lender') }} l using (lender_key)
