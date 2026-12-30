-- Reconciliation: total loan dollars in the lender mart must equal the staged total.
select m.total, s.total
from (select sum(loan_amount_usd) as total from {{ ref('mart_lender_summary') }}) m,
     (select sum(loan_amount_usd) as total from {{ ref('stg_applications') }}) s
where abs(m.total - s.total) > 0.5
