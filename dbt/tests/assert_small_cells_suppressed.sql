-- Privacy: no published rate may be based on fewer than var('min_cell_size') records.
select lender_key, decisions, denial_rate_pct, originations, share_sold_pct
from {{ ref('mart_lender_summary') }}
where (decisions < {{ var('min_cell_size') }} and denial_rate_pct is not null)
   or (originations < {{ var('min_cell_size') }} and share_sold_pct is not null)
