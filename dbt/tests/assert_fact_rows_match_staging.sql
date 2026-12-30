-- Reconciliation: the fact table must have exactly one row per staged application.
select count(*) as fact_rows, (select count(*) from {{ ref('stg_applications') }}) as staged_rows
from {{ ref('fct_applications') }}
having count(*) <> (select count(*) from {{ ref('stg_applications') }})
