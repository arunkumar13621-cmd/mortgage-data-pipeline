-- One row per census tract, keeping the most common county and metro area reported for it.
select tract_geoid, county_fips, county_name, msamd, census_tract_number
from (
    select tract_geoid, county_fips, county_name, msamd, census_tract_number,
           row_number() over (partition by tract_geoid order by count(*) desc, county_fips) as rn
    from {{ ref('stg_applications') }}
    where tract_geoid is not null
    group by tract_geoid, county_fips, county_name, msamd, census_tract_number
) ranked
where rn = 1
