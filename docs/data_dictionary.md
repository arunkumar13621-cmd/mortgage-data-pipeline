# Data dictionary

Generated from `config/schema.yaml` and the silver table by the pipeline. Do not edit by hand.

## Bronze: the filing as received (78 columns, all stored as text)

| # | Column | Type | Max length | Classification | Description |
|---|---|---|---|---|---|
| 1 | `as_of_year` | year | 4 | public | Activity year of the filing |
| 2 | `respondent_id` | id | 10 | public | Lender (respondent) identifier |
| 3 | `agency_name` | text |  | public | Supervisory agency name |
| 4 | `agency_abbr` | text |  | public | Supervisory agency abbreviation |
| 5 | `agency_code` | code | 1 | public | Supervisory agency code |
| 6 | `loan_type_name` | text |  | public | Loan type label |
| 7 | `loan_type` | code | 1 | public | Loan type |
| 8 | `property_type_name` | text |  | public | Property type label |
| 9 | `property_type` | code | 1 | public | Property type |
| 10 | `loan_purpose_name` | text |  | public | Loan purpose label |
| 11 | `loan_purpose` | code | 1 | public | Loan purpose |
| 12 | `owner_occupancy_name` | text |  | public | Owner-occupancy label |
| 13 | `owner_occupancy` | code | 1 | public | Owner-occupancy |
| 14 | `loan_amount_000s` | int | 5 | public | Loan amount in thousands of dollars |
| 15 | `preapproval_name` | text |  | public | Preapproval label |
| 16 | `preapproval` | code | 1 | public | Preapproval |
| 17 | `action_taken_name` | text |  | public | Action taken label |
| 18 | `action_taken` | code | 1 | public | Action taken on the application |
| 19 | `msamd_name` | text |  | public | Metropolitan area / division name |
| 20 | `msamd` | geo | 5 | public | Metropolitan area / division code |
| 21 | `state_name` | text |  | public | State name |
| 22 | `state_abbr` | text |  | public | State abbreviation |
| 23 | `state_code` | geo | 2 | public | Two-digit FIPS state code |
| 24 | `county_name` | text |  | public | County name |
| 25 | `county_code` | geo | 3 | public | Three-digit FIPS county code |
| 26 | `census_tract_number` | geo | 7 | quasi_identifier | Census tract number (NNNN.NN) |
| 27 | `applicant_ethnicity_name` | text |  | sensitive_demographic | Applicant ethnicity label |
| 28 | `applicant_ethnicity` | code | 1 | sensitive_demographic | Applicant ethnicity |
| 29 | `co_applicant_ethnicity_name` | text |  | sensitive_demographic | Co-applicant ethnicity label |
| 30 | `co_applicant_ethnicity` | code | 1 | sensitive_demographic | Co-applicant ethnicity |
| 31 | `applicant_race_name_1` | text |  | sensitive_demographic | Applicant race 1 label |
| 32 | `applicant_race_1` | code | 1 | sensitive_demographic | Applicant race 1 |
| 33 | `applicant_race_name_2` | text |  | sensitive_demographic | Applicant race 2 label |
| 34 | `applicant_race_2` | code | 1 | sensitive_demographic | Applicant race 2 (optional) |
| 35 | `applicant_race_name_3` | text |  | sensitive_demographic | Applicant race 3 label |
| 36 | `applicant_race_3` | code | 1 | sensitive_demographic | Applicant race 3 (optional) |
| 37 | `applicant_race_name_4` | text |  | sensitive_demographic | Applicant race 4 label |
| 38 | `applicant_race_4` | code | 1 | sensitive_demographic | Applicant race 4 (optional) |
| 39 | `applicant_race_name_5` | text |  | sensitive_demographic | Applicant race 5 label |
| 40 | `applicant_race_5` | code | 1 | sensitive_demographic | Applicant race 5 (optional) |
| 41 | `co_applicant_race_name_1` | text |  | sensitive_demographic | Co-applicant race 1 label |
| 42 | `co_applicant_race_1` | code | 1 | sensitive_demographic | Co-applicant race 1 |
| 43 | `co_applicant_race_name_2` | text |  | sensitive_demographic | Co-applicant race 2 label |
| 44 | `co_applicant_race_2` | code | 1 | sensitive_demographic | Co-applicant race 2 (optional) |
| 45 | `co_applicant_race_name_3` | text |  | sensitive_demographic | Co-applicant race 3 label |
| 46 | `co_applicant_race_3` | code | 1 | sensitive_demographic | Co-applicant race 3 (optional) |
| 47 | `co_applicant_race_name_4` | text |  | sensitive_demographic | Co-applicant race 4 label |
| 48 | `co_applicant_race_4` | code | 1 | sensitive_demographic | Co-applicant race 4 (optional) |
| 49 | `co_applicant_race_name_5` | text |  | sensitive_demographic | Co-applicant race 5 label |
| 50 | `co_applicant_race_5` | code | 1 | sensitive_demographic | Co-applicant race 5 (optional) |
| 51 | `applicant_sex_name` | text |  | sensitive_demographic | Applicant sex label |
| 52 | `applicant_sex` | code | 1 | sensitive_demographic | Applicant sex |
| 53 | `co_applicant_sex_name` | text |  | sensitive_demographic | Co-applicant sex label |
| 54 | `co_applicant_sex` | code | 1 | sensitive_demographic | Co-applicant sex |
| 55 | `applicant_income_000s` | int | 4 | confidential_financial | Gross annual income relied on, in thousands of dollars |
| 56 | `purchaser_type_name` | text |  | public | Purchaser type label |
| 57 | `purchaser_type` | code | 1 | public | Type of purchaser |
| 58 | `denial_reason_name_1` | text |  | public | Denial reason 1 label |
| 59 | `denial_reason_1` | code | 1 | public | Denial reason 1 (optional) |
| 60 | `denial_reason_name_2` | text |  | public | Denial reason 2 label |
| 61 | `denial_reason_2` | code | 1 | public | Denial reason 2 (optional) |
| 62 | `denial_reason_name_3` | text |  | public | Denial reason 3 label |
| 63 | `denial_reason_3` | code | 1 | public | Denial reason 3 (optional) |
| 64 | `rate_spread` | decimal | 5 | public | Rate spread over the average prime offer rate (higher-priced loans only) |
| 65 | `hoepa_status_name` | text |  | public | HOEPA status label |
| 66 | `hoepa_status` | code | 1 | public | HOEPA status |
| 67 | `lien_status_name` | text |  | public | Lien status label |
| 68 | `lien_status` | code | 1 | public | Lien status |
| 69 | `edit_status_name` | text |  | public | Edit status label |
| 70 | `edit_status` | code | 1 | public | Edit status (blank = no edit failures) |
| 71 | `sequence_number` | id | 7 | public | Sequence number (withheld in the public file) |
| 72 | `population` | int | 8 | public | Tract population |
| 73 | `minority_population` | decimal | 6 | public | Tract minority population, percent |
| 74 | `hud_median_family_income` | int | 8 | public | FFIEC median family income for the area, dollars |
| 75 | `tract_to_msamd_income` | decimal | 6 | public | Tract median family income as a percent of the area median |
| 76 | `number_of_owner_occupied_units` | int | 8 | public | Owner-occupied units in the tract |
| 77 | `number_of_1_to_4_family_units` | int | 8 | public | One-to-four family units in the tract |
| 78 | `application_date_indicator` | code | 1 | public | Application date indicator (withheld in the public file) |

Bronze also carries `_row_id`, `_source_file`, `_source_sha256`, `_run_id` and `_ingested_at`.

## Silver: typed and standardized

| Column | Classification | How it is derived |
|---|---|---|
| `application_key` | public | bronze._row_id (line number in the received file) |
| `source_sha256` | public | typed copy of the bronze field |
| `as_of_year` | public | typed copy of the bronze field |
| `respondent_id` | public | typed copy of the bronze field |
| `agency_code` | public | typed copy of the bronze field |
| `agency_name` | public | typed copy of the bronze field |
| `lender_key` | public | respondent_id || '-' || agency_code |
| `loan_type` | public | typed copy of the bronze field |
| `property_type` | public | typed copy of the bronze field |
| `loan_purpose` | public | typed copy of the bronze field |
| `owner_occupancy` | public | typed copy of the bronze field |
| `loan_amount_000s` | public | typed copy of the bronze field |
| `loan_amount_usd` | public | loan_amount_000s * 1000 |
| `preapproval` | public | typed copy of the bronze field |
| `action_taken` | public | typed copy of the bronze field |
| `msamd` | public | typed copy of the bronze field |
| `msamd_name` | public | typed copy of the bronze field |
| `state_code` | public | typed copy of the bronze field |
| `county_name` | public | typed copy of the bronze field |
| `county_fips` | public | state_code || lpad(county_code, 3, '0') |
| `census_tract_number` | quasi_identifier | typed copy of the bronze field |
| `tract_geoid` | quasi_identifier | state_code || lpad(county_code, 3, '0') || census tract without the dot (11-digit Census GEOID) |
| `applicant_ethnicity` | sensitive_demographic | typed copy of the bronze field |
| `co_applicant_ethnicity` | sensitive_demographic | typed copy of the bronze field |
| `applicant_race_1` | sensitive_demographic | typed copy of the bronze field |
| `applicant_race_2` | sensitive_demographic | typed copy of the bronze field |
| `applicant_race_3` | sensitive_demographic | typed copy of the bronze field |
| `applicant_race_4` | sensitive_demographic | typed copy of the bronze field |
| `applicant_race_5` | sensitive_demographic | typed copy of the bronze field |
| `co_applicant_race_1` | sensitive_demographic | typed copy of the bronze field |
| `applicant_sex` | sensitive_demographic | typed copy of the bronze field |
| `co_applicant_sex` | sensitive_demographic | typed copy of the bronze field |
| `applicant_income_000s` | confidential_financial | typed copy of the bronze field |
| `applicant_income_usd` | confidential_financial | applicant_income_000s * 1000 |
| `purchaser_type` | public | typed copy of the bronze field |
| `denial_reason_1` | public | typed copy of the bronze field |
| `denial_reason_2` | public | typed copy of the bronze field |
| `denial_reason_3` | public | typed copy of the bronze field |
| `rate_spread` | public | typed copy of the bronze field |
| `hoepa_status` | public | typed copy of the bronze field |
| `lien_status` | public | typed copy of the bronze field |
| `tract_population` | public | typed copy of the bronze field |
| `tract_minority_pct` | public | typed copy of the bronze field |
| `area_median_family_income` | public | typed copy of the bronze field |
| `tract_to_area_income_pct` | public | typed copy of the bronze field |
| `tract_owner_occupied_units` | public | typed copy of the bronze field |
| `tract_1_to_4_family_units` | public | typed copy of the bronze field |
| `quality_rules` | public | ids of the quality-level edits the row failed |
| `is_application` | public | action_taken between 1 and 5 |
| `is_decision` | public | action_taken in (1, 2, 3) |
| `is_denied` | public | action_taken = 3 |
| `is_originated` | public | typed copy of the bronze field |
| `is_purchased` | public | typed copy of the bronze field |
| `is_sold` | public | purchaser_type between 1 and 9 |
| `is_natural_person` | public | typed copy of the bronze field |
| `has_co_applicant` | public | typed copy of the bronze field |
| `loan_to_income` | confidential_financial | loan_amount_000s / applicant_income_000s (income > 0) |
| `race_ethnicity_group` | sensitive_demographic | Not applicable if race 1 = 7 or ethnicity = 4; Hispanic (any race) if ethnicity = 1; Not provided if ethnicity = 3 or race 1 = 6; Other or multiple races if race 2 is reported; otherwise Non-Hispanic White / Black / Asian from race 1 (codes 5, 3, 2), with codes 1 and 4 grouped as Other or multiple races |
| `dq_status` | public | pass, or flagged when any quality-level edit failed |

## Code lists (2017 LAR code sheet)

**agency**: 1 = OCC; 2 = Federal Reserve System; 3 = FDIC; 5 = NCUA; 7 = HUD; 9 = CFPB

**loan_type**: 1 = Conventional; 2 = FHA-insured; 3 = VA-guaranteed; 4 = FSA/RHS

**property_type**: 1 = One to four-family; 2 = Manufactured housing; 3 = Multifamily

**loan_purpose**: 1 = Home purchase; 2 = Home improvement; 3 = Refinancing

**owner_occupancy**: 1 = Owner-occupied as a principal dwelling; 2 = Not owner-occupied; 3 = Not applicable

**preapproval**: 1 = Preapproval was requested; 2 = Preapproval was not requested; 3 = Not applicable

**action_taken**: 1 = Loan originated; 2 = Application approved but not accepted; 3 = Application denied; 4 = Application withdrawn by applicant; 5 = File closed for incompleteness; 6 = Loan purchased by the institution; 7 = Preapproval request denied; 8 = Preapproval request approved but not accepted

**applicant_ethnicity**: 1 = Hispanic or Latino; 2 = Not Hispanic or Latino; 3 = Information not provided; 4 = Not applicable

**co_applicant_ethnicity**: 1 = Hispanic or Latino; 2 = Not Hispanic or Latino; 3 = Information not provided; 4 = Not applicable; 5 = No co-applicant

**applicant_race**: 1 = American Indian or Alaska Native; 2 = Asian; 3 = Black or African American; 4 = Native Hawaiian or Other Pacific Islander; 5 = White; 6 = Information not provided; 7 = Not applicable

**co_applicant_race**: 1 = American Indian or Alaska Native; 2 = Asian; 3 = Black or African American; 4 = Native Hawaiian or Other Pacific Islander; 5 = White; 6 = Information not provided; 7 = Not applicable; 8 = No co-applicant

**race_additional**: 1 = American Indian or Alaska Native; 2 = Asian; 3 = Black or African American; 4 = Native Hawaiian or Other Pacific Islander; 5 = White

**applicant_sex**: 1 = Male; 2 = Female; 3 = Information not provided; 4 = Not applicable

**co_applicant_sex**: 1 = Male; 2 = Female; 3 = Information not provided; 4 = Not applicable; 5 = No co-applicant

**purchaser_type**: 0 = Not originated or not sold in the year; 1 = Fannie Mae; 2 = Ginnie Mae; 3 = Freddie Mac; 4 = Farmer Mac; 5 = Private securitization; 6 = Commercial bank, savings bank or savings association; 7 = Life insurance company, credit union, mortgage bank or finance company; 8 = Affiliate institution; 9 = Other type of purchaser

**denial_reason**: 1 = Debt-to-income ratio; 2 = Employment history; 3 = Credit history; 4 = Collateral; 5 = Insufficient cash; 6 = Unverifiable information; 7 = Credit application incomplete; 8 = Mortgage insurance denied; 9 = Other

**hoepa_status**: 1 = HOEPA loan; 2 = Not a HOEPA loan

**lien_status**: 1 = Secured by a first lien; 2 = Secured by a subordinate lien; 3 = Not secured by a lien; 4 = Not applicable (purchased loan)

**edit_status**: 5 = Validity edit failure only; 6 = Quality edit failure only; 7 = Validity and quality edit failures

**application_date_indicator**: 0 = Application date on or after 2004-01-01; 1 = Application date before 2004-01-01; 2 = Not available
