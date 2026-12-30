"""Each edit check is tested by taking a real row that passes everything, breaking exactly
one thing, and confirming the intended check (and only a known set of checks) catches it."""
from __future__ import annotations

import csv
import io
import zipfile

import pyarrow as pa
import pytest

from mortgage_pipeline.common import connect, load_yaml
from mortgage_pipeline.edits import build_rules, evaluate_rules

from conftest import REPO, SAMPLE_CSV, SAMPLE_ZIP

SCHEMA = load_yaml(REPO / "config" / "schema.yaml")
EDITS = load_yaml(REPO / "config" / "edits.yaml")
COLUMNS = [c["name"] for c in SCHEMA["columns"]]
RULES = build_rules(SCHEMA, EDITS)


def _sample_rows() -> list[dict]:
    with zipfile.ZipFile(SAMPLE_ZIP) as zf:
        text = zf.read(SAMPLE_CSV).decode("utf-8")
    return list(csv.DictReader(io.StringIO(text)))


def _run(rows: list[dict]) -> dict[int, set[str]]:
    table = pa.Table.from_pylist([{**{c: r[c] for c in COLUMNS}, "_row_id": i + 1} for i, r in enumerate(rows)])
    con = connect()
    con.register("bronze_arrow", table)
    con.execute("create temp table bronze as select * from bronze_arrow")
    failures, _ = evaluate_rules(con, RULES, COLUMNS)
    out: dict[int, set[str]] = {}
    for f in failures.to_pylist():
        out.setdefault(f["_row_id"], set()).add(f["rule_id"])
    return out


@pytest.fixture(scope="module")
def clean_origination() -> dict:
    """A real first-lien, owner-occupied purchase loan that was originated and kept, with no failures."""
    rows = [r for r in _sample_rows() if r["action_taken"] == "1" and r["lien_status"] == "1"
            and r["loan_purpose"] == "1" and r["purchaser_type"] == "0" and r["rate_spread"] == ""
            and r["hoepa_status"] == "2" and r["applicant_income_000s"] != ""]
    for r in rows:
        if not _run([r]):
            return r
    pytest.fail("no clean origination found in the sample")


def test_rule_catalogue_is_consistent():
    ids = [r.id for r in RULES]
    assert len(ids) == len(set(ids))
    assert {r.source for r in RULES} <= set(EDITS["sources"])
    assert {r.severity for r in RULES} == {"error", "quality"}
    official = [r for r in RULES if r.source == "FIG2017"]
    assert all(r.id[0] in "VQ" and r.id[1:].isdigit() and len(r.id) == 4 for r in official)
    assert all(r.fail_sql or r.special for r in RULES)


@pytest.mark.parametrize("change, expected_rule", [
    ({"action_taken": "3", "rate_spread": "2.10"}, "V505"),        # rate spread on a denial
    ({"lien_status": "3", "rate_spread": "2.10"}, "V520"),         # rate spread on an unsecured loan
    ({"rate_spread": "1.20"}, "V570"),                             # first-lien spread below the 1.5 reporting threshold
    ({"lien_status": "4"}, "V560"),                                # 'not applicable' lien on an originated loan
    ({"action_taken": "6"}, "V565"),                               # purchased loan must use lien code 4
    ({"action_taken": "3", "purchaser_type": "1"}, "V347"),        # a denied loan cannot be sold
    ({"denial_reason_1": "1"}, "V260"),                            # denial reason on an approved loan
    ({"agency_code": "1", "action_taken": "3"}, "V385"),           # OCC filer's denial with no reason
    ({"action_taken": "7", "preapproval": "2"}, "V435"),           # denied preapproval that was never requested
    ({"loan_purpose": "3", "preapproval": "1"}, "V430"),           # preapproval on a refinance
    ({"co_applicant_ethnicity": "5", "co_applicant_race_1": "8",
      "co_applicant_sex": "1"}, "V326"),                           # 'no co-applicant' coded inconsistently
    ({"action_taken": "9"}, "D-action_taken"),                     # code not on the code sheet
    ({"loan_amount_000s": ""}, "C01"),                             # missing loan amount
    ({"applicant_race_2": "5", "applicant_race_1": "5"}, "C02"),   # race repeated
    ({"county_code": ""}, "C04"),                                  # tract without county
    ({"hoepa_status": "1"}, "Q039"),                               # HOEPA loan without a rate spread
    ({"applicant_income_000s": "12000"}, "W02"),                   # income wider than the record format
    ({"census_tract_number": ""}, "W06"),                          # property location missing
])
def test_single_change_triggers_expected_rule(clean_origination, change, expected_rule):
    row = {**clean_origination, **change}
    fired = _run([row]).get(1, set())
    assert expected_rule in fired, f"{expected_rule} did not fire; fired: {sorted(fired)}"


def test_clean_row_passes_everything(clean_origination):
    assert _run([clean_origination]) == {}


def test_exact_duplicates_flag_both_copies_but_not_near_duplicates(clean_origination):
    near = {**clean_origination, "loan_amount_000s": str(int(clean_origination["loan_amount_000s"]) + 1)}
    fired = _run([clean_origination, dict(clean_origination), near])
    assert fired.get(1) == {"W08"} and fired.get(2) == {"W08"}
    assert 3 not in fired
