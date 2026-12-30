"""Step 10: findings from the published data.

1. Data-quality comparison with Avery, Brevoort and Canner (2007), "Opportunities and
   Issues in Using HMDA Data", which lists the known problems in HMDA data.
2. A descriptive fair-lending screen of denial rates, repeating the paper's point that
   results move a lot once HMDA controls and the lender are taken into account.
   HMDA alone cannot show whether a lender broke fair-lending law (no credit scores
   or debt-to-income in the 2017 public file), so these are screening numbers only.
"""
from __future__ import annotations

import json

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import pyarrow.csv as pacsv  # noqa: E402
import statsmodels.api as sm  # noqa: E402

from .common import RunContext  # noqa: E402

BLUE, ORANGE, GRAY, DARK = "#257de0", "#f47230", "#9aa3ad", "#1f2933"
GROUPS = ["Non-Hispanic Black", "Hispanic (any race)", "Non-Hispanic Asian"]
SHORT_NAMES = {  # plain-language chart labels for the checks
    "C01": "Loan amount missing (quarantined)", "W01": "Loan amount wider than the format",
    "W02": "Income wider than the format", "W03": "Income missing where expected",
    "W04": "Loan more than 10x income", "W05": "Non-person applicant has demographics",
    "W06": "Census tract missing", "W07": "Tract given, metro area missing",
    "W08": "Exact duplicate row", "Q039": "High-cost (HOEPA) loan, no rate spread",
    "Q066": "Rate spread of 13 points or more",
}
REFERENCE = "Non-Hispanic White"

PAPER = {  # values reported by Avery, Brevoort and Canner (2007) for national HMDA data
    "missing_income_first_lien_purchase_pct": {"value": 5.6, "note": "first-lien home purchase applications (2005 data)"},
    "missing_race_or_ethnicity_pct": {"value": 16.0, "note": "home loan applications of all types, 2005 (28% in 2002)"},
    "partial_race_ethnicity_pct": {"value": 5.6, "note": "applications with ethnicity but not race, or race but not ethnicity"},
    "multiple_race_pct": {"value": None, "note": "under 0.1% report two or more minority races; about 0.3% white plus a minority race"},
    "hoepa_concentration": {"value": 70.0, "note": "2005: about 1,300 lenders reported HOEPA loans, 10 institutions made about 70% of them"},
}


def _pct(num: float, den: float) -> float:
    return round(100.0 * num / den, 2) if den else float("nan")


def paper_comparison(df: pd.DataFrame) -> dict:
    apps = df[df["action_taken"].between(1, 5)]
    fl_purchase = apps[(apps["loan_purpose"] == 1) & (apps["lien_status"] == 1)]
    person_apps = apps[(apps["applicant_race_1"] != 7) & (apps["applicant_ethnicity"] != 4)]
    eth_given = person_apps["applicant_ethnicity"].isin([1, 2])
    race_given = person_apps["applicant_race_1"].between(1, 5)
    missing_any = (~eth_given) | (~race_given)
    partial = eth_given ^ race_given

    denials = df[df["action_taken"].isin([3, 7])]
    reasons = denials.assign(has_reason=denials["denial_reason_1"].notna())
    by_agency = (reasons.groupby("agency_code")["has_reason"].agg(["mean", "size"])
                 .rename(columns={"mean": "share_with_reason", "size": "denials"}))
    hoepa = df[df["hoepa_status"] == 1]
    top = hoepa["lender_key"].value_counts()
    return {
        "missing_income_first_lien_purchase_pct": {
            "nj_2017": _pct(fl_purchase["applicant_income_000s"].isna().sum(), len(fl_purchase)),
            "n": int(len(fl_purchase)), "paper": PAPER["missing_income_first_lien_purchase_pct"]},
        "missing_race_or_ethnicity_pct": {
            "nj_2017": _pct(missing_any.sum(), len(person_apps)), "n": int(len(person_apps)),
            "paper": PAPER["missing_race_or_ethnicity_pct"]},
        "partial_race_ethnicity_pct": {
            "nj_2017": _pct(partial.sum(), len(person_apps)), "n": int(len(person_apps)),
            "paper": PAPER["partial_race_ethnicity_pct"]},
        "multiple_race_pct": {"nj_2017": _pct(person_apps["applicant_race_2"].notna().sum(), int(race_given.sum())),
                              "n": int(race_given.sum()), "paper": PAPER["multiple_race_pct"]},
        "denial_reasons_reported_by_agency": {
            str(int(k)): {"denials": int(v["denials"]), "share_with_reason_pct": round(100 * v["share_with_reason"], 1)}
            for k, v in by_agency.iterrows()},
        "hoepa": {"loans": int(len(hoepa)), "lenders": int(top.size),
                  "top_lender_share_pct": _pct(top.iloc[0], len(hoepa)) if len(top) else None,
                  "paper": PAPER["hoepa_concentration"]},
        "denial_reasons_note": ("Before 2018, Regulation C made reporting reasons for denial optional, so low "
                                "coverage is a completeness finding, not an error. Official edit V385 requires "
                                "reasons only from agency code 1 filers."),
    }


def _screen_sample(df: pd.DataFrame) -> pd.DataFrame:
    s = df[(df["loan_type"] == 1) & (df["loan_purpose"] == 1) & (df["lien_status"] == 1)
           & (df["owner_occupancy"] == 1) & (df["property_type"] == 1) & df["is_decision"]
           & df["is_natural_person"] & (df["applicant_income_000s"] > 0) & (df["loan_amount_000s"] > 0)
           & df["race_ethnicity_group"].isin([REFERENCE] + GROUPS)].copy()
    s = s.dropna(subset=["tract_minority_pct", "tract_to_area_income_pct"])
    s["denied"] = s["is_denied"].astype(float)
    s["log_income"] = np.log(s["applicant_income_000s"].astype(float))
    s["log_loan"] = np.log(s["loan_amount_000s"].astype(float))
    s["female"] = (s["applicant_sex"] == 2).astype(float)
    s["co_applicant"] = s["has_co_applicant"].astype(float)
    s["tract_minority"] = s["tract_minority_pct"].astype(float) / 100.0
    s["tract_income"] = s["tract_to_area_income_pct"].astype(float) / 100.0
    for g in GROUPS:
        s[g] = (s["race_ethnicity_group"] == g).astype(float)
    return s


def _fit(s: pd.DataFrame, controls: list[str], lender_fe: bool) -> dict:
    cols = ["denied"] + GROUPS + controls
    data = s[cols + ["lender_key"]].copy()
    if lender_fe:  # within-lender estimator: compare applicants at the same lender
        means = data.groupby("lender_key")[cols].transform("mean")
        y, X = data["denied"] - means["denied"], data[GROUPS + controls] - means[GROUPS + controls]
    else:
        y, X = data["denied"], sm.add_constant(data[GROUPS + controls])
    groups = pd.factorize(data["lender_key"])[0]
    res = sm.OLS(y, X).fit(cov_type="cluster", cov_kwds={"groups": groups})
    out = {}
    for g in GROUPS:
        lo, hi = res.conf_int().loc[g]
        out[g] = {"gap_pp": round(100 * res.params[g], 2), "ci95_pp": [round(100 * lo, 2), round(100 * hi, 2)]}
    return out


def fair_lending_screen(df: pd.DataFrame) -> dict:
    s = _screen_sample(df)
    raw = (s.groupby("race_ethnicity_group")["denied"].agg(["mean", "size"])
           .rename(columns={"mean": "denial_rate", "size": "decisions"}))
    controls = ["log_income", "log_loan", "female", "co_applicant", "tract_minority", "tract_income"]
    models = {
        "1_raw_difference": _fit(s, [], lender_fe=False),
        "2_with_hmda_controls": _fit(s, controls, lender_fe=False),
        "3_hmda_controls_and_lender": _fit(s, controls, lender_fe=True),
    }
    return {"sample": "conventional, home purchase, first lien, owner-occupied, 1-4 family, credit decision "
                      "(action 1-3), natural person, income and loan amount reported",
            "n": int(len(s)), "lenders": int(s["lender_key"].nunique()),
            "denial_rates": {g: {"denial_rate_pct": round(100 * r["denial_rate"], 2), "decisions": int(r["decisions"])}
                             for g, r in raw.iterrows()},
            "controls": controls, "models": models,
            "method": "linear probability model, standard errors clustered by lender; model 3 removes each "
                      "lender's average (lender fixed effects)"}


def charts(ctx: RunContext, df: pd.DataFrame, screen: dict) -> list[str]:
    cdir = ctx.out("charts")
    cdir.mkdir(parents=True, exist_ok=True)
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "axes.spines.top": False,
                         "axes.spines.right": False})
    files = []

    # 1. Where every received row ended up
    st = ctx.state["silver"]
    labels = ["Passed all checks", "Published with a\nquality flag", "Quarantined"]
    vals = [st["pass_rows"], st["flagged_rows"], st["quarantine_rows"]]
    fig, ax = plt.subplots(figsize=(7, 3.2))
    bars = ax.barh(labels[::-1], vals[::-1], color=[ORANGE, GRAY, BLUE], height=0.6)
    for b, v in zip(bars, vals[::-1]):
        ax.text(b.get_width() + max(vals) * 0.01, b.get_y() + b.get_height() / 2, f"{v:,}", va="center")
    ax.set_xlim(0, max(vals) * 1.18)
    ax.set_title(f"All {sum(vals):,} rows received are accounted for", loc="left", fontsize=11)
    ax.xaxis.set_visible(False)
    fig.tight_layout()
    f = cdir / "1_row_outcomes.png"
    fig.savefig(f, dpi=200, bbox_inches="tight")
    plt.close(fig)
    files.append(str(f.relative_to(ctx.root)))

    # 2. Which checks fired
    summ = ctx.state["_rule_summary"].to_pandas()
    top = summ[summ["rows_failed"] > 0].sort_values("rows_failed", ascending=True).tail(10)
    fig, ax = plt.subplots(figsize=(8, 4))
    colors = [ORANGE if s == "error" else BLUE for s in top["severity"]]
    labels = [f"{r}  {SHORT_NAMES.get(r, '')}".strip() for r in top["rule_id"]]
    bars = ax.barh(labels, top["rows_failed"], color=colors, height=0.6)
    for b, v in zip(bars, top["rows_failed"]):
        ax.text(b.get_width() + top["rows_failed"].max() * 0.01, b.get_y() + b.get_height() / 2, f"{v:,}", va="center")
    ax.set_xlim(0, top["rows_failed"].max() * 1.2)
    ax.set_title("Rows caught by each check (orange = held back, blue = published with a flag)", loc="left", fontsize=10.5)
    ax.xaxis.set_visible(False)
    fig.tight_layout()
    f = cdir / "2_checks_fired.png"
    fig.savefig(f, dpi=200, bbox_inches="tight")
    plt.close(fig)
    files.append(str(f.relative_to(ctx.root)))

    # 3. Denial-rate gaps under three model choices
    names = {"1_raw_difference": "Raw difference", "2_with_hmda_controls": "With HMDA controls",
             "3_hmda_controls_and_lender": "Controls + same lender"}
    fig, ax = plt.subplots(figsize=(8, 3.8))
    y = np.arange(len(GROUPS))
    for i, (key, label) in enumerate(names.items()):
        est = screen["models"][key]
        pts = [est[g]["gap_pp"] for g in GROUPS]
        lo = [est[g]["gap_pp"] - est[g]["ci95_pp"][0] for g in GROUPS]
        hi = [est[g]["ci95_pp"][1] - est[g]["gap_pp"] for g in GROUPS]
        ax.errorbar(pts, y + (i - 1) * 0.22, xerr=[lo, hi], fmt="o", ms=6, capsize=3,
                    color=[GRAY, BLUE, ORANGE][i], label=label)
    ax.axvline(0, color=DARK, lw=0.8)
    ax.set_yticks(y, GROUPS)
    ax.invert_yaxis()
    ax.set_xlabel("Percentage points above non-Hispanic White applicants (95% confidence interval)")
    ax.set_title("Gap in denial rates, three ways of measuring it", loc="left", fontsize=11)
    ax.legend(frameon=False, fontsize=8, loc="lower right")
    fig.tight_layout()
    f = cdir / "3_denial_gaps.png"
    fig.savefig(f, dpi=200, bbox_inches="tight")
    plt.close(fig)
    files.append(str(f.relative_to(ctx.root)))
    return files


def run_analysis(ctx: RunContext) -> dict:
    df = ctx.state["_silver"].select([c for c in ctx.state["_silver"].column_names if c != "quality_rules"]).to_pandas()
    for c in ("is_decision", "is_denied", "is_natural_person", "has_co_applicant"):
        df[c] = df[c].astype(bool)
    comparison = paper_comparison(df)
    screen = fair_lending_screen(df)
    files = charts(ctx, df, screen)

    pacsv.write_csv(ctx.state["_rule_summary"], ctx.out("rule_results.csv"))
    results = {"paper_comparison": comparison, "fair_lending_screen": screen, "charts": files}
    ctx.out("analysis_results.json").write_text(json.dumps(results, indent=2), encoding="utf-8")
    ctx.state["analysis"] = {"charts": files,
                             "missing_income_first_lien_purchase_pct": comparison["missing_income_first_lien_purchase_pct"]["nj_2017"],
                             "screen_n": screen["n"]}
    ctx.log("analysis_complete", charts=len(files), screen_n=screen["n"])
    return results
