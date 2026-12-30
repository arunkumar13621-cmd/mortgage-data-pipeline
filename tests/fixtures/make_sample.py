"""Build the small real-data sample used by the tests (run once; the zip is committed).

Every 125th row of the 2017 New Jersey file, plus a handful of real rows that are known
to trip specific checks, so the end-to-end test exercises quarantine and quality flags.
Usage: python tests/fixtures/make_sample.py data/raw/hmda_2017_nj_all-records_labels.csv
"""
import csv
import sys
import zipfile
from pathlib import Path

HERE = Path(__file__).parent
NAME = "hmda_2017_nj_sample.csv"


def main(src: str) -> None:
    with open(src, newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        header = next(reader)
        rows = list(reader)
    col = {c: i for i, c in enumerate(header)}
    keep = set(range(0, len(rows), 125))

    def pick(pred, n):
        hits = [i for i, r in enumerate(rows) if pred(r)][:n]
        keep.update(hits)

    pick(lambda r: r[col["loan_amount_000s"]].strip() == "", 4)                       # C01 -> quarantine
    pick(lambda r: r[col["hoepa_status"]] == "1" and r[col["action_taken"]] == "1"
         and r[col["rate_spread"]].strip() == "", 3)                                   # Q039
    pick(lambda r: len(r[col["applicant_income_000s"]].strip()) > 4, 2)                # W02
    pick(lambda r: r[col["census_tract_number"]].strip() == "", 3)                     # W06
    seen, dupes = {}, []
    for i, r in enumerate(rows):                                                       # W08: both copies
        key = tuple(r)
        if key in seen and len(dupes) < 4:
            dupes += [seen[key], i]
        seen.setdefault(key, i)
    keep.update(dupes)

    out_csv = HERE / NAME
    with open(out_csv, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(header)
        for i in sorted(keep):
            w.writerow(rows[i])
    with zipfile.ZipFile(HERE / "hmda_2017_nj_sample.zip", "w", zipfile.ZIP_DEFLATED) as zf:
        zf.write(out_csv, NAME)
    out_csv.unlink()
    print(f"{len(keep)} rows written to hmda_2017_nj_sample.zip")


if __name__ == "__main__":
    main(sys.argv[1])
