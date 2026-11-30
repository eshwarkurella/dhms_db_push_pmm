"""Load the DL PMM dump into the DHMS PMM table, in the PMM API schema (one record per UPC + survey date).

    python push.py                                   # dry run: DL_PMM_PATH and PMM_TABLE from .env
    python push.py --source s3://bucket/pmm/         # another dump (file or folder, local or s3)
    python push.py --db dhms_uat                     # another database
    python push.py --apply                           # really write
    python push.py --output s3://other-bucket/x      # another output bucket (default OUTPUT_S3_ROOT)

What happens:
 1. Reads every dump file (csv / xlsx / parquet) and turns each row into a PMM API record:
    upc_id, survey_date, last_update_date, stage, comparison_report[Roughness, Rutting, Cracks, All Distress,
    Potholes] (+ length and the other optional fields the dump has). Bad rows are rejected with the reason.
 2. Same UPC + survey date twice in the dump: the newest Last Updated Date is kept.
 3. Compares with the table (race rule: the newer last_update_date wins):
       insert      new UPC + survey date
       update      dump newer than the table record (or same date, different data)
       skip        table newer / no Last Updated Date / several table rows for the key
       unchanged   same date and same data
 4. Only with --apply: inserts / updates in ONE transaction (any error → everything rolled back).
    last_applied_at / last_apply_result are never written: no DLM defect is changed.
 5. Every run (dry run too) saves the transformed records to the output bucket (OUTPUT_S3_ROOT):
    pmm/year=…/month=…/day=…/ and pmm/latest/: pmm_records.json (API request shape), .parquet, .csv,
    rejected.csv; plus the run report under pmm/year=…/…/reports/<time>_<db>/.

Report: reports/<time>_<db>/ (summary.txt, plan.csv, rejected.csv, warnings.csv), also uploaded.
Exit code: 0 ok, 1 rejected rows or push / upload failed, 2 cannot read / connect / table missing / no output.
"""

import argparse
import json
import os
import sys
from datetime import datetime

import pandas as pd

from pmm_sync import config, db, dump, output


def main() -> int:
    ap = argparse.ArgumentParser(description="Load the DL PMM dump into the DHMS PMM table")
    ap.add_argument("--source", help="Dump file or folder, local or s3:// (default DL_PMM_PATH)")
    ap.add_argument("--db", help="Database (default DB_NAME)")
    ap.add_argument("--table", help="PMM table (default PMM_TABLE)")
    ap.add_argument("--apply", action="store_true", help="Really write. Without it: dry run, nothing written")
    ap.add_argument("--output", help="Output root for the transformed records, s3:// or a local folder "
                                     "(default OUTPUT_S3_ROOT)")
    ap.add_argument("--no-output", action="store_true", help="Do not save the transformed records anywhere")
    ap.add_argument("--out", help="Report folder (default reports/<time>_<db>)")
    a = ap.parse_args()

    s = config.load(a.db, a.table, a.source, a.output)
    need = [("DB_NAME / --db", s.name), ("PMM_TABLE / --table", s.table), ("DL_PMM_PATH / --source", s.source)]
    if not a.no_output:
        need.append(("OUTPUT_S3_ROOT / --output (or --no-output)", s.output))
    for what, v in need:
        if not v:
            print(f"Missing {what}")
            return 2
    out = a.out or os.path.join("reports", f"{datetime.now():%Y%m%d_%H%M%S}_{s.name}")
    os.makedirs(out, exist_ok=True)
    print(f"{'APPLY' if a.apply else 'DRY RUN'} | database {s.name} | table {s.schema}.{s.table} | host {s.host}")
    print(f"Source  {s.source}")
    print(f"Output  {'(not saved: --no-output)' if a.no_output else s.output}")

    # 1. dump → API records
    files = dump.list_files(s.source)
    if not files:
        print("No dump files found")
        return 2
    records, rejected, warnings, unused_cols = [], [], [], set()
    for path in files:
        try:
            df = dump.read_file(path)
        except Exception as e:
            print(f"  cannot read {path}: {type(e).__name__}: {e}")
            return 2
        cols, unused = dump.column_map(list(df.columns))
        unused_cols |= set(unused)
        missing = [f for f in ("upc_id", "survey_date") if f not in cols]
        if missing:
            print(f"  {path}: columns for {missing} not found (columns: {list(df.columns)})")
            return 2
        for i, row in enumerate(df.to_dict("records")):
            where = f"{os.path.basename(path)} row {i + 2}"
            rec, problems, warns = dump.to_record(row, cols, s.dump_tz)
            warnings += [{"where": where, "upc": row.get(cols["upc_id"]), "warning": w} for w in warns]
            if rec is None:
                rejected.append({"where": where, "upc": row.get(cols["upc_id"]),
                                 "survey_date": row.get(cols["survey_date"]), "problems": "; ".join(problems)})
            else:
                records.append((where, rec))
        print(f"  read {path}: {len(df):,} rows")

    # 2. same UPC + survey date twice in the dump → newest kept
    best = {}
    for where, rec in records:
        k = (db.upc_key(rec["upc_id"]), rec["survey_date"])
        if k not in best or (rec["last_update_date"] or "") > (best[k][1]["last_update_date"] or ""):
            if k in best:
                warnings.append({"where": best[k][0], "upc": rec["upc_id"], "warning": "older duplicate in dump, dropped"})
            best[k] = (where, rec)
        else:
            warnings.append({"where": where, "upc": rec["upc_id"], "warning": "older duplicate in dump, dropped"})
    kept = list(best.values())

    # 3. compare with the table
    try:
        conn = db.connect(s)
    except Exception as e:
        print(f"Could not connect: {e}")
        return 2
    status, done = "dry run - nothing written", None
    try:
        conn.set_session(readonly=not a.apply)
        with conn.cursor() as cur:
            cols = db.table_columns(cur, s.schema, s.table)
            if not cols:
                print(f"Table {s.schema}.{s.table} not found")
                return 2
            need = [c for c in ("id", "upc", "survey_date", "last_update_date") if c not in cols]
            if need:
                print(f"Table {s.schema}.{s.table} has no column(s) {need}")
                return 2
            existing = db.existing_rows(cur, s.schema, s.table, cols)
        actions = db.plan([r for _, r in kept], existing)
        # 4. write
        if a.apply:
            try:
                done = db.apply(conn, s, cols, [r for _, r in kept], actions)
                conn.commit()
                status = f"PUSHED: {done['insert']} inserted, {done['update']} updated"
            except Exception as e:
                conn.rollback()
                status = f"FAILED and ROLLED BACK (table unchanged): {type(e).__name__}: {str(e).splitlines()[0]}"
        else:
            conn.rollback()
    finally:
        conn.close()

    # report
    plan_rows = []
    for (where, rec), (action, reason, row) in zip(kept, actions):
        plan_rows.append({"action": action, "reason": reason, "upc": rec["upc_id"], "survey_date": rec["survey_date"],
                          "last_update_date": rec["last_update_date"], "stage": rec["stage"], "where": where,
                          "comparison_report": json.dumps(rec["comparison_report"]),
                          "table_last_update_date": row.get("last_update_date") if row else None})
    plan_df = pd.DataFrame(plan_rows, columns=["action", "reason", "upc", "survey_date", "last_update_date", "stage",
                                               "where", "comparison_report", "table_last_update_date"])
    plan_df.to_csv(os.path.join(out, "plan.csv"), index=False)
    pd.DataFrame(rejected, columns=["where", "upc", "survey_date", "problems"]).to_csv(os.path.join(out, "rejected.csv"), index=False)
    pd.DataFrame(warnings, columns=["where", "upc", "warning"]).to_csv(os.path.join(out, "warnings.csv"), index=False)

    counts = plan_df["action"].value_counts()
    lines = [f"{'APPLY' if a.apply else 'DRY RUN'} {datetime.now():%Y-%m-%d %H:%M:%S} | {s.name} | {s.schema}.{s.table}",
             f"Source {s.source} ({len(files)} file(s))",
             f"Dump rows -> records {len(records):,} | rejected {len(rejected):,} | warnings {len(warnings):,}",
             f"Records after removing dump duplicates: {len(kept):,}",
             "Plan: " + ", ".join(f"{k} {counts.get(k, 0):,}" for k in ("insert", "update", "unchanged", "skip")),
             f"Dump columns not loaded: {', '.join(sorted(unused_cols)) or 'none'}",
             f"Result: {status}"]
    if not a.no_output:
        lines.append(f"Output {s.output}/pmm/ (dated folder + latest)")
    with open(os.path.join(out, "summary.txt"), "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    upload_failed = False
    if not a.no_output:
        try:
            written = output.save(s.output, [r for _, r in kept], rejected, out, s.name)
            lines.append(f"Saved {len(written)} files, e.g. {written[0]}")
        except Exception as e:
            upload_failed = True
            lines.append(f"OUTPUT UPLOAD FAILED: {type(e).__name__}: {str(e).splitlines()[0]}")
    print("\n" + "\n".join(lines[2:]))
    if rejected:
        print("\nRejected rows (first 10):")
        for r in rejected[:10]:
            print(f"  {r['where']}: {r['upc']} | {r['problems']}")
    print(f"\nReport: {out}")
    if not a.apply and len(kept):
        print("Nothing was written. Re-run with --apply to push.")
    return 1 if (rejected or status.startswith("FAILED") or upload_failed) else 0


if __name__ == "__main__":
    sys.exit(main())
