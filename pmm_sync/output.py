"""Saving the transformed PMM records (and the run report) to the output bucket.

    <OUTPUT_S3_ROOT>/pmm/year=2026/month=11/day=30/pmm_records.json      API request shape {"data": [...]}
                                                  /pmm_records.parquet   one row per record, flat
                                                  /pmm_records.csv
                                                  /rejected.csv          rows that could not be converted
                                                  /no_survey.csv         rows whose survey is not in the application
                                                  /no_defect_upc.csv     UPC has no rows in dlm_defect_case (check on)
                                                  /reports/<time>_<db>/  summary.txt, plan.csv, rejected.csv, warnings.csv
    <OUTPUT_S3_ROOT>/pmm/latest/                  same files as the newest run (reports not copied)

A path that does not start with s3:// is a local folder (for testing).
"""

import json
import os
import shutil
from datetime import datetime, timezone

import pandas as pd


RECORD_FILES = ("pmm_records.json", "pmm_records.parquet", "pmm_records.csv", "rejected.csv", "no_survey.csv",
                "no_defect_upc.csv")


def flat(records: list) -> pd.DataFrame:
    """One row per record: the API fields, <distress>_to_rectify_km / _rectified_km, and the JSON as text."""
    rows = []
    for r in records:
        row = {k: v for k, v in r.items() if k != "comparison_report"}
        for d in r["comparison_report"]:
            key = d["distress_name"].lower().replace(" ", "_")
            row[f"{key}_to_rectify_km"] = d["lane_length_to_rectify_km"]
            row[f"{key}_rectified_km"] = d["lane_length_rectified_km"]
        row["comparison_report"] = json.dumps(r["comparison_report"])
        rows.append(row)
    first = ["upc_id", "survey_date", "last_update_date", "stage", "length"]
    df = pd.DataFrame(rows)
    return df[[c for c in first if c in df.columns] + [c for c in df.columns if c not in first]]


def write_local(folder: str, records: list, rejected: list, no_survey: list, no_defect: list, request_id: str):
    os.makedirs(folder, exist_ok=True)
    with open(os.path.join(folder, "pmm_records.json"), "w", encoding="utf-8") as f:
        json.dump({"request_id": request_id, "data": records}, f, indent=1)
    df = flat(records)
    df.to_parquet(os.path.join(folder, "pmm_records.parquet"), index=False)
    df.to_csv(os.path.join(folder, "pmm_records.csv"), index=False)
    pd.DataFrame(rejected, columns=["where", "upc", "survey_date", "problems"]).to_csv(
        os.path.join(folder, "rejected.csv"), index=False)
    pd.DataFrame(no_survey, columns=["where", "upc", "survey_date", "stage", "reason"]).to_csv(
        os.path.join(folder, "no_survey.csv"), index=False)
    pd.DataFrame(no_defect, columns=["where", "upc", "survey_date", "stage", "reason"]).to_csv(
        os.path.join(folder, "no_defect_upc.csv"), index=False)


class Target:
    def __init__(self, root: str):
        self.root = root.rstrip("/")
        self.s3 = None
        if self.root.startswith("s3://"):
            import boto3
            self.bucket, _, prefix = self.root[5:].partition("/")
            self.prefix = prefix.strip("/")
            self.s3 = boto3.client("s3", region_name=os.getenv("AWS_REGION") or None)

    def show(self, *parts):
        return "/".join((self.root, *parts))

    def put(self, local_file: str, *parts):
        if self.s3:
            key = "/".join(p for p in (self.prefix, *parts) if p)
            self.s3.upload_file(local_file, self.bucket, key)
        else:
            dst = os.path.join(self.root, *parts)
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            shutil.copyfile(local_file, dst)


def save(root: str, records: list, rejected: list, no_survey: list, no_defect: list, report_dir: str,
         db_name: str) -> list:
    """Uploads the records (dated folder + latest/) and the report (dated folder). Returns what was written."""
    now = datetime.now(timezone.utc)
    day = ("pmm", f"year={now.year}", f"month={now.month:02d}", f"day={now.day:02d}")
    target, written = Target(root), []
    staged = os.path.join(report_dir, "_output")
    write_local(staged, records, rejected, no_survey, no_defect, f"pmm-dump-{now:%Y%m%d%H%M%S}")
    for name in RECORD_FILES:
        for parts in (day, ("pmm", "latest")):
            target.put(os.path.join(staged, name), *parts, name)
            written.append(target.show(*parts, name))
    run = f"{os.path.basename(report_dir.rstrip('/').rstrip(os.sep))}"
    for name in sorted(os.listdir(report_dir)):
        path = os.path.join(report_dir, name)
        if os.path.isfile(path):
            target.put(path, *day, "reports", run, name)
    written.append(target.show(*day, "reports", run) + "/")
    shutil.rmtree(staged, ignore_errors=True)
    return written
