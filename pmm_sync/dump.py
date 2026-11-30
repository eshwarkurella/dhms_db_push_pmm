"""Reading the DL PMM dump and turning each row into a record shaped like the PMM API request item."""

import io
import math
import os
import re
from datetime import date, datetime, timedelta, timezone

import pandas as pd

from . import config

EXTENSIONS = (".csv", ".xlsx", ".xls", ".parquet")


# ── reading ──────────────────────────────────────────────────────────────────────────────────────────────
def _read_bytes(name: str, data: bytes) -> pd.DataFrame:
    low = name.lower()
    if low.endswith(".csv"):
        return pd.read_csv(io.BytesIO(data), dtype=str, keep_default_na=False)
    if low.endswith((".xlsx", ".xls")):
        return pd.read_excel(io.BytesIO(data), dtype=str, keep_default_na=False)
    return pd.read_parquet(io.BytesIO(data))


def list_files(path: str) -> list:
    """Dump files at a local / s3 path (a file, or every supported file in a folder / prefix)."""
    if path.startswith("s3://"):
        import boto3
        bucket, _, prefix = path[5:].partition("/")
        s3 = boto3.client("s3", region_name=os.getenv("AWS_REGION") or None)
        if prefix.lower().endswith(EXTENSIONS):
            return [path]
        keys = [o["Key"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix.rstrip("/") + "/")
                for o in p.get("Contents", []) if o["Key"].lower().endswith(EXTENSIONS)]
        return [f"s3://{bucket}/{k}" for k in sorted(keys)]
    if os.path.isdir(path):
        return sorted(os.path.join(path, f) for f in os.listdir(path) if f.lower().endswith(EXTENSIONS))
    return [path]


def read_file(path: str) -> pd.DataFrame:
    if path.startswith("s3://"):
        import boto3
        bucket, _, key = path[5:].partition("/")
        data = boto3.client("s3", region_name=os.getenv("AWS_REGION") or None).get_object(Bucket=bucket, Key=key)["Body"].read()
    else:
        with open(path, "rb") as f:
            data = f.read()
    return _read_bytes(path, data)


# ── values ───────────────────────────────────────────────────────────────────────────────────────────────
def norm(name) -> str:
    return re.sub(r"[^0-9a-z]", "", str(name).lower())


def blank(v) -> bool:
    if v is None:
        return True
    if isinstance(v, float) and math.isnan(v):
        return True
    return str(v).strip() in ("", "-", "nan", "NaN", "None", "NULL", "null", "N/A", "NA")


def to_number(v):
    """'46.02' / '1,234.5' / 46.02 → float; blank → None; anything else → ValueError."""
    if blank(v):
        return None
    if isinstance(v, (int, float)):
        return float(v)
    return float(str(v).replace(",", "").strip())


def to_date(v) -> date | None:
    """Survey date: 09-09-2026 / 09/09/2026 (day first), 2026-09-09, 2026-09-09T18:16:00+05:30, Excel serial."""
    if blank(v):
        return None
    if isinstance(v, datetime):
        return v.date()
    if isinstance(v, date):
        return v
    s = str(v).strip()
    if re.fullmatch(r"\d{4,5}(\.0+)?", s):                       # Excel serial day number
        return (datetime(1899, 12, 30) + timedelta(days=float(s))).date()
    if re.match(r"^\d{4}-\d{2}-\d{2}", s):
        return date.fromisoformat(s[:10])
    return pd.to_datetime(s, dayfirst=True).date()


def to_timestamp(v, tz: str) -> datetime | None:
    """Last update: any common format; without a timezone the dump timezone (default +05:30) is assumed."""
    if blank(v):
        return None
    s = str(v).strip()
    ts = pd.to_datetime(s, dayfirst=not re.match(r"^\d{4}-", s))
    if ts.tzinfo is None:
        sign = -1 if tz.startswith("-") else 1
        hh, mm = tz.lstrip("+-").split(":")
        ts = ts.tz_localize(timezone(sign * timedelta(hours=int(hh), minutes=int(mm))))
    return ts.to_pydatetime()


def _text(v):
    return None if blank(v) else str(v).strip()


def _km_text(v):
    """Payload 'length' as the API shows it: '23.000'."""
    x = to_number(v)
    return None if x is None else f"{x:.3f}"


# ── dump row → API record ────────────────────────────────────────────────────────────────────────────────
def column_map(columns) -> tuple[dict, list]:
    """(API field / distress column → dump column, dump columns not used)."""
    by_norm = {norm(c): c for c in columns}
    found = {}
    for field, names in config.FIELDS.items():
        for n in names:
            if norm(n) in by_norm:
                found[field] = by_norm[norm(n)]
                break
    for _, (to_fix, fixed) in config.DISTRESSES.items():
        for col in (to_fix, fixed):
            if norm(col) in by_norm:
                found[col] = by_norm[norm(col)]
    used = set(found.values())
    return found, [c for c in columns if c not in used]


def to_record(row: dict, cols: dict, tz: str) -> tuple[dict | None, list, list]:
    """(API record or None, problems that reject the row, warnings)."""
    problems, warnings = [], []

    def get(field):
        return row.get(cols[field]) if field in cols else None

    upc = _text(get("upc_id"))
    if not upc:
        problems.append("UCC (UPC) is blank")
    try:
        survey = to_date(get("survey_date"))
        if survey is None:
            problems.append("Date of Survey is blank")
    except (ValueError, TypeError, OverflowError):
        survey = None
        problems.append(f"Date of Survey not a date: {get('survey_date')!r}")
    try:
        updated = to_timestamp(get("last_update_date"), tz)
        if updated is None:
            warnings.append("Last Updated Date is blank (an existing record would not be overwritten)")
    except (ValueError, TypeError, OverflowError):
        updated = None
        problems.append(f"Last Updated Date not a date: {get('last_update_date')!r}")

    report = []
    for name, (to_fix_col, fixed_col) in config.DISTRESSES.items():
        if to_fix_col not in cols and fixed_col not in cols:
            continue
        try:
            to_fix = to_number(row.get(cols.get(to_fix_col)))
            fixed = to_number(row.get(cols.get(fixed_col)))
        except (ValueError, TypeError):
            problems.append(f"{name}: not a number ({row.get(cols.get(to_fix_col))!r} / {row.get(cols.get(fixed_col))!r})")
            continue
        if to_fix is None and fixed is None:
            continue
        for label, x in (("identified", to_fix), ("rectified", fixed)):
            if x is not None and x < 0:
                problems.append(f"{name} {label} is negative ({x})")
        if to_fix is not None and fixed is not None and fixed > to_fix:
            warnings.append(f"{name}: rectified {fixed} > identified {to_fix}")
        report.append({"distress_name": name,
                       "lane_length_to_rectify_km": to_fix if to_fix is not None else 0,
                       "lane_length_rectified_km": fixed if fixed is not None else 0})
    if not report:
        problems.append("no distress values (all Identified / Rectified columns blank)")
    if problems:
        return None, problems, warnings

    rec = {"upc_id": upc,
           "survey_date": survey.isoformat(),
           "last_update_date": updated.isoformat() if updated else None,
           "stage": _text(get("stage")),
           "comparison_report": report}
    optional = {"length": _km_text, "nh_no": _text, "number_of_lanes": _text,
                "start_chainage_km": _text, "end_chainage_km": _text, "NSV_folder_link": _text}
    for field, fn in optional.items():
        try:
            v = fn(get(field))
        except (ValueError, TypeError):
            warnings.append(f"{field} not a number: {get(field)!r} (left out)")
            v = None
        if v is not None:
            rec[field] = v
    return rec, [], warnings
