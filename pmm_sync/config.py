"""Settings: database, PMM table, and how the DL dump columns map to the PMM API schema."""

import json
import os
from dataclasses import dataclass

from dotenv import load_dotenv

load_dotenv()

# ── DL dump columns → PMM API fields. Matched without case / spaces / punctuation. ─────────────────────
FIELDS = {
    "upc_id": ["UCC", "UPC", "UPC Code", "upc_id"],
    "survey_date": ["Date of Survey", "Survey Date", "survey_date"],
    "last_update_date": ["Last Updated Date", "Last Update Date", "last_update_date"],
    "stage": ["Status", "Stage", "PMM Stage"],
    "length": ["Project Length", "Length", "length_km"],
    "nh_no": ["NH No", "NH Number", "nh_no"],
    "number_of_lanes": ["Number of Lanes", "No. of Lanes", "number_of_lanes"],
    "start_chainage_km": ["Start Chainage", "start_chainage_km"],
    "end_chainage_km": ["End Chainage", "end_chainage_km"],
    "NSV_folder_link": ["NSV Folder Link", "nsv_folder_link"],
}

# comparison_report: distress name in the API → (dump column "to rectify", dump column "rectified")
DISTRESSES = {
    "Roughness": ("Roughness Identified", "Roughness Rectified"),
    "Rutting": ("Rutting Identified", "Rutting Rectified"),
    "Cracks": ("Cracks Identified", "Cracks Rectified"),
    "All Distress": ("All Distress Identified", "All Distress Rectified"),
    "Potholes": ("Potholes (Count) Identified", "Potholes (Count) Rectified"),
}

# API field → column of the PMM table (payload holds the full API record anyway)
TABLE_COLUMNS = {
    "upc_id": "upc",
    "survey_date": "survey_date",
    "last_update_date": "last_update_date",
    "stage": "pmm_stage",
    "length": "length_km",
    "nh_no": "nh_no",
    "number_of_lanes": "number_of_lanes",
    "start_chainage_km": "start_chainage",
    "end_chainage_km": "end_chainage",
    "NSV_folder_link": "nsv_folder_link",
    "comparison_report": "comparison_report",
}
# Never written by this tool: the "apply to DLM defects" step owns them
NOT_TOUCHED = {"last_applied_at", "last_apply_result"}

# Table columns the dump does not have, filled from the application: API field → .env setting, default.
# Value "master.<column>" (master_upc_project) or "survey.<column>" (the matched survey schedule row);
# blank = not filled. A value the dump has always wins.
FILL_DEFAULTS = {
    "nh_no": ("FILL_NH_NO", "master.nh_number"),
    "number_of_lanes": ("FILL_NUMBER_OF_LANES", "master.number_of_lanes"),
    "start_chainage_km": ("FILL_START_CHAINAGE", "master.chainage_from_km"),
    "end_chainage_km": ("FILL_END_CHAINAGE", "master.chainage_to_km"),
    "NSV_folder_link": ("FILL_NSV_FOLDER_LINK", ""),
    "length": ("FILL_LENGTH", "master.length_km"),
}


@dataclass
class LookupSettings:
    survey_table: str
    survey_upc_col: str
    survey_date_col: str
    status_priority: list
    master_table: str
    fill: dict          # API field → ("master" | "survey", column)
    date_tolerance_days: int
    overrides_path: str
    defect_check: bool      # only UPCs that have rows in DEFECT_TABLE
    defect_table: str
    defect_upc_col: str


def _on(name: str, default: str) -> bool:
    v = os.getenv(name, default).strip().lower()
    if v in ("1", "true", "yes", "on"):
        return True
    if v in ("0", "false", "no", "off", ""):
        return False
    raise ValueError(f"{name}={v!r}: use true or false")


def lookups() -> LookupSettings:
    tol = os.getenv("SURVEY_DATE_TOLERANCE_DAYS", "3").strip() or "0"
    if not tol.isdigit():
        raise ValueError(f"SURVEY_DATE_TOLERANCE_DAYS={tol!r}: use a whole number of days (0 = exact date only)")
    fill = {}
    for field, (env, default) in FILL_DEFAULTS.items():
        v = os.getenv(env, default).strip()
        if not v:
            continue
        src, _, col = v.partition(".")
        if src not in ("master", "survey") or not col:
            raise ValueError(f"{env}={v!r}: use master.<column>, survey.<column>, or leave blank")
        fill[field] = (src, col.strip())
    return LookupSettings(
        survey_table=os.getenv("SURVEY_TABLE", "wfm_survey_schedule").strip(),
        survey_upc_col=os.getenv("SURVEY_UPC_COLUMN", "upc").strip(),
        survey_date_col=os.getenv("SURVEY_DATE_COLUMN", "actual_survey_date").strip(),
        status_priority=[x.strip() for x in os.getenv("SURVEY_STATUS_PRIORITY", "Survey Final Approved").split(",")
                         if x.strip()],
        master_table=os.getenv("UPC_MASTER_TABLE", "master_upc_project").strip(),
        fill=fill,
        date_tolerance_days=int(tol),
        overrides_path=os.getenv("SURVEY_OVERRIDES", "").strip(),
        defect_check=_on("REQUIRE_DEFECT_UPC", "true"),
        defect_table=os.getenv("DEFECT_TABLE", "dlm_defect_case").strip(),
        defect_upc_col=os.getenv("DEFECT_UPC_COLUMN", "upc").strip(),
    )


@dataclass
class Settings:
    host: str
    port: int
    name: str
    user: str
    password: str
    schema: str
    table: str
    source: str
    output: str
    region: str
    dump_tz: str


def _secret_password(secret_name: str, region: str) -> str:
    import boto3
    value = boto3.client("secretsmanager", region_name=region).get_secret_value(SecretId=secret_name)["SecretString"]
    try:
        return json.loads(value)["password"]
    except (json.JSONDecodeError, KeyError, TypeError):
        return value


def load(db=None, table=None, source=None, output=None) -> Settings:
    region = os.getenv("AWS_REGION", "ap-south-1")
    secret = os.getenv("DB_SECRET_NAME", "").strip()
    s = Settings(
        host=os.getenv("DB_HOST", "localhost"),
        port=int(os.getenv("DB_PORT", "5432")),
        name=(db or os.getenv("DB_NAME", "")).strip(),
        user=os.getenv("DB_USER", ""),
        password="",
        schema=os.getenv("DB_SCHEMA", "public").strip(),
        table=(table or os.getenv("PMM_TABLE", "")).strip(),
        source=(source or os.getenv("DL_PMM_PATH", "")).strip(),
        output=(output or os.getenv("OUTPUT_S3_ROOT", "")).strip(),
        region=region,
        dump_tz=os.getenv("DUMP_TIMEZONE", "+05:30").strip(),
    )
    s.password = _secret_password(secret, region) if secret else os.getenv("DB_PASSWORD", "")
    return s
