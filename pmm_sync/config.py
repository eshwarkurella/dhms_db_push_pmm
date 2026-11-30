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
