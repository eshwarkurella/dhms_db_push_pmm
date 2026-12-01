# dhms_db_push_pmm

Loads the **PMM** data that NHAI's Datalake dumps to S3 (until the PMM API is enabled) into the DHMS PMM
table, in the **PMM API schema**: one record per **UPC + survey date**.

It only loads the PMM records. It does **not** apply them to DLM defects: no defect is assigned or closed,
and `last_applied_at` / `last_apply_result` are never written.

## Setup

```
pip install -r requirements.txt
cp .env.example .env     # database, PMM_TABLE, DL_PMM_PATH (input), OUTPUT_S3_ROOT (output)
```

## Run

```
python push.py                                # dry run (nothing written)
python push.py --source s3://bucket/pmm/      # another dump: a file or a folder, local or s3
python push.py --db dhms_uat                  # another database
python push.py --apply                        # really write
python push.py --output s3://other/prefix     # another output bucket
python push.py --no-output                    # do not save the transformed records
```

## Input and output buckets

- **Input** `DL_PMM_PATH`: the NHAI Datalake dump (file or folder, s3 or local).
- **Output** `OUTPUT_S3_ROOT`: our bucket. **Every run, dry run included,** saves the transformed records:

```
<OUTPUT_S3_ROOT>/pmm/year=2026/month=11/day=30/pmm_records.json      {"request_id", "data": [PMM API records]}
                                              /pmm_records.parquet   one row per record, flat columns
                                              /pmm_records.csv       (roughness_to_rectify_km, ... + comparison_report JSON)
                                              /rejected.csv
                                              /no_survey.csv         survey not in the application (not pushed)
                                              /reports/<time>_<db>/  summary.txt, plan.csv, rejected.csv, warnings.csv
<OUTPUT_S3_ROOT>/pmm/latest/                  the same record files from the newest run
```

The run stops if `OUTPUT_S3_ROOT` is not set (use `--no-output` to skip saving on purpose). A failed
upload is reported and gives exit code 1; the database push is not undone by it.

## Dump → PMM API record

| DL dump column | API field | Table column |
|---|---|---|
| UCC | upc_id | upc |
| Date of Survey | survey_date | survey_date |
| Last Updated Date | last_update_date | last_update_date |
| Status | stage | pmm_stage |
| Project Length | length | length_km |
| All Distress / Roughness / Rutting / Cracks / Potholes (Count) — Identified | comparison_report[].lane_length_to_rectify_km | comparison_report |
| … — Rectified | comparison_report[].lane_length_rectified_km | comparison_report |

`payload` holds the whole API record, filled columns included. S.No., RO Name, PIU Name, Project Name,
Remarks and Lane Length Surveyed are not loaded (no column for them).

## Only surveys that are in the application

A record is pushed only when the application has its survey: an active row in `wfm_survey_schedule`
(`SURVEY_TABLE`) for the same UPC, found in this order:

1. **Override file** (`SURVEY_OVERRIDES`, optional): pins a UPC + PMM survey date to a survey, for cases a
   person has confirmed. CSV or Excel, local or s3, columns `upc, pmm_survey_date, survey_schedule_id`
   (other columns, e.g. a note, are ignored). A line whose survey id is not an active schedule row or
   belongs to another UPC **stops the run**, so a wrong pin is never pushed.
2. **Exact date:** `actual_survey_date` = Date of Survey.
3. **Within ± `SURVEY_DATE_TOLERANCE_DAYS`** (default 3; 0 = exact only): used only when exactly one survey
   date of that UPC is in the window. Two or more = ambiguous = not matched (add it to the override file).
   Logged in `warnings.csv` with both dates.

The stored `survey_date` stays the PMM date (it is the PMM key). `plan.csv` shows `survey_match`
(override / exact / tolerance), `app_survey_date` and `survey_schedule_id`. Records with no survey are
listed in `no_survey.csv` (report and output bucket) with the app's survey dates for that UPC and are never
pushed. When one survey date has several schedule rows, **Survey Final Approved**
(`SURVEY_STATUS_PRIORITY`) is used first, then the latest `updated_at`. A UCC that is not a main UPC but is listed in `master_upc_project.alternate_upcs` of exactly
one project is stored as that project's UPC (with a warning).

## Only UPCs with defect data (on / off)

With `REQUIRE_DEFECT_UPC=true` (default), a record whose survey is in the application is pushed only when
its UPC also has rows in `dlm_defect_case` (`DEFECT_TABLE`, column `DEFECT_UPC_COLUMN`, default `upc`).
The match is on the UPC only, not on the survey date or cycle. The other records are listed in
`no_defect_upc.csv` (report and output bucket) and never pushed. Set `REQUIRE_DEFECT_UPC=false` to switch
the check off. A missing table or column stops the run with a message.

## Columns the dump does not have

Filled from `master_upc_project` by UPC. A value the dump has always wins. The source of each is a
setting in `.env`, so it can be changed without touching the code: `master.<column>` (UPC master),
`survey.<column>` (the matched survey schedule row) or blank (not filled).

| Table column | Setting | Default source | Format |
|---|---|---|---|
| nh_no | `FILL_NH_NO` | master.nh_number | as it is (`44`, `NH-44`) |
| number_of_lanes | `FILL_NUMBER_OF_LANES` | master.number_of_lanes | `4.0` → `4` |
| start_chainage | `FILL_START_CHAINAGE` | master.chainage_from_km | km → `199+190` |
| end_chainage | `FILL_END_CHAINAGE` | master.chainage_to_km | km → `308+390` |
| length_km | `FILL_LENGTH` | master.length_km (only when the dump's Project Length is blank) | `51.463` |
| nsv_folder_link | `FILL_NSV_FOLDER_LINK` | blank (no source yet) | |

`plan.csv` shows each value and where it came from (`dump`, `master.<column>`, `survey.<column>` or `blank`). The mapping is in `pmm_sync/config.py`; column names are
matched without case, spaces or punctuation. Dates: day first (`09-09-2026`), ISO, or Excel serial; a
timestamp without timezone is taken as `DUMP_TIMEZONE` (default +05:30).

## Rules

- A row is **rejected** (with the reason) when UCC or Date of Survey is blank / not a date, a value is not a
  number or negative, or every distress value is blank. The other rows are still loaded.
- **Warning** (still loaded): rectified > identified, blank Last Updated Date, dropped dump duplicates.
- Same UPC + survey date twice in the dump: the newest Last Updated Date is kept.
- Against the table (race rule, newer `last_update_date` wins):
  - **insert**: new UPC + survey date (`id`, `first_received_at`, `last_received_at`, `created_at`, `updated_at` set)
  - **update**: dump newer, or same date with different data (`last_received_at`, `updated_at` refreshed;
    `id`, `first_received_at`, `created_at` kept)
  - **skip**: table newer (only `last_received_at` refreshed), no Last Updated Date, or several table rows
    for the key
  - **unchanged**: same date and same data (only `last_received_at` refreshed)
- `--apply` writes everything in **one transaction**; any error rolls it all back.

## Report

`reports/<time>_<db>/`: `summary.txt`, `plan.csv` (action, reason, matched survey and filled values per
record), `rejected.csv`, `no_survey.csv`, `warnings.csv`. Exit code: 0 ok, 1 rejected rows or push failed, 2 cannot read the dump / connect /
table missing.
