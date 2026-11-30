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

`payload` holds the whole API record. S.No., RO Name, PIU Name, Project Name, Remarks and Lane Length
Surveyed are not loaded (no column for them). The mapping is in `pmm_sync/config.py`; column names are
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

`reports/<time>_<db>/`: `summary.txt`, `plan.csv` (action and reason per record), `rejected.csv`,
`warnings.csv`. Exit code: 0 ok, 1 rejected rows or push failed, 2 cannot read the dump / connect /
table missing.
