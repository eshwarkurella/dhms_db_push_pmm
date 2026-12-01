"""Application lookups for the PMM records, read from the DHMS database in the same run:

1. Survey check: a PMM record is pushed only when the application has the survey, i.e. an active row in the
   survey schedule (SURVEY_TABLE, default wfm_survey_schedule) for the same UPC, found in this order:
     a. the override file (SURVEY_OVERRIDES) pins UPC + PMM survey date to a schedule id;
     b. the same actual survey date;
     c. a survey date within ± SURVEY_DATE_TOLERANCE_DAYS (default 3), only when exactly one survey date of
        that UPC is in the window (two or more = ambiguous = not matched).
   Several schedule rows for one UPC + date: SURVEY_STATUS_PRIORITY first (default Survey Final Approved),
   then the latest updated_at. The stored survey_date stays the PMM date.
2. UPC resolution: a dump UCC that is not a main UPC but is listed in master_upc_project.alternate_upcs of
   exactly one project is read as that project's UPC.
3. Fill: the table columns the dump does not have are filled from the UPC master (or the survey row), as
   configured in FILL_* (see config.py). A value the dump has always wins.
"""

import re
from datetime import date, datetime

from psycopg2 import sql

from . import config
from .db import upc_key


def _date_iso(v):
    if v is None or str(v).strip() == "":
        return None
    if isinstance(v, datetime):
        return v.date().isoformat()
    if isinstance(v, date):
        return v.isoformat()
    return str(v).strip()[:10]


def _columns(cur, schema, table) -> set:
    cur.execute("SELECT column_name FROM information_schema.columns WHERE table_schema = %s AND table_name = %s",
                (schema, table))
    return {r[0] for r in cur.fetchall()}


def _select(cur, schema, table, cols, where=None):
    q = sql.SQL("SELECT {} FROM {}").format(sql.SQL(", ").join(map(sql.Identifier, cols)), sql.Identifier(schema, table))
    if where:
        q = q + sql.SQL(" WHERE ") + sql.SQL(where)
    cur.execute(q)
    return [dict(zip(cols, r)) for r in cur.fetchall()]


class Lookups:
    def __init__(self, cur, schema, lk: "config.LookupSettings"):
        self.lk = lk

        # ── survey schedule ────────────────────────────────────────────────────────────────────────
        have = _columns(cur, schema, lk.survey_table)
        if not have:
            raise LookupError(f"survey table {schema}.{lk.survey_table} not found")
        need = ["id", lk.survey_upc_col, lk.survey_date_col]
        missing = [c for c in need if c not in have]
        if missing:
            raise LookupError(f"survey table {lk.survey_table} has no column(s) {missing}")
        fill_cols = [c for src, c in lk.fill.values() if src == "survey" and c in have]
        extra = [c for c in ("current_status", "updated_at", "survey_cycle", "survey_phase", "schedule_name")
                 if c in have]
        where = []
        if "is_active" in have:
            where.append("is_active IS TRUE")
        if "deleted_at" in have:
            where.append("deleted_at IS NULL")
        rows = _select(cur, schema, lk.survey_table, list(dict.fromkeys(need + extra + fill_cols)),
                       " AND ".join(where) or None)
        self.surveys, self.dates_by_upc, self.by_id = {}, {}, {}
        for r in rows:
            self.by_id[str(r["id"])] = r
            d = _date_iso(r[lk.survey_date_col])
            if d and r[lk.survey_upc_col]:
                self.surveys.setdefault((upc_key(r[lk.survey_upc_col]), d), []).append(r)
                self.dates_by_upc.setdefault(upc_key(r[lk.survey_upc_col]), set()).add(d)
        self.survey_rows = len(rows)
        self.overrides = self._read_overrides(lk.overrides_path) if lk.overrides_path else {}

        # ── defect UPCs (REQUIRE_DEFECT_UPC): only UPCs that have defect data in the application ─────────
        self.defect_upcs = None
        if lk.defect_check:
            have_d = _columns(cur, schema, lk.defect_table)
            if not have_d:
                raise LookupError(f"defect table {schema}.{lk.defect_table} not found "
                                  f"(set DEFECT_TABLE, or REQUIRE_DEFECT_UPC=false)")
            if lk.defect_upc_col not in have_d:
                raise LookupError(f"defect table {lk.defect_table} has no column {lk.defect_upc_col} "
                                  f"(set DEFECT_UPC_COLUMN; columns: {', '.join(sorted(have_d))})")
            cur.execute(sql.SQL("SELECT DISTINCT {} FROM {} WHERE {} IS NOT NULL").format(
                sql.Identifier(lk.defect_upc_col), sql.Identifier(schema, lk.defect_table),
                sql.Identifier(lk.defect_upc_col)))
            self.defect_upcs = {upc_key(r[0]) for r in cur.fetchall()}

        # ── UPC master ─────────────────────────────────────────────────────────────────────────────
        have_m = _columns(cur, schema, lk.master_table)
        if not have_m:
            raise LookupError(f"UPC master table {schema}.{lk.master_table} not found")
        if "upc" not in have_m:
            raise LookupError(f"UPC master table {lk.master_table} has no column upc")
        m_fill = [c for src, c in lk.fill.values() if src == "master"]
        bad = [c for c in m_fill if c not in have_m]
        if bad:
            raise LookupError(f"UPC master table {lk.master_table} has no column(s) {bad} (check FILL_* in .env)")
        bad = [c for src, c in lk.fill.values() if src == "survey" and c not in have]
        if bad:
            raise LookupError(f"survey table {lk.survey_table} has no column(s) {bad} (check FILL_* in .env)")
        m_cols = list(dict.fromkeys(["upc"] + (["alternate_upcs"] if "alternate_upcs" in have_m else []) + m_fill))
        where_m = "is_active IS TRUE" if "is_active" in have_m else None
        self.master = {}
        alt = {}
        for r in _select(cur, schema, lk.master_table, m_cols, where_m):
            self.master[upc_key(r["upc"])] = r
            for a in re.split(r"[,;]", r.get("alternate_upcs") or ""):
                if a.strip():
                    alt.setdefault(upc_key(a), set()).add(r["upc"])
        # an alternate UPC listed under several projects is ambiguous: not used
        self.alternates = {k: next(iter(v)) for k, v in alt.items() if len(v) == 1 and k not in self.master}

    def has_defects(self, upc: str) -> bool:
        """True when the defect check is off, or the UPC has rows in the defect table."""
        return self.defect_upcs is None or upc_key(upc) in self.defect_upcs

    def _read_overrides(self, path) -> dict:
        """Override file (csv / xlsx, local or s3): upc, pmm_survey_date, survey_schedule_id.
        {(upc key, PMM date ISO): schedule id}. Any bad line stops the run, so a wrong pin is never pushed."""
        from .dump import norm, read_file, to_date
        df = read_file(path)
        cols = {norm(c): c for c in df.columns}
        need = ["upc", "pmmsurveydate", "surveyscheduleid"]
        if any(n not in cols for n in need):
            raise LookupError(f"override file {path}: needs columns upc, pmm_survey_date, survey_schedule_id "
                              f"(has {list(df.columns)})")
        out, problems = {}, []
        for i, r in enumerate(df.to_dict("records")):
            upc, sid = str(r[cols["upc"]]).strip(), str(r[cols["surveyscheduleid"]]).strip()
            if not upc and not sid:
                continue
            line = f"override file line {i + 2}"
            try:
                d = to_date(r[cols["pmmsurveydate"]]).isoformat()
            except (ValueError, TypeError, AttributeError):
                problems.append(f"{line}: pmm_survey_date {r[cols['pmmsurveydate']]!r} is not a date")
                continue
            row = self.by_id.get(sid)
            if row is None:
                problems.append(f"{line}: survey_schedule_id {sid} is not an active row of {self.lk.survey_table}")
            elif upc_key(row[self.lk.survey_upc_col]) != upc_key(upc):
                problems.append(f"{line}: survey {sid} belongs to {row[self.lk.survey_upc_col]}, not {upc}")
            else:
                out[(upc_key(upc), d)] = sid
        if problems:
            raise LookupError("; ".join(problems))
        return out

    # ── per record ────────────────────────────────────────────────────────────────────────────────────
    def resolve_upc(self, upc: str) -> tuple[str, str | None]:
        """(UPC to use, note). A main UPC is kept as it is; an alternate becomes its project's main UPC."""
        k = upc_key(upc)
        if k in self.master:
            return self.master[k]["upc"], None
        if k in self.alternates:
            main = self.alternates[k]
            return main, f"UCC {upc} is an alternate UPC of {main}; stored as {main}"
        return upc, None

    def _best(self, rows):
        """Several schedule rows for one survey: SURVEY_STATUS_PRIORITY first, then the latest updated_at."""
        prio = {s.lower(): i for i, s in enumerate(self.lk.status_priority)}

        def rank(r):
            st = str(r.get("current_status") or "").lower()
            upd = r.get("updated_at")
            return (prio.get(st, len(prio)), -(upd.timestamp() if isinstance(upd, datetime) else 0))
        return sorted(rows, key=rank)[0]

    def survey(self, upc: str, survey_date: str) -> tuple[dict | None, dict]:
        """(chosen schedule row or None, info). info: method (override / exact / tolerance), app_date,
        candidates (schedule rows for that survey), note (warning text) or reason (why no survey)."""
        k = upc_key(upc)
        # 1. manual override file
        sid = self.overrides.get((k, survey_date))
        if sid:
            row = self.by_id[sid]
            return row, {"method": "override", "app_date": _date_iso(row[self.lk.survey_date_col]), "candidates": 1,
                         "note": f"survey matched by override file: PMM {survey_date} -> schedule {sid} "
                                 f"({_date_iso(row[self.lk.survey_date_col])})"}
        # 2. exact UPC + date
        rows = self.surveys.get((k, survey_date), [])
        if rows:
            return self._best(rows), {"method": "exact", "app_date": survey_date, "candidates": len(rows), "note": None}
        # 3. same UPC within ± SURVEY_DATE_TOLERANCE_DAYS, only when exactly one survey date is in the window
        pmm = date.fromisoformat(survey_date)
        dates = sorted(self.dates_by_upc.get(k, ()))
        tol = self.lk.date_tolerance_days
        near = [d for d in dates if abs((date.fromisoformat(d) - pmm).days) <= tol] if tol > 0 else []
        if len(near) == 1:
            d = near[0]
            rows = self.surveys[(k, d)]
            diff = (date.fromisoformat(d) - pmm).days
            return self._best(rows), {"method": "tolerance", "app_date": d, "candidates": len(rows),
                                      "note": f"survey date differs by {diff:+d} day(s): PMM {survey_date}, app {d}"}
        if not dates:
            reason = f"UPC has no active survey with an {self.lk.survey_date_col} in {self.lk.survey_table}"
        elif near:
            reason = f"{len(near)} surveys within ±{tol} days ({', '.join(near)}): ambiguous, add it to the override file"
        else:
            closest = min(dates, key=lambda d: abs((date.fromisoformat(d) - pmm).days))
            reason = (f"no survey on this date (±{tol} days); app survey dates for this UPC: {', '.join(dates)}"
                      f" (closest {closest}, {(date.fromisoformat(closest) - pmm).days:+d} days)")
        return None, {"method": None, "app_date": None, "candidates": 0, "reason": reason}

    def fill(self, rec: dict, survey_row: dict | None) -> tuple[dict, list]:
        """Adds the configured API fields the record does not have. Returns (sources used, warnings)."""
        m = self.master.get(upc_key(rec["upc_id"]))
        sources, warns = {}, []
        for field, (src, col) in self.lk.fill.items():
            if rec.get(field) not in (None, ""):
                sources[field] = "dump"
                continue
            row = m if src == "master" else survey_row
            v = row.get(col) if row else None
            v = _format(field, v)
            if v is None:
                continue
            rec[field] = v
            sources[field] = f"{src}.{col}"
        if m is None:
            warns.append(f"UPC {rec['upc_id']} not in {self.lk.master_table}: nothing filled from the master")
        return sources, warns


def _format(field: str, v):
    """Master value → the API record's text format. NH number is kept exactly as it is."""
    if v is None or str(v).strip() in ("", "nan", "None"):
        return None
    if field == "number_of_lanes":
        try:
            x = float(v)
            return str(int(x)) if x == int(x) else str(x)
        except (TypeError, ValueError):
            return str(v).strip()
    if field in ("start_chainage_km", "end_chainage_km"):
        return km_to_chainage(v)
    if field == "length":
        try:
            return f"{float(v):.3f}"
        except (TypeError, ValueError):
            return str(v).strip()
    return str(v).strip()


def km_to_chainage(v) -> str:
    """199.19 → '199+190' (the API's chainage format); text already like '777+000' is kept."""
    s = str(v).strip()
    if "+" in s:
        return s
    try:
        metres = round(float(s) * 1000)
    except ValueError:
        return s
    return f"{metres // 1000}+{metres % 1000:03d}"
