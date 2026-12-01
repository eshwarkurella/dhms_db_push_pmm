"""Application lookups for the PMM records, read from the DHMS database in the same run:

1. Survey check: a PMM record is pushed only when the application has the survey, i.e. a row in the survey
   schedule (SURVEY_TABLE, default wfm_survey_schedule) with the same UPC and actual survey date.
   Several schedule rows for one UPC + date: SURVEY_STATUS_PRIORITY first (default Survey Final Approved),
   then the latest updated_at.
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
        self.surveys = {}
        for r in rows:
            d = _date_iso(r[lk.survey_date_col])
            if d and r[lk.survey_upc_col]:
                self.surveys.setdefault((upc_key(r[lk.survey_upc_col]), d), []).append(r)
        self.survey_rows = len(rows)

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

    def survey(self, upc: str, survey_date: str):
        """(chosen schedule row or None, number of candidate rows)."""
        rows = self.surveys.get((upc_key(upc), survey_date), [])
        if not rows:
            return None, 0
        prio = {s.lower(): i for i, s in enumerate(self.lk.status_priority)}

        def rank(r):
            st = str(r.get("current_status") or "").lower()
            upd = r.get("updated_at")
            return (prio.get(st, len(prio)), -(upd.timestamp() if isinstance(upd, datetime) else 0))
        return sorted(rows, key=rank)[0], len(rows)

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
