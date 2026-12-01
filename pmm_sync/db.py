"""The PMM table: its columns, the existing record of each UPC + survey date, and the upsert."""

import json
import uuid
from datetime import date, datetime

import psycopg2
from psycopg2 import sql
from psycopg2.extras import Json

from . import config

KEY = ("upc", "survey_date")


def connect(s):
    return psycopg2.connect(host=s.host, port=s.port, dbname=s.name, user=s.user, password=s.password)


def table_columns(cur, schema, table) -> dict:
    """{column: (data_type, has_default)}; empty when the table does not exist."""
    cur.execute("""SELECT column_name, data_type, column_default IS NOT NULL
                   FROM information_schema.columns WHERE table_schema = %s AND table_name = %s
                   ORDER BY ordinal_position""", (schema, table))
    return {r[0]: (r[1], r[2]) for r in cur.fetchall()}


def upc_key(v) -> str:
    return "".join(ch for ch in str(v or "").lower() if ch.isalnum())


def _date_key(v) -> str | None:
    if v is None:
        return None
    if isinstance(v, datetime):
        return v.date().isoformat()
    if isinstance(v, date):
        return v.isoformat()
    from .dump import to_date
    try:
        return to_date(v).isoformat()
    except (ValueError, TypeError):
        return str(v)


def existing_rows(cur, schema, table, cols) -> dict:
    """{(upc key, survey date ISO): row dict} of the PMM table."""
    want = [c for c in ("id", "upc", "survey_date", "last_update_date", "payload", "pmm_stage") if c in cols]
    cur.execute(sql.SQL("SELECT {} FROM {}").format(sql.SQL(", ").join(map(sql.Identifier, want)),
                                                   sql.Identifier(schema, table)))
    out = {}
    for r in cur.fetchall():
        row = dict(zip(want, r))
        out.setdefault((upc_key(row["upc"]), _date_key(row["survey_date"])), []).append(row)
    return out


def _value(v, data_type):
    """API value → what psycopg2 sends for the column type."""
    if v is None:
        return None
    t = (data_type or "").lower()
    if t in ("json", "jsonb"):
        return Json(v)
    if t in ("smallint", "integer", "bigint"):
        return int(round(float(v)))
    if t in ("numeric", "real", "double precision", "decimal"):
        if isinstance(v, str) and "+" in v:                # chainage '199+190' into a numeric column → 199.19
            km, _, m = v.partition("+")
            return float(km) + float(m) / 1000
        return float(v)
    if t == "date":
        return date.fromisoformat(str(v)[:10])
    if t.startswith("timestamp"):
        return datetime.fromisoformat(v) if isinstance(v, str) else v
    if isinstance(v, (dict, list)):
        return json.dumps(v)
    return str(v)


def row_values(rec: dict, cols: dict) -> dict:
    """Table column → value for a record (only columns the table has; payload = the full API record)."""
    vals = {}
    for field, col in config.TABLE_COLUMNS.items():
        if col in cols and col not in config.NOT_TOUCHED:
            vals[col] = _value(rec.get(field), cols[col][0])
    if "payload" in cols:
        vals["payload"] = _value(rec, cols["payload"][0])
    return vals


def plan(records, existing) -> list:
    """For each record: (action, reason, existing row or None). Race rule: the newer last_update_date wins."""
    out = []
    for rec in records:
        rows = existing.get((upc_key(rec["upc_id"]), rec["survey_date"]), [])
        if not rows:
            out.append(("insert", "new UPC + survey date", None))
            continue
        if len(rows) > 1:
            out.append(("skip", f"{len(rows)} rows already in the table for this UPC + survey date", rows[0]))
            continue
        row = rows[0]
        new = datetime.fromisoformat(rec["last_update_date"]) if rec["last_update_date"] else None
        old = row.get("last_update_date")
        if isinstance(old, str):
            old = datetime.fromisoformat(old)
        if new is None:
            out.append(("skip", "dump has no Last Updated Date; table record kept", row))
        elif old is None or new > old:
            out.append(("update", f"dump newer ({new.isoformat()} > {old.isoformat() if old else 'none'})", row))
        elif new < old:
            out.append(("skip", f"table newer ({old.isoformat()} > {new.isoformat()}); table record kept", row))
        elif (row.get("payload") or {}) == rec:
            out.append(("unchanged", "same last update date and same data", row))
        else:
            out.append(("update", "same last update date but different data", row))
    return out


def reason_kind(reason: str) -> str:
    return "older" if reason.startswith("table newer") else "other"


def apply(conn, s, cols, records, actions) -> dict:
    """Writes inserts / updates in ONE transaction (rolled back on any error). Returns counts."""
    t = sql.Identifier(s.schema, s.table)
    now = datetime.now().astimezone()
    done = {"insert": 0, "update": 0, "received": 0}
    with conn.cursor() as cur:
        for rec, (action, _, row) in zip(records, actions):
            vals = row_values(rec, cols)
            if action == "insert":
                if "id" in cols and not cols["id"][1]:
                    vals["id"] = _value(str(uuid.uuid4()), cols["id"][0])
                for c in ("first_received_at", "last_received_at", "created_at", "updated_at"):
                    if c in cols:
                        vals[c] = now
                names = list(vals)
                cur.execute(sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
                    t, sql.SQL(", ").join(map(sql.Identifier, names)), sql.SQL(", ").join(sql.Placeholder() * len(names))),
                    [vals[n] for n in names])
                done["insert"] += 1
            elif action == "update":
                for c in ("last_received_at", "updated_at"):
                    if c in cols:
                        vals[c] = now
                names = list(vals)
                cur.execute(sql.SQL("UPDATE {} SET {} WHERE {} = %s").format(
                    t, sql.SQL(", ").join(sql.SQL("{} = %s").format(sql.Identifier(n)) for n in names),
                    sql.Identifier("id")), [vals[n] for n in names] + [row["id"]])
                done["update"] += 1
            elif (action == "unchanged" or (action == "skip" and reason_kind(_) == "older")) \
                    and row is not None and "last_received_at" in cols and "id" in row:
                cur.execute(sql.SQL("UPDATE {} SET last_received_at = %s WHERE id = %s").format(t), [now, row["id"]])
                done["received"] += 1
    return done
