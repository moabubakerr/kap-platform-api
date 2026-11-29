"""Index definitions.

  {
    "name": "rimal_facilities",                     # what agents pass as `index`
    "description": "Hospitals and clinics …",        # told to agents
    "table": "public.facilities",
    "key": "facility_id",
    "fields": [{"name": "beds", "label": "Beds", "searchable": false, "filterable": true, "retrievable": true}, …],
    "filters": [{"column": "is_operational", "op": "is_true"}]   # rows that are indexed (as in column mappings)
  }

Only text columns can be searchable. A field's `kind` (text, number, date, bool) comes from the column
type and decides how filters compare it. Identifiers are quoted and checked against the table's real
columns; filter values go to the source as parameters.
"""
from __future__ import annotations

import re
from typing import Any, Iterable, Mapping

from ..pgsource.mapping import BOOL_TYPES, DATE_TYPES, NUMERIC_TYPES, TEXT_TYPES, check_filters, normalize_filters, quote_ident, where_clause

NAME = re.compile(r"^[a-z][a-z0-9_]{2,40}$")
TABLE = re.compile(r"^[^.\s]+\.[^.\s]+$")
MAX_FIELDS = 60


def kind_of(pg_type: str) -> str:
    t = (pg_type or "").lower()
    if t in TEXT_TYPES:
        return "text"
    if t in NUMERIC_TYPES:
        return "number"
    if t in DATE_TYPES:
        return "date"
    if t in BOOL_TYPES:
        return "bool"
    return "other"


def label_of(name: str) -> str:
    return name.replace("_", " ").strip().capitalize()


def suggest(columns: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Default attributes from the column types: text is searchable and filterable, other types filterable;
    everything is returned to the agent."""
    out = []
    for c in columns:
        k = kind_of(c["type"])
        if k == "other":
            continue
        out.append({"name": c["name"], "label": label_of(c["name"]), "kind": k, "searchable": k == "text", "filterable": True, "retrievable": True})
    return out


def normalize(raw: Any) -> tuple[dict[str, Any] | None, list[str]]:
    """Shape checks of a definition (columns are checked separately against the table)."""
    p: list[str] = []
    if not isinstance(raw, Mapping):
        return None, ["the index definition must be an object"]
    out: dict[str, Any] = {}
    name = str(raw.get("name") or "").strip()
    if not NAME.match(name):
        p.append("name: lower-case letters, digits and underscores, 3–41 characters, starting with a letter")
    out["name"] = name
    out["description"] = str(raw.get("description") or "").strip()[:1000]
    table = str(raw.get("table") or "").strip()
    if not TABLE.match(table):
        p.append("table: choose a table as schema.name")
    out["table"] = table
    key = str(raw.get("key") or "").strip()
    if not key:
        p.append("key: choose the column that identifies a row")
    out["key"] = key
    fields = raw.get("fields")
    if not isinstance(fields, list) or not fields:
        p.append("fields: choose at least one field")
        fields = []
    if len(fields) > MAX_FIELDS:
        p.append(f"fields: at most {MAX_FIELDS}")
    seen: set[str] = set()
    clean = []
    for i, f in enumerate(fields, 1):
        if not isinstance(f, Mapping) or not str(f.get("name") or "").strip():
            p.append(f"fields: field {i} needs a column name")
            continue
        n = str(f["name"]).strip()
        if n in seen:
            p.append(f"fields: {n} is listed twice")
            continue
        seen.add(n)
        item = {
            "name": n,
            "label": str(f.get("label") or label_of(n)).strip()[:80],
            "searchable": bool(f.get("searchable")),
            "filterable": bool(f.get("filterable")),
            "retrievable": bool(f.get("retrievable", True)),
        }
        if not (item["searchable"] or item["filterable"] or item["retrievable"]):
            continue  # a field with no attribute is simply not indexed
        clean.append(item)
    if fields and not any(f["searchable"] for f in clean):
        p.append("fields: mark at least one text field as searchable")
    out["fields"] = clean
    out["filters"] = normalize_filters(raw.get("filters"), p) or []
    return (None, p) if p else (out, [])


def check(spec: Mapping[str, Any], columns: Iterable[Mapping[str, Any]]) -> tuple[dict[str, Any], list[str]]:
    """Columns exist and have usable types. Returns the spec with each field's `kind` set, and the problems."""
    types = {c["name"]: str(c["type"]).lower() for c in columns}
    p: list[str] = []
    if spec["key"] not in types:
        p.append(f'key: column "{spec["key"]}" does not exist in {spec["table"]}')
    fields = []
    for f in spec["fields"]:
        t = types.get(f["name"])
        if t is None:
            p.append(f'fields: column "{f["name"]}" does not exist in {spec["table"]}')
            continue
        k = kind_of(t)
        if f["searchable"] and k != "text":
            p.append(f'fields: {f["name"]} is {t}; only text columns can be searchable')
        fields.append({**f, "kind": k})
    p += check_filters(spec["table"], spec["filters"], types)
    return {**spec, "fields": fields}, p


def read_sql(spec: Mapping[str, Any]) -> tuple[str, list[Any]]:
    """SELECT of the key and the fields, with the row filters as parameters, ordered by the key."""
    schema, table = spec["table"].split(".", 1)
    cols = [f"{quote_ident(spec['key'])}::text as __key"] + [quote_ident(f["name"]) for f in spec["fields"]]
    args: list[Any] = []
    where = where_clause(spec["filters"], args)
    sql = f"select {', '.join(cols)}\n  from {quote_ident(schema)}.{quote_ident(table)}{where}\n order by 1"
    return sql, args
