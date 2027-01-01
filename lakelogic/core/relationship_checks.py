"""Checks that follow from a relationship people agreed: one definition for Core and LakeLogic.

A domain file (``_domain.yaml``) can say how two concepts relate, how their datasets join, and which
checks a person approved (OLC ``BusinessRelationship``)::

    relationships:
      - from: Order
        verb: includes
        to: Order line
        cardinality: one_to_many
        at_least_one: true
        join:
          from: {dataset: silver_orders, column: order_id}
          to: {dataset: silver_order_lines, column: order_id}
        checks: [to_exists, from_has_one]

``to_exists``     every order line belongs to a real order (counted per line);
``from_has_one``  every order has at least one line (counted per order);
``only_one``      no order has more than one invoice (counted per order).

They run after BOTH datasets have loaded, and they only report: no row is quarantined by one. A row
rule cannot do this, because it runs while its own table loads and the other side may not be there.

An empty joining column is not a broken link. A check that read nothing never passes, and one side
with no rows at all is said as that, not as every record of the other being wrong.

Counts only: no value leaves the platform. ``failing_keys_sql`` is for a person to run there.
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Tuple

from lakelogic.core import changes
from lakelogic.core.business_map import _contract_name, _norm
from lakelogic.core.shared_definitions import own_names, plain_name

CHECKS = ("to_exists", "from_has_one", "only_one")
PASSED, FAILED, WAITING, COULD_NOT_RUN = "passed", "failed", "waiting", "could_not_run"
#: One side can change far less often than the other (a list of products). After this long the check
#: runs with what is there, rather than wait for a load that is not due.
WAIT_HOURS = 24
LIMIT = 1000
_NAME = re.compile(r"^[A-Za-z_][\w$]*$")


def _text(value: Any) -> str:
    return str(value or "").strip()


def suggested(rel: Mapping[str, Any]) -> List[str]:
    """The checks that follow from what the relationship states. Fixed rules, no guess: many to many
    and unknown suggest nothing, and many to one is stated from its other side first."""
    card = _text(rel.get("cardinality"))
    if card not in ("one_to_many", "one_to_one"):
        return []
    out = ["to_exists"]
    if rel.get("at_least_one") is True:
        out.append("from_has_one")
    if card == "one_to_one":
        out.append("only_one")
    return out


def in_words(rel: Mapping[str, Any], check: str) -> str:
    """One check as a sentence a business person can agree with."""
    a, b = _text(rel.get("from")), _text(rel.get("to"))
    return {
        "to_exists": f"Every {b} belongs to a real {a}",
        "from_has_one": f"Every {a} has at least one {b}",
        "only_one": f"No {a} has more than one {b}",
    }[check]


def columns_of(end: Mapping[str, Any]) -> List[str]:
    """The joining columns of one side: ``column`` is one name, or a list when the key has several."""
    said = end.get("column")
    return [_text(c) for c in (said if isinstance(said, (list, tuple)) else [said]) if _text(c)]


def _column(names: List[str]) -> Any:
    return names[0] if len(names) == 1 else names


def join_of(rel: Mapping[str, Any]) -> Optional[Dict[str, Dict[str, Any]]]:
    """``{"from": {dataset, column}, "to": {...}}`` when the relationship names both sides in full,
    with as many columns on each."""
    join = rel.get("join")
    if not isinstance(join, Mapping):
        return None
    out = {}
    for side in ("from", "to"):
        end = join.get(side)
        if not isinstance(end, Mapping) or not _text(end.get("dataset")) or not columns_of(end):
            return None
        out[side] = {"dataset": _text(end["dataset"]), "column": _column(columns_of(end))}
    return out if len(columns_of(out["from"])) == len(columns_of(out["to"])) else None


def _doc_fields(doc: Mapping[str, Any]) -> Dict[str, str]:
    model = doc.get("model") if isinstance(doc.get("model"), Mapping) else {}
    fields = model.get("fields") if isinstance(model.get("fields"), list) else []
    return {str(f["name"]).lower(): str(f["name"]) for f in fields if isinstance(f, Mapping) and f.get("name")}


def dataset_of(doc: Mapping[str, Any]) -> str:
    """The name a relationship gives a contract's dataset."""
    info = doc.get("info") if isinstance(doc.get("info"), Mapping) else {}
    name = plain_name(doc.get("dataset") or info.get("table_name") or info.get("title") or "", doc)
    return name.replace("`", "").replace('"', "").rsplit(".", 1)[-1].strip()


def _layer(doc: Mapping[str, Any]) -> str:
    info = doc.get("info") if isinstance(doc.get("info"), Mapping) else {}
    said = _text(info.get("target_layer")).lower()
    return said or next((x for x in ("bronze", "silver", "gold") if dataset_of(doc).lower().startswith(x)), "")


def possible_ends(
    rel: Mapping[str, Any],
    contracts: Iterable[Mapping[str, Any]],
    entities: Iterable[Mapping[str, Any]] = (),
) -> Dict[str, List[Dict[str, str]]]:
    """The datasets that could stand for each side, best first, for a person to confirm: contracts of
    that concept that hold the joining column. ``entities``: the concepts of the business map
    (``derive_business_map``), which knows a concept's contracts from their keys; most contracts
    never write ``entity``. The column is the one stated (``x-columns``, as LakeLogic wrote it before
    ``join``), else a column both sides have. When the ``from`` side is known by several columns and
    the other holds them all, the whole key is offered first: part of a key joins the wrong rows."""
    docs = [d for d in contracts if isinstance(d, Mapping)]
    stated = rel.get("x-columns") if isinstance(rel.get("x-columns"), Mapping) else {}
    columns = {_norm(str(k)): _text(v) for k, v in stated.items()}
    names = {side: _text(rel.get(side)) for side in ("from", "to")}
    held: Dict[str, set] = {}
    for e in entities:
        # The contracts OF the concept; only when there is none, those that merely carry its key.
        own = (
            [c.get("name") if isinstance(c, Mapping) else c for c in e.get("contracts") or []] or e.get("held_in") or []
        )
        for n in [e.get("name"), *(e.get("also_called") or [])]:
            held.setdefault(_norm(_text(n)), set()).update(str(c) for c in own)

    def is_of(doc: Mapping[str, Any], concept: str) -> bool:
        return _norm(_text(doc.get("entity"))) == concept or _contract_name(dict(doc), 0) in held.get(concept, ())

    of = {side: [d for d in docs if is_of(d, _norm(names[side]))] for side in names}
    whole = []
    for d in of["from"]:
        key, have = _primary_key(d), _doc_fields(d)
        want = columns.get(_norm(names["from"]))
        if len(key) > 1 and all(k in have for k in key) and (not want or want.lower() in key) and key not in whole:
            if any(all(k in _doc_fields(t) for k in key) for t in of["to"]):
                whole.append(key)
    out: Dict[str, List[Dict[str, Any]]] = {}
    rank = {"silver": 0, "gold": 1, "bronze": 2}
    for side, other in (("from", "to"), ("to", "from")):
        want = columns.get(_norm(names[side]))
        there = [set(_doc_fields(d)) for d in of[other]]
        ends = []
        for d in sorted(of[side], key=lambda d: (_further(d, names[side]), rank.get(_layer(d), 3), dataset_of(d))):
            have = _doc_fields(d)
            keys = [want.lower()] if want else [k for k in _keys(d) if any(k in t for t in there)]
            for k in whole:
                if all(c in have for c in k) and (side == "to" or _primary_key(d) == k):
                    ends.append({"dataset": dataset_of(d), "column": [have[c] for c in k], "layer": _layer(d)})
            ends += [{"dataset": dataset_of(d), "column": have[k], "layer": _layer(d)} for k in keys[:1] if k in have]
        out[side] = ends
    return out


def best_join(ends: Mapping[str, List[Mapping[str, Any]]]) -> Optional[Dict[str, Dict[str, Any]]]:
    """The join to suggest from ``possible_ends``: the first dataset of each side, on the widest key
    both hold."""
    if not ends.get("from") or not ends.get("to"):
        return None

    def pairs(a: List[Mapping[str, Any]], b: List[Mapping[str, Any]]) -> List[Tuple[Any, Any]]:
        # Same columns by name when there are several; one column each always pairs.
        def fits(f: Mapping[str, Any], t: Mapping[str, Any]) -> bool:
            x, y = columns_of(f), columns_of(t)
            return len(x) == len(y) and (len(x) == 1 or [c.lower() for c in x] == [c.lower() for c in y])

        return [(f, t) for f in a for t in b if fits(f, t)]

    first = {s: [e for e in ends[s] if e["dataset"] == ends[s][0]["dataset"]] for s in ("from", "to")}
    found = pairs(first["from"], first["to"]) or pairs(list(ends["from"]), list(ends["to"]))
    if not found:
        return None
    f, t = max(found, key=lambda p: len(columns_of(p[0])))  # the first of the widest
    return {s: {"dataset": e["dataset"], "column": e["column"]} for s, e in (("from", f), ("to", t))}


def _primary_key(doc: Mapping[str, Any]) -> List[str]:
    key = doc.get("primary_key")
    return [str(k).lower() for k in (key if isinstance(key, list) else [key]) if k]


def _further(doc: Mapping[str, Any], concept: str) -> int:
    """How far a dataset is from being the concept itself: 0 has one row for each (its own key is the
    concept's), 1 is named after it, 2 only mentions it. Trip is kept in completed trips, not in the
    telemetry that carries a trip number."""
    word = re.sub(r"[^a-z0-9]+", "_", concept.lower()).strip("_")
    if _primary_key(doc) == [f"{word}_id"]:
        return 0
    return 1 if word and word in dataset_of(doc).lower() else 2


def _keys(doc: Mapping[str, Any]) -> List[str]:
    own = _primary_key(doc)
    return own + [k for k in _doc_fields(doc) if k.endswith("_id") and k not in own]


# ── What engineers already check ─────────────────────────────────────────────


def _same(dataset: Any, wanted: str) -> bool:
    return _text(dataset).replace("`", "").replace('"', "").rsplit(".", 1)[-1].lower() == wanted.lower()


def _rules(doc: Mapping[str, Any]) -> List[Tuple[Dict[str, Any], Optional[str]]]:
    """Every rule of a contract, with the field it is written on."""
    quality = doc.get("quality") if isinstance(doc.get("quality"), Mapping) else {}
    out: List[Tuple[Dict[str, Any], Optional[str]]] = []
    for kind in ("row_rules", "dataset_rules"):
        rules = quality.get(kind)
        out += [(r, None) for r in (rules if isinstance(rules, list) else ()) if isinstance(r, dict)]
    model = doc.get("model") if isinstance(doc.get("model"), Mapping) else {}
    for f in model.get("fields") if isinstance(model.get("fields"), list) else ():
        rules = f.get("rules") if isinstance(f, Mapping) else None
        out += [(r, _text(f.get("name"))) for r in (rules if isinstance(rules, list) else ()) if isinstance(r, dict)]
    return out


def _links_to(doc: Mapping[str, Any], reference: Any) -> List[Any]:
    """The reference of a rule and what the contract's ``links`` says that name is."""
    links = doc.get("links") if isinstance(doc.get("links"), list) else []
    found = [reference]
    for link in links:
        if isinstance(link, Mapping) and _text(link.get("name")).lower() == _text(reference).lower():
            found += [link.get("table"), link.get("path"), link.get("dataset")]
    return found


def _is_unique_on(rule: Mapping[str, Any], columns: List[str]) -> bool:
    u = rule.get("unique")
    if isinstance(u, Mapping):
        u = u.get("field") or u.get("fields") or u.get("columns")
    cols = [str(c).lower() for c in (u if isinstance(u, list) else [u]) if c]
    return bool(cols) and sorted(cols) == sorted(c.lower() for c in columns)


def already_checked(rel: Mapping[str, Any], contracts: Iterable[Mapping[str, Any]]) -> Dict[str, Any]:
    """What the contracts already say about this relationship's two datasets.

    ``checked``: ``{check: {dataset, rule}}``, the built-in link or unique rule on the same tables and
    columns. ``maybe``: custom SQL naming both, for a person to read. ``disagrees``: a rule that says
    the opposite of the relationship. Nothing here changes a rule."""
    out: Dict[str, Any] = {"checked": {}, "maybe": [], "disagrees": []}
    join = join_of(rel)
    if join is None:
        return out
    a, b = join["from"], join["to"]
    for doc in contracts:
        if not isinstance(doc, Mapping):
            continue
        names = own_names(doc) | {dataset_of(doc).lower()}
        here = "to" if b["dataset"].lower() in names else "from" if a["dataset"].lower() in names else None
        if here is None:
            continue
        mine, other = (b, a) if here == "to" else (a, b)
        my_cols, other_cols = columns_of(mine), columns_of(other)
        on_key = " and ".join(my_cols)
        for rule, field in _rules(doc):
            name = _text(rule.get("name"))
            ri = rule.get("referential_integrity")
            if isinstance(ri, Mapping):
                on = _text(ri.get("field") or field).lower()
                if (
                    # The built-in link rule joins on one column: on part of a key it is another check.
                    [on] == [c.lower() for c in my_cols]
                    and _text(ri.get("key") or ri.get("field") or field).lower() == other_cols[0].lower()
                    and any(_same(r, other["dataset"]) for r in _links_to(doc, ri.get("reference")))
                ):
                    said = _text(ri.get("name")) or name or f"{on}_referential_integrity"
                    check = "to_exists" if here == "to" else "from_has_one"
                    out["checked"].setdefault(check, {"dataset": dataset_of(doc), "rule": said})
                continue
            if here == "to" and _is_unique_on(rule, my_cols):
                found = {"dataset": dataset_of(doc), "rule": name or f"{'_'.join(my_cols)}_unique"}
                if _text(rel.get("cardinality")) == "one_to_one":
                    out["checked"].setdefault("only_one", found)
                elif _text(rel.get("cardinality")) == "one_to_many":
                    out["disagrees"].append(
                        {
                            **found,
                            "says": f"{on_key} is unique in {mine['dataset']}, so there is never more than one",
                        }
                    )
                continue
            sql = _text(rule.get("sql"))
            named = [
                other["dataset"],
                *[
                    _text(link.get("name"))
                    for link in (doc.get("links") if isinstance(doc.get("links"), list) else ())
                    if isinstance(link, Mapping)
                    and any(_same(link.get(k), other["dataset"]) for k in ("table", "path"))
                ],
            ]
            if sql and any(n and re.search(rf"(?<!\w){re.escape(n)}(?!\w)", sql, re.IGNORECASE) for n in named):
                out["maybe"].append({"dataset": dataset_of(doc), "rule": name, "sql": sql})
    return out


def status_of(rel: Mapping[str, Any], contracts: Iterable[Mapping[str, Any]] = ()) -> Dict[str, Any]:
    """``{"status", "checks", "maybe", "disagrees"}`` of one relationship: the one meaning of
    Checked. ``status``: checked | partly_checked | not_checked | nothing_to_check.

    Each check: ``{check, says, state}``, ``state`` one of ``approved`` (on the relationship),
    ``in_contract`` (a rule an engineer wrote, with ``rule``) or ``suggested``."""
    found = already_checked(rel, contracts)
    approved = [c for c in (rel.get("checks") if isinstance(rel.get("checks"), list) else ()) if c in CHECKS]
    follow = suggested(rel)
    checks = []
    for c in [c for c in CHECKS if c in follow or c in approved]:
        item: Dict[str, Any] = {"check": c, "says": in_words(rel, c), "state": "suggested"}
        if c in approved:
            item["state"] = "approved"
        elif c in found["checked"]:
            item.update(state="in_contract", rule=found["checked"][c])
        checks.append(item)
    held = sum(1 for c in checks if c["state"] != "suggested")
    status = (
        "nothing_to_check"
        if not checks
        else "checked"
        if held == len(checks)
        else "partly_checked"
        if held
        else "not_checked"
    )
    return {"status": status, "checks": checks, "maybe": found["maybe"], "disagrees": found["disagrees"]}


# ── Running them ─────────────────────────────────────────────────────────────


def _current_only(doc: Optional[Mapping[str, Any]]) -> str:
    """A table that keeps history holds one row per version: only today's rows are the thing itself."""
    m = doc.get("materialization") if isinstance(doc, Mapping) else None
    if not isinstance(m, Mapping) or _text(m.get("strategy")).lower() != "scd2":
        return ""
    scd2 = m.get("scd2") if isinstance(m.get("scd2"), Mapping) else {}
    flag = _text(scd2.get("current_flag_field")) or "is_current"
    return f"{flag} = TRUE" if _NAME.match(flag) else ""


def _parts(rel: Mapping[str, Any], tables: Mapping[str, str], docs: Mapping[str, Any]) -> Dict[str, Any]:
    join = join_of(rel)
    if join is None:
        raise ValueError("The relationship does not say which datasets and columns join.")
    out = {}
    for side in ("from", "to"):
        columns = columns_of(join[side])
        for column in columns:
            if not _NAME.match(column):
                raise ValueError(f"'{column}' is not a column name that can be checked.")
        current = _current_only(docs.get(side))
        out[side + "_cols"] = columns
        out[side] = tables[side]
        # A key with an empty part is not a broken link, as in a database foreign key.
        out[side + "_where"] = " AND ".join([f"{c} IS NOT NULL" for c in columns] + ([current] if current else []))
    return out


def _aliases(columns: List[str]) -> List[str]:
    return ["ll_key" + (str(i) if i > 1 else "") for i in range(1, len(columns) + 1)]


def _failing(p: Mapping[str, Any], check: str) -> str:
    """``SELECT ll_key, ll_key2 ..., ll_bad`` for everything the check judges."""
    names = _aliases(p["to_cols"])
    same = " AND ".join(f"t.{n} = f.{n}" for n in names)

    def picked(side: str) -> str:
        return ", ".join(f"{c} AS {n}" for c, n in zip(p[side + "_cols"], names))

    def shown(alias: str) -> str:
        return ", ".join(f"{alias}.{n} AS {n}" for n in names)

    def keys(side: str) -> str:
        return f"(SELECT DISTINCT {picked(side)} FROM {p[side]} WHERE {p[side + '_where']})"

    if check == "to_exists":
        return (
            f"SELECT {shown('t')}, CASE WHEN f.ll_key IS NULL THEN 1 ELSE 0 END AS ll_bad "
            f"FROM (SELECT {picked('to')} FROM {p['to']} WHERE {p['to_where']}) t "
            f"LEFT JOIN {keys('from')} f ON {same}"
        )
    if check == "from_has_one":
        return (
            f"SELECT {shown('f')}, CASE WHEN t.ll_key IS NULL THEN 1 ELSE 0 END AS ll_bad "
            f"FROM {keys('from')} f LEFT JOIN {keys('to')} t ON {same}"
        )
    if check == "only_one":
        return (
            f"SELECT {picked('to')}, CASE WHEN COUNT(*) > 1 THEN 1 ELSE 0 END AS ll_bad "
            f"FROM {p['to']} WHERE {p['to_where']} GROUP BY {', '.join(p['to_cols'])}"
        )
    raise ValueError(f"Unknown relationship check: {check}")


def check_sql(
    rel: Mapping[str, Any], check: str, tables: Mapping[str, str], docs: Optional[Mapping[str, Any]] = None
) -> str:
    """One row: how many were judged and how many fail. ``tables``: where ``from`` and ``to`` are."""
    judged = _failing(_parts(rel, tables, docs or {}), check)
    return f"SELECT COUNT(*) AS checked, SUM(ll_bad) AS failed FROM ({judged}) ll_checked"


def failing_keys_sql(
    rel: Mapping[str, Any], check: str, tables: Mapping[str, str], docs: Optional[Mapping[str, Any]] = None
) -> str:
    """The keys that fail, for a person to run on their own platform. Spark SQL, as rules are."""
    p = _parts(rel, tables, docs or {})
    cols = p["from_cols"] if check == "from_has_one" else p["to_cols"]
    picked = ", ".join(f"{n} AS {c}" for n, c in zip(_aliases(cols), cols))
    return (
        f"SELECT DISTINCT {picked} FROM ({_failing(p, check)}) ll_checked "
        f"WHERE ll_bad = 1 ORDER BY {', '.join(cols)} LIMIT {LIMIT}"
    )


def when_to_run(
    last: Optional[Mapping[str, Any]],
    moved: Mapping[str, Optional[bool]],
    names: Mapping[str, str],
    at: datetime,
) -> Dict[str, Any]:
    """Run, wait or keep the last result. Pure.

    ``moved``: has each side loaded since the last check; None when its platform cannot say, which
    never holds a check back."""
    if not last or not last.get("states"):
        return {"do": "run", "reason": "first check"}
    if last.get("status") == COULD_NOT_RUN:
        return {"do": "run", "reason": "the last check could not run"}
    behind = [side for side in ("from", "to") if moved[side] is False]
    if not behind:
        return {"do": "run", "reason": "both have loaded since the last check"}
    if len(behind) == 2:
        return {"do": "keep", "reason": "neither has loaded since the last check"}
    side, other = behind[0], "to" if behind[0] == "from" else "from"
    if moved[other] is None:
        return {"do": "run", "reason": f"{names[other]} cannot say when it last loaded"}
    since = _when(last.get("waiting_since")) or at
    if at - since >= timedelta(hours=WAIT_HOURS):
        return {
            "do": "run",
            "reason": f"{names[side]} has not loaded for {WAIT_HOURS} hours, so it was checked as it is",
        }
    return {"do": "wait", "reason": f"Waiting for {names[side]}", "waiting_since": since.isoformat()}


def _when(value: Any) -> Optional[datetime]:
    try:
        found = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return found if found.tzinfo else found.replace(tzinfo=timezone.utc)


def check_relationship(
    rel: Mapping[str, Any],
    executor: Any,
    tables: Mapping[str, str],
    *,
    docs: Optional[Mapping[str, Any]] = None,
    last: Optional[Mapping[str, Any]] = None,
    ways: Optional[Mapping[str, List[changes.Changes]]] = None,
    now: Optional[datetime] = None,
    checks: Optional[Iterable[str]] = None,
) -> Dict[str, Any]:
    """Run the approved checks of one relationship through ``executor`` (``aggregate_row(sql)``).

    ``tables``: ``{"from": table, "to": table}`` as the platform names them. ``docs``: their contracts,
    so a table that keeps history is read as it is today. ``last``: what this returned before, which
    is how it knows whether both sides have loaded since; without it the check runs. ``ways``: how a
    side says what changed, when the caller reads it itself.

    Returns ``{"results": [{check, says, status, checked, failed, reason}], "status", "reason",
    "checked_at", "states", "waiting_since"}``. Keep it, and pass it as ``last`` next time."""
    at = now or datetime.now(timezone.utc)
    wanted = [c for c in (checks if checks is not None else rel.get("checks") or []) if c in CHECKS]
    names = {side: _text(rel.get(side)) for side in ("from", "to")}
    said = sorted(wanted) + [str(join_of(rel))]
    if last and last.get("asked") != said:
        last = None  # other checks, or another join: the last result answers a different question
    states: Dict[str, Optional[Dict[str, Any]]] = {}
    moved: Dict[str, Optional[bool]] = {}
    before = (last or {}).get("states") or {}
    for side in ("from", "to"):
        of = ways[side] if ways is not None else changes.for_table(executor, tables[side])
        way, states[side], _why = changes.current(of)
        was = before.get(side)
        same_way = way is not None and was and was.get("kind") == way.kind
        moved[side] = way.since(was, states[side])["scope"] != "skip" if same_way else None
    step = when_to_run(last, moved, names, at)
    base = {"asked": said, "states": states, "checked_at": at.isoformat(), "waiting_since": None}

    def each(status: str, reason: str) -> List[Dict[str, Any]]:
        return [
            {"check": c, "says": in_words(rel, c), "status": status, "checked": None, "failed": None, "reason": reason}
            for c in wanted
        ]

    if step["do"] == "keep":
        return {**(last or {}), "reason": step["reason"]}
    if step["do"] == "wait":
        kept = {k: (last or {}).get(k) for k in ("states", "checked_at", "asked")}
        results = each(WAITING, step["reason"])
        # The last real answer stays beside "waiting": it was true of the data before this load.
        before_waiting = (last or {}).get("previous") or (last or {}).get("results")
        waiting = {"results": results, "status": WAITING, "previous": before_waiting}
        return {**kept, **waiting, "reason": step["reason"], "waiting_since": step["waiting_since"]}

    results = []
    for c in wanted:
        entry = {
            "check": c,
            "says": in_words(rel, c),
            "status": COULD_NOT_RUN,
            "checked": None,
            "failed": None,
            "reason": None,
        }
        try:
            row = executor.aggregate_row(check_sql(rel, c, tables, docs)) or {}
            row = {str(k).lower(): v for k, v in row.items()}
            checked = int(row.get("checked") or 0)
            entry["checked"] = checked
            if checked:
                failed = int(row.get("failed") or 0)
                other = {"to_exists": "from", "from_has_one": "to"}.get(c)
                if other and failed == checked and _is_empty(executor, _parts(rel, tables, docs or {}), other):
                    # Nothing can match a table with no rows: one empty table, not many bad records.
                    entry["reason"] = f"There is no {names[other]} to compare with: its dataset is empty"
                else:
                    entry.update(failed=failed, status=FAILED if failed else PASSED)
            else:
                entry["reason"] = f"There is no {names['from'] if c == 'from_has_one' else names['to']} to check"
        except Exception as exc:  # noqa: BLE001 - one check that cannot run never hides the others
            entry["reason"] = f"{type(exc).__name__}: {str(exc)[:300]}"
        results.append(entry)
    return {**base, "results": results, "status": overall(results), "reason": step["reason"]}


def _is_empty(executor: Any, p: Mapping[str, str], side: str) -> bool:
    row = executor.aggregate_row(f"SELECT COUNT(*) AS n FROM {p[side]} WHERE {p[side + '_where']}") or {}
    return not int(next(iter(row.values()), 0) or 0)


def overall(results: Iterable[Mapping[str, Any]]) -> str:
    """One word for several checks: the one that needs a person first."""
    found = {r["status"] for r in results}
    return next((s for s in (FAILED, COULD_NOT_RUN, WAITING, PASSED) if s in found), COULD_NOT_RUN)


def check_domain(
    domain: Mapping[str, Any],
    executor: Any,
    where: Callable[[str], str],
    *,
    contracts: Iterable[Mapping[str, Any]] = (),
    last: Optional[Mapping[str, Mapping[str, Any]]] = None,
    ways: Optional[Callable[[str], List[changes.Changes]]] = None,
) -> List[Dict[str, Any]]:
    """Every relationship of a parsed ``_domain.yaml`` that has approved checks, each on its own.

    ``where(dataset)`` says where a dataset is, and raises ``ValueError`` when it cannot. ``last``:
    ``{name: result}`` from the run before."""
    by_name = {n: d for d in contracts if isinstance(d, Mapping) for n in (own_names(d) | {dataset_of(d).lower()})}
    out = []
    rels = domain.get("relationships") if isinstance(domain, Mapping) else None
    for rel in rels if isinstance(rels, list) else ():
        if not isinstance(rel, Mapping) or not rel.get("checks"):
            continue
        name = " ".join(_text(rel.get(k)) for k in ("from", "verb", "to"))
        wanted = [c for c in rel["checks"] if c in CHECKS]
        try:
            join = join_of(rel)
            if join is None:
                raise ValueError("The relationship does not say which datasets and columns join.")
            got = check_relationship(
                rel,
                executor,
                {s: where(join[s]["dataset"]) for s in join},
                docs={s: by_name.get(join[s]["dataset"].lower()) for s in join},
                last=(last or {}).get(name),
                ways={s: ways(join[s]["dataset"]) for s in join} if ways else None,
            )
        except Exception as exc:  # noqa: BLE001 - one relationship never stops the others
            results = [
                {
                    "check": c,
                    "says": in_words(rel, c),
                    "status": COULD_NOT_RUN,
                    "checked": None,
                    "failed": None,
                    "reason": str(exc)[:300],
                }
                for c in wanted
            ]
            got = {"results": results, "status": COULD_NOT_RUN, "reason": str(exc)[:300]}
        out.append({"relationship": name, "from": rel.get("from"), "to": rel.get("to"), **got})
    return out


def local_tables(con: Any, named: Mapping[str, str]) -> None:
    """Make each ``{dataset: path}`` readable by name in a DuckDB connection: a Parquet, CSV or JSON
    file or folder, or a Delta table (read with delta-rs, so no DuckDB add-on is downloaded)."""
    from pathlib import Path

    for name, path in named.items():
        if not _NAME.match(name):
            raise ValueError(f"'{name}' is not a dataset name.")
        p = Path(path)
        if not p.exists():
            raise ValueError(f"There is no data at {path} for {name}.")
        if (p / "_delta_log").is_dir():
            from deltalake import DeltaTable

            con.register(name, DeltaTable(str(p)).to_pyarrow_table())
            continue
        kinds = {
            ".parquet": "read_parquet",
            ".csv": "read_csv_auto",
            ".json": "read_json_auto",
            ".jsonl": "read_json_auto",
        }
        files = [p] if p.is_file() else sorted(f for f in p.rglob("*") if f.suffix.lower() in kinds)
        if not files or files[0].suffix.lower() not in kinds:
            raise ValueError(f"No Parquet, CSV, JSON or Delta data was found at {path} for {name}.")
        same = [f for f in files if f.suffix.lower() == files[0].suffix.lower()]
        listed = ", ".join("'" + f.as_posix().replace("'", "''") + "'" for f in same)
        con.execute(f"CREATE OR REPLACE TEMP VIEW {name} AS SELECT * FROM {kinds[files[0].suffix.lower()]}([{listed}])")


class PolarsExecutor:
    """``aggregate_row`` over Polars frames, by table name."""

    dialect = "polars"

    def __init__(self, frames: Mapping[str, Any]):
        import polars as pl

        self.sql = pl.SQLContext({k: v.lazy() for k, v in frames.items()})

    def aggregate_row(self, sql: str) -> Dict[str, Any]:
        rows = self.sql.execute(sql).collect().to_dicts()
        return rows[0] if rows else {}
