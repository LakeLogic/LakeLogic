"""Shared business definitions: a condition agreed once for a domain, used by name in any rule.

The domain file (``_domain.yaml``) already holds the business concepts. A concept can also say what
it MEANS for a row to be in a given state, beside its wording::

    concepts:
      Tenancy:
        identifier: tenancy_ref
        conditions:
          active:
            description: Started, not ended, and not a former tenancy
            dataset: tenancies                # the table whose columns the SQL reads
            sql: start_date <= CURRENT_DATE AND end_date IS NULL AND status <> 'former'

and a rule in any contract of that domain uses it by name::

    - name: open_repair_is_for_active_tenancy
      sql: status <> 'open' OR meets('Tenancy.active')

``meets('Concept.condition')`` is true for a row when:

* the contract IS the condition's ``dataset``: the condition is true of the row itself;
* any other contract: its reference column finds a row of that dataset for which it is true. The
  column is the condition's ``key``, else the concept's ``identifier``. A contract that calls it
  something else says so: ``meets('Tenancy.active', 'tenant_ref')``.

A row with no reference, or one that finds nothing, does not meet it.

The name is the only thing a contract keeps, so changing the definition changes every rule that uses
it. A name that is not defined is never guessed at: the rule does not run, and says why.
"""

from __future__ import annotations

import copy
import hashlib
import re
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Tuple

#: ``meets('Tenancy.active')`` or ``meets('Tenancy.active', 'tenant_ref')``.
_USE = re.compile(r"\bmeets\s*\(\s*'([^']+)'\s*(?:,\s*'([^']+)'\s*)?\)", re.IGNORECASE)
_STRING = re.compile(r"'(?:[^']|'')*'")
_LOOSE = re.compile(r"\bmeets\s*\(", re.IGNORECASE)

DOMAIN_FILE = "_domain.yaml"


class DefinitionError(ValueError):
    """A shared definition is missing, or cannot be used where a rule uses it."""


def uses(sql: Any) -> List[str]:
    """The definitions a rule's SQL names, in order, each once: ``["Tenancy.active"]``."""
    out: List[str] = []
    for m in _USE.finditer(str(sql or "")):
        name = m.group(1).strip()
        if name not in out:
            out.append(name)
    return out


def _key(name: Any) -> str:
    return re.sub(r"\s+", " ", str(name or "")).strip().lower()


def _last(name: Any) -> str:
    return str(name or "").replace("`", "").replace('"', "").rsplit(".", 1)[-1].strip().lower()


def definitions(domain: Optional[Mapping[str, Any]]) -> Dict[str, Dict[str, Any]]:
    """Every shared definition of a parsed ``_domain.yaml``, by lower-case ``concept.condition``.

    Each: ``{name, concept, condition, description, sql, dataset, key}``."""
    out: Dict[str, Dict[str, Any]] = {}
    concepts = (domain or {}).get("concepts") if isinstance(domain, Mapping) else None
    for concept, spec in concepts.items() if isinstance(concepts, Mapping) else ():
        conditions = spec.get("conditions") if isinstance(spec, Mapping) else None
        for condition, c in conditions.items() if isinstance(conditions, Mapping) else ():
            if not isinstance(c, Mapping) or not str(c.get("sql") or "").strip():
                continue
            name = f"{concept}.{condition}"
            out[_key(name)] = {
                "name": name,
                "concept": str(concept),
                "condition": str(condition),
                "description": c.get("description"),
                "sql": str(c["sql"]).strip(),
                "dataset": str(c.get("dataset") or "").strip() or None,
                "key": str(c.get("key") or spec.get("identifier") or "").strip() or None,
            }
    # A renamed concept keeps its old name in `also_called`: the rules that used it still work.
    for concept, spec in concepts.items() if isinstance(concepts, Mapping) else ():
        called = spec.get("also_called") if isinstance(spec, Mapping) else None
        conditions = spec.get("conditions") if isinstance(spec, Mapping) else None
        for other in called if isinstance(called, list) else ():
            for condition in conditions if isinstance(conditions, Mapping) else ():
                found = out.get(_key(f"{concept}.{condition}"))
                if found:
                    out.setdefault(_key(f"{other}.{condition}"), found)
    return out


def condition_problem(sql: Any) -> Optional[str]:
    """Why ``sql`` cannot be a shared definition, in words; None when it can: one true or false
    test of a row, reading only that row."""
    import sqlglot
    from sqlglot import exp

    from lakelogic.core.pattern_sql import whole_value_matches

    text = str(sql or "").strip()
    if not text:
        return "Say what makes it true."
    if _LOOSE.search(text):
        return "A definition cannot use another definition."
    try:
        # On its own first: a bracket that closes ours, or a comment, would change the rule around it.
        if any(t.comments for t in sqlglot.tokenize(text, read="duckdb")) or "--" in _STRING.sub("", text):
            return "Leave comments out of the condition."
        alone = [s for s in sqlglot.parse(whole_value_matches(text), read="duckdb") if s is not None]
        inside = [s for s in sqlglot.parse(f"SELECT 1 FROM t WHERE ({whole_value_matches(text)})", read="duckdb") if s]
    except Exception:  # noqa: BLE001 - any parse failure is the same answer
        return "This is not SQL that can be read."
    if len(alone) != 1 or len(inside) != 1 or not isinstance(inside[0], exp.Select) or ";" in _STRING.sub("", text):
        return "This is not one condition."
    tree = inside[0]
    if len(list(tree.find_all(exp.Select))) > 1:
        return "A definition reads one row of one dataset: it cannot contain a SELECT."
    if tree.find(exp.AggFunc):
        return "A definition is true or false for each row: it cannot count or add up rows."
    if not tree.find(exp.Column):
        return "The condition does not read any column."
    return None


def domain_for(contract_path: Any, *, max_up: int = 8) -> Optional[Dict[str, Any]]:
    """The parsed ``_domain.yaml`` governing a contract file: the nearest one above it."""
    from lakelogic.core.contract_yaml import load_contract_yaml

    d = Path(contract_path).resolve().parent
    for _ in range(max_up):
        if (d / DOMAIN_FILE).exists():
            doc = load_contract_yaml((d / DOMAIN_FILE).read_text(encoding="utf-8"))
            return doc if isinstance(doc, dict) else None
        if d.parent == d:
            return None
        d = d.parent
    return None


def plain_name(name: Any, doc: Mapping[str, Any]) -> str:
    """A table name with the contract's own placeholders filled in: ``{silver_layer}_trips`` is the
    silver table ``silver_trips``."""
    info = doc.get("info") if isinstance(doc.get("info"), Mapping) else {}
    text = re.sub(r"\{(bronze|silver|gold)_layer\}", r"\1", str(name or ""))
    for part in ("domain", "system"):
        if info.get(part):
            text = text.replace("{" + part + "}", str(info[part]))
    return text


def own_names(doc: Mapping[str, Any]) -> set:
    """What a contract calls its own table, in small letters, without the place it is in."""
    info = doc.get("info") if isinstance(doc.get("info"), Mapping) else {}
    return {_last(plain_name(n, doc)) for n in (doc.get("dataset"), info.get("table_name")) if n}


def _columns(doc: Mapping[str, Any]) -> set:
    model = doc.get("model") if isinstance(doc.get("model"), Mapping) else {}
    return {str(f.get("name")).lower() for f in (model.get("fields") or []) if isinstance(f, Mapping) and f.get("name")}


def _one(
    doc: Mapping[str, Any], known: Mapping[str, Dict[str, Any]], name: str, column: Optional[str]
) -> Dict[str, Any]:
    """The definition ``name`` as THIS contract uses it: ``{**definition, own, column}``."""
    found = known.get(_key(name))
    if found is None:
        raise DefinitionError(f"The shared definition '{name}' is not in the domain file.")
    problem = condition_problem(found["sql"])
    if problem:
        raise DefinitionError(f"The shared definition '{found['name']}' cannot be used. {problem}")
    if not found["dataset"]:
        raise DefinitionError(f"The shared definition '{found['name']}' does not name the dataset it reads.")
    if _last(found["dataset"]) in own_names(doc) and not column:
        return {**found, "own": True, "column": None}
    if not found["key"]:
        raise DefinitionError(
            f"The shared definition '{found['name']}' names no key, so another dataset cannot be matched to it."
        )
    reference = column or found["key"]
    have = _columns(doc)
    if have and reference.lower() not in have:
        raise DefinitionError(
            f"'{found['name']}' is matched by {reference}, and this dataset has no such column. "
            f"Name the one to use: meets('{found['name']}', 'column')."
        )
    return {**found, "own": False, "column": reference}


def _marker(d: Mapping[str, Any]) -> str:
    """The column that carries the answer. It changes when the definition does, so a check that
    compares its rules with last time's sees that they are different."""
    text = "|".join(str(d.get(k) or "") for k in ("dataset", "key", "sql", "column"))
    return "ll_meets_" + hashlib.sha256(text.encode("utf-8")).hexdigest()[:8]


def _expand(doc: Mapping[str, Any], known: Mapping[str, Dict[str, Any]], sql: str, other: Any) -> str:
    """``sql`` with each definition written out; ``other(definition)`` says how one that lives in
    another dataset is written."""

    def write(m: "re.Match[str]") -> str:
        d = _one(doc, known, m.group(1), m.group(2))
        return f"({d['sql']})" if d["own"] else other(d)

    out = _USE.sub(write, sql)
    if _LOOSE.search(out):
        raise DefinitionError("Write the definition's name in single quotes: meets('Tenancy.active').")
    return out


def _rule_lists(doc: Dict[str, Any]) -> List[Tuple[str, List[Any]]]:
    quality = doc.get("quality") if isinstance(doc.get("quality"), dict) else {}
    lists = [(kind, quality.get(kind)) for kind in ("row_rules", "dataset_rules")]
    model = doc.get("model") if isinstance(doc.get("model"), dict) else {}
    lists += [("row_rules", f.get("rules")) for f in (model.get("fields") or []) if isinstance(f, dict)]
    return [(kind, rules) for kind, rules in lists if isinstance(rules, list)]


def is_used(doc: Any) -> bool:
    """Does any rule of this contract name a shared definition?"""
    if not isinstance(doc, dict):
        return False
    return any(
        isinstance(r, dict) and _LOOSE.search(str(r.get("sql") or "")) for _, rules in _rule_lists(doc) for r in rules
    )


def for_check(
    doc: Dict[str, Any], domain: Optional[Mapping[str, Any]]
) -> Tuple[Dict[str, Any], Dict[str, Dict[str, Any]], Dict[str, str]]:
    """The contract with its definitions written out, for a check of one table.

    ``(contract, lookups, problems)``. ``lookups``: ``{marker column: definition}`` a row rule now
    reads, to be joined on (``with_lookups``). ``problems``: ``{rule name: why it cannot run}``."""
    if not is_used(doc):
        return doc, {}, {}
    known, out = definitions(domain), copy.deepcopy(doc)
    lookups: Dict[str, Dict[str, Any]] = {}
    problems: Dict[str, str] = {}

    def joined(d: Dict[str, Any]) -> str:
        lookups[_marker(d)] = d
        return f"({_marker(d)} = 1)"

    def refused(d: Dict[str, Any]) -> str:
        raise DefinitionError(
            f"'{d['name']}' is about {d['dataset']}. "
            "A rule on the whole table can only use a definition of its own dataset."
        )

    for kind, rules in _rule_lists(out):
        for i, r in enumerate(rules):
            if not isinstance(r, dict) or not _LOOSE.search(str(r.get("sql") or "")):
                continue
            try:
                r["sql"] = _expand(out, known, str(r["sql"]), joined if kind == "row_rules" else refused)
            except DefinitionError as exc:
                problems[str(r.get("name") or f"dataset_rule_{i + 1}")] = str(exc)
    return out, lookups, problems


def beside(table: str, dataset: str) -> str:
    """Where ``dataset`` is, next to ``table``: ``housing.repairs`` -> ``housing.tenancies``. A
    dataset named in full is used as it is named."""
    if "." in dataset:
        return dataset
    cut = max(table.rfind('."'), table.rfind(".`")) if table.endswith(('"', "`")) else table.rfind(".")
    last = table[cut + 1 :]
    name = dataset
    if last.strip('"`').isupper():  # a quoted Snowflake name is kept as Snowflake stores it
        name = dataset.upper()
    if last[:1] in ('"', "`"):
        name = last[0] + name + last[0]
    return table[: cut + 1] + name


def with_lookups(relation: str, lookups: Mapping[str, Mapping[str, Any]], home: str) -> str:
    """``relation`` with one more column per definition: 1 when the row's reference meets it.

    A join, not a subquery in the rule: Spark, Denodo and Polars refuse one inside an expression.
    Each side has one row per reference, so no row is repeated. ``home``: the checked table's own
    name, to find the other dataset beside."""
    if not lookups:
        return relation
    cols, joins = [], []
    for i, (marker, d) in enumerate(sorted(lookups.items())):
        cols.append(f"CASE WHEN d{i}.ll_key IS NOT NULL THEN 1 ELSE 0 END AS {marker}")
        joins.append(
            f"LEFT JOIN (SELECT DISTINCT {d['key']} AS ll_key FROM {beside(home, d['dataset'])} "
            f"WHERE ({d['sql']}) AND {d['key']} IS NOT NULL) d{i} ON t.{d['column']} = d{i}.ll_key"
        )
    return f"(SELECT t.*, {', '.join(cols)} FROM {relation} t {' '.join(joins)}) ll_checked"


def written_out(
    doc: Dict[str, Any], domain: Optional[Mapping[str, Any]], *, links_only: bool = False
) -> Dict[str, Any]:
    """The contract with every definition written out as plain SQL: for a pipeline run, and for a
    copy that leaves LakeLogic, where nothing else knows the name.

    A definition of another dataset becomes ``key IN (SELECT key FROM dataset WHERE ...)``, the form
    a ``referential_integrity`` rule already has. ``links_only`` (a run): that dataset must be one of
    the contract's ``links``, or the run could not read it. Raises ``DefinitionError``."""
    if not is_used(doc):
        return doc
    known, out = definitions(domain), copy.deepcopy(doc)
    links = {_last(n.get("name")): str(n.get("name")) for n in (doc.get("links") or []) if isinstance(n, Mapping)}

    def subquery(d: Dict[str, Any]) -> str:
        source = links.get(_last(d["dataset"])) or (None if links_only else d["dataset"])
        if source is None:
            raise DefinitionError(
                f"'{d['name']}' reads {d['dataset']}. Add it to the contract's `links:` so a run can read it."
            )
        return f"({d['column']} IN (SELECT {d['key']} FROM {source} WHERE ({d['sql']}) AND {d['key']} IS NOT NULL))"

    for _, rules in _rule_lists(out):
        for r in rules:
            if isinstance(r, dict) and _LOOSE.search(str(r.get("sql") or "")):
                try:
                    r["sql"] = _expand(out, known, str(r["sql"]), subquery)
                except DefinitionError as exc:
                    raise DefinitionError(f"Rule '{r.get('name')}': {exc}") from None
    return out


def for_run(doc: Any, path: Any = None) -> Any:
    """A contract as a pipeline run reads it: shared definitions written out, from the domain file
    above ``path``. Raises ``DefinitionError`` rather than run without a rule the contract states."""
    if not is_used(doc):
        return doc
    return written_out(doc, domain_for(path) if path else None, links_only=True)
