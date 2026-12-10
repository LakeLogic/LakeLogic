"""Point a contract's SQL at the views a run registered, by rewriting table names only.

Contract SQL names its input ``source`` (``FROM source``, ``JOIN source s``, ``source.col``), and
names reference data by its ``links:`` name. The engines register those under other names, so the
SQL is rewritten. Only table references are: after FROM or JOIN, or as a qualifier (``name.col``).
A column of the same name (``x.source``, ``SELECT source``), text inside a string literal
(``'source'``) and comments are left alone. Rewriting every ``\\bname\\b`` turned ``x.source``
into ``x.<view>`` and failed the query (LakeGive's supporter ``source`` column).
"""

import re

# String literals, quoted identifiers and comments: never rewritten.
_OPAQUE = re.compile(r"'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"|`[^`]*`|--[^\n]*|/\*.*?\*/", re.DOTALL)


def replace_table_name(sql: str, name: str, table: str) -> str:
    """Replace table references to ``name`` with ``table`` (case-insensitive)."""
    n = re.escape(name)
    after_from_join = re.compile(rf"(\b(?:FROM|JOIN)\s+){n}\b(?!\s*\()", re.IGNORECASE)
    qualifier = re.compile(rf"(?<![\w.]){n}(?=\s*\.\s*[A-Za-z_`\"])", re.IGNORECASE)

    def code(part: str) -> str:
        part = after_from_join.sub(lambda m: m.group(1) + table, part)
        return qualifier.sub(table, part)

    out, last = [], 0
    for m in _OPAQUE.finditer(sql):
        out.append(code(sql[last : m.start()]))
        out.append(m.group(0))
        last = m.end()
    out.append(code(sql[last:]))
    return "".join(out)


def replace_source_table(sql: str, table: str) -> str:
    """Replace table references to ``source`` with ``table``; columns named source are kept."""
    return replace_table_name(sql, "source", table)


# ── A SQL step must not leave two columns with one name (owner, 2026-12-09) ──────────────
# `SELECT *, <expr> AS x FROM source` where the input already has `x`: Spark kept both and
# failed later with AMBIGUOUS_REFERENCE; DuckDB renamed the new one `x_1` and kept the OLD
# value under `x`, silently; Polars refused. On every engine the computed value now wins,
# with a warning, because the step that names a column is the one that means it.

SHADOW_WARNING = (
    "SQL transform computed column(s) {cols} that the frame already had: from the input, or "
    "added empty because the contract declares them and the step runs after schema alignment "
    "(phase: post, the default). The computed value is kept. To silence this, select the frame "
    "without those columns, or run the step with phase: pre."
)


def warn_shadowed(cols) -> None:
    from loguru import logger

    if cols:
        logger.warning(SHADOW_WARNING.format(cols=", ".join(sorted(cols))))


def suffixed_duplicates(input_cols, output_cols) -> dict:
    """DuckDB's renamed duplicates: ``{base: last_copy}`` for each ``base`` the input had and
    the output repeats as ``base_1``, ``base_2`` (a suffixed name the input did not have).
    The last copy is the one the SQL computed last."""
    inp, out = set(input_cols), list(output_cols)
    found: dict = {}
    for c in out:
        m = re.match(r"^(.+)_(\d+)$", c)
        if m and m.group(1) in inp and m.group(1) in out and c not in inp:
            prev = found.get(m.group(1))
            if prev is None or int(m.group(2)) > int(prev.rsplit("_", 1)[1]):
                found[m.group(1)] = c
    return found


def last_wins_order(columns) -> list:
    """Positions to keep when names repeat: the last occurrence of each, in first-seen order."""
    last = {name: i for i, name in enumerate(columns)}
    seen, keep = set(), []
    for name in columns:
        if name not in seen:
            seen.add(name)
            keep.append(last[name])
    return keep
