"""Record matching: run a contract's ``match`` block, or build its ``golden_record``.

One implementation for every engine. The compared columns are read as text, scored here with
RapidFuzz, and the answer (one permanent id per record) is joined back on the engine, so the same
data gives the same result on Polars, DuckDB and Spark. Spark's own text functions do not score the
same as RapidFuzz, which is why the scoring does not move into SQL. The cost is that the compared
columns of every record must fit in the driver's memory.

The order of authority for a pair: a person's answer, then the guards, then the score.
"""

from __future__ import annotations

import hashlib
import json
import re
import time
import unicodedata
import uuid
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple

from loguru import logger

from lakelogic.core import match_tables as tables
from lakelogic.core.match_tables import MatchingError, Pair, Record, pair_of

ENGINES = ("polars", "duckdb", "spark")
RECORD_SOURCE, RECORD_KEY, MATCH_RESULT = "record_source", "record_key", "match_result"

#: Above this the rule that finds candidates is too loose to run, or to mean anything.
MAX_PAIRS = 10_000_000

#: Similarity below these earns nothing. Names: Jaro-Winkler. Longer text: word order ignored.
NAME_FLOOR, TEXT_FLOOR = 0.8, 0.6
INITIAL, SWAPPED_DATE, ONE_DIGIT = 0.6, 0.75, 0.625


# ── Reading values ──────────────────────────────────────────────────────────

#: What erasure leaves behind (``redact``, ``hash``). Two erased people share it, so compared as a
#: value it would join them. A hash is refused only where it cannot be real: never for an id.
_REDACTED = re.compile(r"\s*\*{3}REDACTED\w*\*{3}\s*", re.IGNORECASE)
_HASHED = re.compile(r"[0-9a-fA-F]{64}")


def _unless_erased(cleaner: Any, identifier: bool) -> Any:
    def clean(value: Any) -> Optional[str]:
        text = str(value) if value is not None else ""
        if _REDACTED.fullmatch(text) or (not identifier and _HASHED.fullmatch(text)):
            return None
        return cleaner(value)

    return clean


def _text(value: Any) -> Optional[str]:
    """Case, accents, punctuation and spacing are not differences."""
    if value is None:
        return None
    plain = unicodedata.normalize("NFKD", str(value)).casefold()
    plain = "".join(c for c in plain if not unicodedata.combining(c))
    return re.sub(r"[\W_]+", " ", plain.replace("'", "").replace("’", "")).strip() or None


def _identifier(value: Any) -> Optional[str]:
    """As text, without spaces: ``RM1 2AB`` and ``rm12ab`` are one postcode."""
    plain = _text(value)
    return plain.replace(" ", "") if plain else None


def _date(value: Any) -> Optional[str]:
    """``YYYY-MM-DD``. Anything else is treated as missing, never guessed at."""
    found = re.match(r"\s*(\d{4}-\d{2}-\d{2})(?!\d)", str(value)) if value is not None else None
    return found.group(1) if found else None


def _without(words: Sequence[str]):
    drop = {w for word in words for w in (_text(word) or "").split()}

    def clean(value: Any) -> Optional[str]:
        plain = _text(value)
        if not plain:
            return None
        # A company called only "Ltd" keeps its name rather than losing it.
        return " ".join(w for w in plain.split() if w not in drop) or plain

    return clean


@dataclass
class Records:
    """Every record of every table, in one list. Position is identity inside a run."""

    ids: List[Record]
    values: Dict[str, List[Optional[str]]]

    def __len__(self) -> int:
        return len(self.ids)


@dataclass
class Result:
    """What one run concluded."""

    records: Records
    cluster: List[int]
    outcome: List[str]
    evidence: List[Dict[str, Any]]
    matched_ids: List[str] = field(default_factory=list)
    counts: Dict[str, int] = field(default_factory=dict)


def make_records(config: Any, parts: Sequence[Tuple[str, List[Any], Dict[str, List[Any]]]]) -> Records:
    """Clean the compared values and check every record can be named.

    ``parts`` is ``(table name, keys, field -> values)`` per table. Records are put in key order,
    so the order a platform returns rows in cannot change the result.
    """
    clean: Dict[str, Any] = {f: _identifier for f in config.on}
    for c in config.compare:
        clean[c.field] = (
            _date
            if c.using == "date"
            else _identifier
            if c.using == "exact"
            else _without(c.ignore)
            if c.using == "similar_text"
            else _text
        )
    ids: List[Record] = []
    values: Dict[str, List[Optional[str]]] = {f: [] for f in config.fields_used}
    for name, keys, columns in parts:
        empty = sum(1 for k in keys if k is None or not str(k).strip())
        if empty:
            raise MatchingError(f"{empty} record(s) of '{name}' have no key, so nothing can refer to them")
        repeated = len(keys) - len(set(keys))
        if repeated:
            raise MatchingError(
                f"the key of '{name}' is not unique: {repeated} record(s) repeat one; match on a table "
                "with one row per record"
            )
        order = sorted(range(len(keys)), key=lambda i: str(keys[i]))
        ids += [(name, str(keys[i])) for i in order]
        for f, out in values.items():
            cleaner = clean.get(f, _identifier)
            column, cleaner = columns[f], _unless_erased(cleaner, identifier=cleaner is _identifier)
            out += [cleaner(column[i]) for i in order]
    return Records(ids, values)


# ── Comparing ───────────────────────────────────────────────────────────────


def _scores(scorer: Any, left: List[str], right: List[str]):
    from rapidfuzz.process import cpdist

    return cpdist(left, right, scorer=scorer, workers=-1)


class Comparer:
    """Scores pairs, and says in words what each field showed."""

    def __init__(self, config: Any, records: Records):
        self.config, self.records = config, records

    def _field(self, c: Any, left: Any, right: Any):
        """``(share of the points 0..1, words, how alike the text is)`` for one field."""
        import numpy as np

        column = self.records.values[c.field]
        a, b = [column[i] for i in left], [column[j] for j in right]
        missing = np.array([x is None or y is None for x, y in zip(a, b)], dtype=bool)
        a, b = [x or "" for x in a], [y or "" for y in b]
        same = np.array([x == y for x, y in zip(a, b)], dtype=bool)
        share, words = same.astype(float), np.where(same, "same", "different").astype(object)
        alike = share.copy()
        if c.using == "person_name":
            from rapidfuzz.distance import JaroWinkler

            alike = np.asarray(_scores(JaroWinkler.similarity, a, b), dtype=float)
            share = np.where(same, 1.0, np.clip((alike - NAME_FLOOR) / (1 - NAME_FLOOR), 0, 1))
            initial = np.array([min(len(x), len(y)) == 1 and x[0] == y[0] for x, y in zip(a, b)], dtype=bool) & ~same
            words[(share > 0) & ~same] = "close"
            words[initial] = "initial"
            share, alike = np.where(initial, INITIAL, share), np.where(initial, 1.0, alike)
        elif c.using == "similar_text":
            from rapidfuzz import fuzz

            alike = np.asarray(_scores(fuzz.token_sort_ratio, a, b), dtype=float) / 100
            # The same words in another order is the same name.
            same = same | (alike >= 1)
            share = np.where(same, 1.0, np.clip((alike - TEXT_FLOOR) / (1 - TEXT_FLOOR), 0, 1))
            words[same], words[(share > 0) & ~same] = "same", "close"
        elif c.using == "date":
            from rapidfuzz.distance import Levenshtein

            swapped = np.array(
                [x[:4] == y[:4] and x[5:7] == y[8:] and x[8:] == y[5:7] for x, y in zip(a, b)], dtype=bool
            )
            digit = np.asarray(_scores(Levenshtein.distance, a, b)) == 1
            words[digit & ~same], words[swapped & ~same] = "one_digit_different", "day_and_month_swapped"
            share = np.where(same, 1.0, np.where(swapped, SWAPPED_DATE, np.where(digit, ONE_DIGIT, 0.0)))
        words[missing] = "missing"
        return np.where(missing, 0.0, share), words, alike, missing

    def compare(self, left: Any, right: Any):
        """``(score, field -> words, guard -> broken)`` for the pairs ``left[i], right[i]``."""
        import numpy as np

        score, words, broken = np.zeros(len(left)), {}, np.zeros(len(left), dtype=bool)
        guards = defaultdict(list)
        for g in self.config.never_accept_when:
            guards[g.field].append(g)
        for c in self.config.compare:
            share, said, alike, missing = self._field(c, left, right)
            words[c.field] = said
            score += share * (c.points or 0)
            for g in guards[c.field]:
                if g.years_apart:
                    column = self.records.values[c.field]
                    years = np.array(
                        [abs(int((column[i] or "0")[:4]) - int((column[j] or "0")[:4])) for i, j in zip(left, right)]
                    )
                    hit = years >= g.years_apart
                elif g.is_ == "clearly_different":
                    hit = alike < (NAME_FLOOR if c.using == "person_name" else TEXT_FLOOR)
                else:
                    hit = said != "same"
                broken |= hit & ~missing
        return np.round(score, 4), words, broken


def candidate_pairs(config: Any, records: Records):
    """``(left, right, has a group)``: the pairs worth comparing, each once."""
    import numpy as np
    import polars as pl

    found, grouped = [], np.zeros(len(records), dtype=bool)
    total = 0
    for entry in [config.on] if config.method == "exact" else config.only_compare_when_same:
        names = [entry] if isinstance(entry, str) else list(entry)
        rows = [
            (i, "\x1f".join(vals))  # type: ignore[arg-type]
            for i, vals in enumerate(zip(*(records.values[n] for n in names)))
            if all(v is not None for v in vals)
        ]
        if not rows:
            continue
        grouped[[i for i, _ in rows]] = True
        frame = pl.DataFrame(rows, schema={"i": pl.Int64, "g": pl.Utf8}, orient="row")
        if config.method == "exact":
            # Everyone in a group is the same thing: joining each to the first says so, without
            # writing every possible pair.
            firsts = frame.group_by("g").agg(pl.col("i").min().alias("first"))
            pairs = frame.join(firsts, on="g").filter(pl.col("i") > pl.col("first"))
            pairs = pairs.select(pl.col("first").alias("i"), pl.col("i").alias("j"))
        else:
            sizes = frame.group_by("g").len()["len"].cast(pl.Int64)
            total += int((sizes * (sizes - 1) // 2).sum())
            if total > MAX_PAIRS:
                raise MatchingError(
                    f"`only_compare_when_same: {names}` is too loose: {total:,} pairs to compare "
                    f"(limit {MAX_PAIRS:,}), and one value is shared by {int(sizes.max() or 0):,} records. "
                    "Add a second field to it, or clear placeholder values such as 1900-01-01"
                )
            pairs = frame.join(frame, on="g", suffix="_r").filter(pl.col("i") < pl.col("i_r"))
            pairs = pairs.select("i", pl.col("i_r").alias("j"))
        found.append(pairs)
    if not found:
        empty = np.zeros(0, dtype=np.int64)
        return empty, empty, grouped
    pairs = pl.concat(found).unique().sort("i", "j")
    return pairs["i"].to_numpy(), pairs["j"].to_numpy(), grouped


# ── Deciding ────────────────────────────────────────────────────────────────


def _positions(wanted: Any, left: Any, right: Any, size: int) -> Dict[Tuple[int, int], int]:
    """Where each wanted pair sits in ``left, right`` (sorted, as ``candidate_pairs`` returns them)."""
    import numpy as np

    if not wanted or not len(left):
        return {}
    codes = left * size + right
    out = {}
    for a, b in wanted:
        n = int(np.searchsorted(codes, a * size + b))
        if n < len(codes) and codes[n] == a * size + b:
            out[(a, b)] = n
    return out


class _Groups:
    """Records joined so far. Refuses a join that would bring two kept-apart records together."""

    def __init__(self, size: int):
        self.parent = list(range(size))
        self.members: Dict[int, List[int]] = {}

    def find(self, i: int) -> int:
        while self.parent[i] != i:
            self.parent[i] = self.parent[self.parent[i]]
            i = self.parent[i]
        return i

    def of(self, root: int) -> List[int]:
        return self.members.get(root, [root])

    def join(self, a: int, b: int) -> None:
        a, b = sorted((self.find(a), self.find(b)))
        if a != b:
            self.parent[b] = a
            self.members[a] = self.of(a) + self.members.pop(b, [b])


def _say(words: Dict[str, str]) -> str:
    """``Same: date_of_birth, uprn. Close: last_name.``"""
    groups: Dict[str, List[str]] = defaultdict(list)
    for name, word in words.items():
        groups[word].append(name)
    return " ".join(f"{w.replace('_', ' ').capitalize()}: {', '.join(n)}." for w, n in groups.items())


def match_records(config: Any, records: Records, decisions: Optional[Dict[Pair, Dict[str, Any]]] = None) -> Result:
    """Decide which records are the same. Reads nothing and writes nothing."""
    import numpy as np

    if config.method == "splink":
        raise MatchingError(
            "`method: splink` is not available in this version of LakeLogic. Nothing was matched; use `method: rules`"
        )
    try:
        import rapidfuzz  # noqa: F401
    except ImportError as exc:
        raise MatchingError("record matching needs RapidFuzz: pip install lakelogic[matching]") from exc
    decisions = decisions or {}
    comparer = Comparer(config, records)
    exact = config.method == "exact"
    accept, review = (100.0, 100.0) if exact else (config.accept_at, config.review_at)
    left, right, grouped = candidate_pairs(config, records)
    compared = len(left)

    # A person may have answered about a pair the rules would not put forward. It still counts.
    place = {r: i for i, r in enumerate(records.ids)}
    answers: Dict[Tuple[int, int], Dict[str, Any]] = {}
    for (a, b), answer in decisions.items():
        if a in place and b in place:
            answers[tuple(sorted((place[a], place[b])))] = answer  # type: ignore[index]
    position = _positions(answers, left, right, len(records))
    extra = [p for p in answers if p not in position]
    position.update({p: compared + n for n, p in enumerate(extra)})
    if extra:
        left = np.concatenate([left, np.array([p[0] for p in extra], dtype=np.int64)])
        right = np.concatenate([right, np.array([p[1] for p in extra], dtype=np.int64)])

    if exact:
        score = np.array([100.0] * compared + [0.0] * len(extra))
        words = {
            f: np.array(
                [
                    "same"
                    if v[i] is not None and v[i] == v[j]
                    else "missing"
                    if v[i] is None or v[j] is None
                    else "different"
                    for i, j in zip(left, right)
                ],
                dtype=object,
            )
            for f, v in ((f, records.values[f]) for f in config.on)
        }
        broken = np.zeros(len(left), dtype=bool)
    else:
        score, words, broken = comparer.compare(left, right)

    # ── People's answers first ──
    groups = _Groups(len(records))
    apart = {p for p, a in answers.items() if a["decision"] == "different"}
    together = sorted(p for p, a in answers.items() if a["decision"] == "same")
    trial = _Groups(len(records))
    for p in together:
        trial.join(*p)
    clash = {trial.find(a) for a, b in apart if trial.find(a) == trial.find(b)}
    contradicted = {p for p in answers if trial.find(p[0]) in clash and trial.find(p[0]) == trial.find(p[1])}
    for p in together:
        if p not in contradicted:
            groups.join(*p)

    by_record = defaultdict(set)
    for a, b in apart:
        by_record[a].add(b)
        by_record[b].add(a)

    def kept_apart(a: int, b: int) -> bool:
        """Would joining these bring together two records that must not be?"""
        ma, mb = groups.of(groups.find(a)), groups.of(groups.find(b))
        if any(by_record[x] & set(mb) for x in ma if x in by_record):
            return True
        if exact or not config.never_accept_when or len(ma) * len(mb) == 1:
            return False
        # A pair a person joined is not held to the guards again, but the new pairs are.
        cross = [(x, y) for x in ma for y in mb]
        return bool(comparer.compare([x for x, _ in cross], [y for _, y in cross])[2].any())

    # ── Then the score, best first. Ties go in record order, so a rerun agrees. ──
    result: Dict[int, Tuple[str, str]] = {}
    order = np.lexsort((right, left, -score))
    for n in order[: int((score >= review).sum())].tolist():
        pair = (int(left[n]), int(right[n]))
        if pair in answers:
            continue
        if score[n] < accept:
            result[n] = ("review", "Close, not certain.")
        elif broken[n]:
            result[n] = ("review", "Scored high enough, but a guard keeps it for a person.")
        elif groups.find(pair[0]) == groups.find(pair[1]):
            result[n] = ("matched", "Scored high enough.")
        elif kept_apart(*pair):
            result[n] = ("review", "Scored high enough, but joining them would also join records kept apart.")
        else:
            groups.join(*pair)
            result[n] = ("matched", "Scored high enough.")

    def mark(n: int) -> str:
        i, j = int(left[n]), int(right[n])
        shown = [[records.values[f][x] for f in config.fields_used] for x in (i, j)]
        pair = pair_of(records.ids[i], records.ids[j])
        return tables.fingerprint(config.name, pair, shown if pair[0] == records.ids[i] else shown[::-1])

    for pair, answer in answers.items():
        n = position[pair]
        same = answer["decision"] == "same"
        if pair in contradicted:
            result[n] = ("review", "Answers about these records contradict each other.")
        elif answer.get("fingerprint") and answer["fingerprint"] != mark(n):
            state = "joined" if same else "apart"
            result[n] = ("review", f"A person decided this, and the details have changed since. Still {state}.")
        else:
            result[n] = ("matched" if same else "not_matched", "A person decided this.")

    # ── Write it down ──
    evidence, waiting = [], set()
    for n in sorted(result):
        outcome, why = result[n]
        i, j = int(left[n]), int(right[n])
        said = {f: str(w[n]) for f, w in words.items()}
        (a, b), answer = pair_of(records.ids[i], records.ids[j]), answers.get((i, j))
        if outcome == "review":
            waiting |= {i, j}
        evidence.append(
            {
                "about": "pair",
                "record_source": a[0],
                "record_key": a[1],
                "other_source": b[0],
                "other_key": b[1],
                "result": outcome,
                "score": float(score[n]),
                "reason": f"{why} {_say(said)}",
                "field_results": json.dumps(said),
                "fingerprint": mark(n),
                "decision_id": answer["decision_id"] if answer else None,
            }
        )

    best = np.full(len(records), len(order))  # place in `order` of each record's best pair
    ranked = order[: int((score > 0).sum())]
    for ends in (left, right):
        np.minimum.at(best, ends[ranked], np.arange(len(ranked)))
    cluster = [groups.find(i) for i in range(len(records))]
    size = defaultdict(int)
    for c in cluster:
        size[c] += 1
    outcomes = []
    for i, record in enumerate(records.ids):
        state = (
            "matched"
            if size[cluster[i]] > 1
            else "review"
            if i in waiting
            else "not_compared"
            if not grouped[i]
            else "not_matched"
        )
        outcomes.append(state)
        if state not in ("not_matched", "not_compared"):
            continue
        n = int(order[best[i]]) if best[i] < len(order) else None
        row: Dict[str, Any] = {
            "about": "record",
            "record_source": record[0],
            "record_key": record[1],
            "result": state,
            "reason": "Nothing to find a candidate by: every field it is looked up with is empty."
            if state == "not_compared"
            else "No other record shares the fields it is looked up with."
            if n is None
            else f"The closest record is not close enough. {_say({f: str(w[n]) for f, w in words.items()})}",
        }
        if n is not None:
            other = records.ids[int(right[n]) if int(left[n]) == i else int(left[n])]
            row.update(
                other_source=other[0],
                other_key=other[1],
                score=float(score[n]),
                field_results=json.dumps({f: str(w[n]) for f, w in words.items()}),
            )
        evidence.append(row)

    tally = defaultdict(int)
    for state in outcomes:
        tally[state] += 1
    pairs = [r[0] for r in result.values()]
    return Result(
        records,
        cluster,
        outcomes,
        evidence,
        counts={
            "records_read": len(records),
            "records_matched": tally["matched"],
            "records_for_review": tally["review"],
            "records_not_matched": tally["not_matched"],
            "records_not_compared": tally["not_compared"],
            "pairs_compared": compared,
            "pairs_matched": pairs.count("matched"),
            "pairs_for_review": pairs.count("review"),
            "decisions_applied": len(answers) - len(contradicted),
            "ids_found": len(size),
        },
    )


def give_ids(name: str, result: Result, current: Dict[Record, Dict[str, Any]], first_used: Dict[str, str]) -> List[str]:
    """One permanent id per group, the same one as last time wherever possible.

    When groups merge, the oldest id stays. When one splits, the id stays with the part that holds
    most of its records, and the rest get a new one.
    """
    members: Dict[int, List[int]] = defaultdict(list)
    for i, c in enumerate(result.cluster):
        members[c].append(i)
    claims: Dict[str, Dict[int, int]] = defaultdict(lambda: defaultdict(int))
    for c, positions in members.items():
        for i in positions:
            held = current.get(result.records.ids[i])
            if held:
                claims[held["matched_id"]][c] += 1
    given: Dict[int, str] = {}
    for held in sorted(claims, key=lambda h: (first_used.get(h, ""), h)):
        free = [(-n, c) for c, n in claims[held].items() if c not in given]
        if free:
            given[min(free)[1]] = held
    taken = set(first_used) | set(given.values())
    for c in sorted(members):
        if c in given:
            continue
        anchor, n = result.records.ids[members[c][0]], 0
        while True:
            new = str(uuid.uuid5(uuid.NAMESPACE_OID, json.dumps(["lakelogic-match", name, *anchor, n])))
            if new not in taken:
                break
            n += 1
        given[c] = new
        taken.add(new)
    return [given[c] for c in result.cluster]


# ── Running inside a contract ───────────────────────────────────────────────


def _is_spark(frame: Any) -> bool:
    return type(frame).__module__.startswith("pyspark")


def _as_polars(frame: Any) -> Any:
    import polars as pl

    if isinstance(frame, pl.LazyFrame):
        return frame.collect()
    if isinstance(frame, pl.DataFrame):
        return frame
    if hasattr(frame, "pl"):  # a DuckDB relation
        return frame.pl()
    return pl.from_pandas(frame)


def _link_frame(adapter: Any, engine: str, name: str, spark: Any) -> Any:
    """A linked table, loaded by the engine's own link loader. Missing is an error here: matching
    against a table that quietly failed to load would split every person it holds."""
    try:
        if engine == "spark":
            return spark.table(f"{name}_{id(adapter)}")
        if engine == "duckdb":
            return adapter.con.table(name).pl()
        return adapter._matching_links.execute(f'SELECT * FROM "{name}"', eager=True)
    except Exception as exc:
        raise MatchingError(f"the linked table '{name}' could not be loaded, so nothing was matched") from exc


def _read_text(frame: Any, name: str, key: str, fields: Dict[str, str]):
    """The key and the compared columns of one table, as text."""
    wanted = {RECORD_KEY: key, **fields}
    absent = sorted({c for c in wanted.values() if c not in frame.columns})
    if absent:
        raise MatchingError(
            f"'{name}' has no column {', '.join(absent)}; if it is named differently there, say so in `with.fields`"
        )
    if _is_spark(frame):
        from pyspark.sql import functions as F

        rows = frame.select(*[F.col(c).cast("string").alias(f"c{n}") for n, c in enumerate(wanted.values())]).collect()
        columns = {w: [r[n] for r in rows] for n, w in enumerate(wanted)}
    else:
        import polars as pl

        text = frame.select([pl.col(c).cast(pl.Utf8).alias(w) for w, c in wanted.items()])
        columns = {w: text[w].to_list() for w in wanted}
    return columns.pop(RECORD_KEY), columns


def _link_rows(frames, columns: List[str], answer: Dict[str, List[Any]], id_column: str, spark: Any) -> Any:
    """Every record of every table with its id, keeping each column's own type."""
    from lakelogic.core.markers import CARRIED_MARKERS

    computed = [id_column, RECORD_SOURCE, RECORD_KEY, MATCH_RESULT]
    carried = [c for c in [*columns, *CARRIED_MARKERS] if c not in computed]
    if spark is not None:
        from pyspark.sql import functions as F

        out = None
        for name, key, renamed, frame in frames:
            have = [c for c in carried if renamed.get(c, c) in frame.columns]
            part = frame.select(
                F.lit(name).alias(RECORD_SOURCE),
                F.col(key).cast("string").alias(RECORD_KEY),
                *[F.col(renamed.get(c, c)).alias(c) for c in have],
            )
            out = part if out is None else out.unionByName(part, allowMissingColumns=True)
        ids = spark.createDataFrame(
            list(zip(*(answer[c] for c in computed))), schema=", ".join(f"`{c}` string" for c in computed)
        )
        return out.join(ids, on=[RECORD_SOURCE, RECORD_KEY], how="inner")
    import polars as pl

    parts = [
        frame.select(
            pl.lit(name).alias(RECORD_SOURCE),
            pl.col(key).cast(pl.Utf8).alias(RECORD_KEY),
            *[pl.col(renamed.get(c, c)).alias(c) for c in carried if renamed.get(c, c) in frame.columns],
        )
        for name, key, renamed, frame in frames
    ]
    ids = pl.DataFrame(answer, schema={c: pl.Utf8 for c in computed})
    return pl.concat(parts, how="diagonal_relaxed").join(ids, on=[RECORD_SOURCE, RECORD_KEY], how="inner")


def _moves(
    current: Dict[Record, Dict[str, Any]], result: Result, keys: Dict[str, str], id_column: str
) -> List[Dict[str, Any]]:
    """Records whose id changed, that are new, that came back, or that their table no longer has."""
    rows, seen = [], set()
    for record, new in zip(result.records.ids, result.matched_ids):
        seen.add(record)
        old = current.get(record) or {}
        if old.get("matched_id") == new and old.get("status") == "present":
            continue
        rows.append(
            {
                "record_source": record[0],
                "record_key": record[1],
                "matched_id": new,
                "previous_id": old.get("matched_id"),
                "status": "present",
                "key_column": keys[record[0]],
                "id_column": id_column,
            }
        )
    kept = ("record_source", "record_key", "matched_id", "key_column", "id_column")
    for record, old in current.items():
        if record not in seen and old["status"] == "present":
            rows.append({**{c: old[c] for c in kept}, "previous_id": old["matched_id"], "status": "gone"})
    return rows


def rules_version(config: Any) -> str:
    """Changes when the block changes, so a run says which rules it used."""
    return hashlib.sha256(json.dumps(config.model_dump(by_alias=True), sort_keys=True).encode()).hexdigest()[:12]


def apply_match(contract: Any, df: Any, engine: str, adapter: Any, run_id: str) -> Tuple[Any, Dict[str, int]]:
    """Match this contract's source and links. Returns the link rows and the counts."""
    config, metadata = contract.match, dict(contract.metadata or {})
    started = datetime.now(timezone.utc)
    info = contract.info
    run = {
        "run_id": run_id,
        "timestamp": started,
        "match_name": config.name,
        "contract": info.title if info else contract.dataset,
        "contract_version": contract.version,
        "domain": metadata.get("domain"),
        "system": metadata.get("system"),
        "method": config.method,
        "model": config.model,
        "rules_version": rules_version(config),
        "accept_at": config.accept_at,
        "review_at": config.review_at,
    }
    tables.require_tables(metadata, engine)
    try:
        spark = df.sparkSession if _is_spark(df) else None
        if spark is None:
            df = _as_polars(df)
        if config.tables:
            if engine == "polars":
                from lakelogic.engines.polars_sql import SQLContext

                adapter._matching_links = SQLContext()
                adapter._register_links(adapter._matching_links)
            else:
                adapter._register_links(*([spark] if engine == "spark" else []))
        frames = [(config.source_name, config.key, {}, df)]
        for t in config.tables:
            frames.append((t.link, t.key or config.key, t.fields, _link_frame(adapter, engine, t.link, spark)))
        parts = [
            (name, *_read_text(frame, name, key, {f: renamed.get(f, f) for f in config.fields_used}))
            for name, key, renamed, frame in frames
        ]
        result = match_records(
            config, make_records(config, parts), tables.read_decisions(config.name, metadata, engine)
        )
        current, first_used = tables.read_members(config.name, metadata, engine)
        result.matched_ids = give_ids(config.name, result, current, first_used)
        stamp = {"run_id": run_id, "timestamp": started, "match_name": config.name}
        evidence = [{**row, "match_name": config.name} for row in result.evidence]
        before = tables.read_latest_evidence(config.name, metadata, engine)
        changed = [
            {**row, **stamp, "row_id": str(uuid.uuid4()), "rules_version": run["rules_version"]}
            for row in tables.changed_evidence(evidence, before)
        ]
        moved = _moves(current, result, {name: key for name, key, _, _ in frames}, config.id_name)
        moved = [{**row, **stamp, "row_id": str(uuid.uuid4())} for row in moved]
        columns = [f.name for f in contract.model.fields]
        rows = _link_rows(
            frames,
            columns,
            {
                config.id_name: result.matched_ids,
                RECORD_SOURCE: [r[0] for r in result.records.ids],
                RECORD_KEY: [r[1] for r in result.records.ids],
                MATCH_RESULT: result.outcome,
            },
            config.id_name,
            spark,
        )
        tables.write_rows("match_evidence", changed, metadata, engine)
        tables.write_rows("match_members", moved, metadata, engine)
        kept = tables.retention_cutoff(contract, started)
        if kept:
            removed = tables.apply_retention(metadata, config.name, kept[1], engine)
            if removed:
                logger.info(f"Matching '{config.name}': removed {removed:,} rows of history older than {kept[0]}")
        tables.write_rows("match_runs", [{**run, "status": "completed", **result.counts}], metadata, engine)
    except Exception as exc:
        # Only our own messages are known to hold no data.
        detail = str(exc) if isinstance(exc, MatchingError) else type(exc).__name__
        tables.write_evidence_rows("match_runs", [{**run, "status": "failed", "detail": detail}], metadata, engine)
        raise
    return rows, result.counts


def apply_golden_record(contract: Any, df: Any) -> Any:
    """One row per permanent id. Each column takes the first filled-in value, in order of trust."""
    config = contract.golden_record
    computed = ("record_count", "source_count")
    fields = [f.name for f in contract.model.fields if f.name != config.key and f.name not in computed]
    spark = _is_spark(df)
    if not spark:
        df = _as_polars(df)
    absent = [c for c in (config.key, RECORD_SOURCE, RECORD_KEY, *fields) if c not in df.columns]
    if absent:
        raise MatchingError(f"golden_record: the link table has no column {', '.join(absent)}")

    if spark:
        present = [r[0] for r in df.select(RECORD_SOURCE).distinct().collect()]
        unowned = df.where(df[config.key].isNull()).limit(1).count()
    else:
        present = df[RECORD_SOURCE].unique().to_list()
        unowned = df[config.key].null_count()
    unknown = sorted(str(s) for s in present if s not in config.sources)
    if unknown:
        raise MatchingError(f"golden_record: `sources` does not say how far to trust {', '.join(unknown)}")
    if unowned:
        raise MatchingError(f"golden_record: some records have no {config.key}; run the match contract first")

    def order(name: str) -> Dict[str, int]:
        first = config.prefer.get(name, [])
        return {s: n for n, s in enumerate([*first, *(s for s in config.sources if s not in first)])}

    if spark:
        from pyspark.sql import functions as F

        def best(name: str):
            rank = F.coalesce(*[F.when(F.col(RECORD_SOURCE) == s, F.lit(n)) for s, n in order(name).items()])
            filled = F.col(name).isNotNull() & (F.trim(F.col(name).cast("string")) != "")
            packed = F.struct(rank.alias("rank"), F.col(RECORD_KEY).alias("key"), F.col(name).alias("value"))
            return F.min(F.when(filled, packed)).getField("value").alias(name)

        return df.groupBy(config.key).agg(
            *[best(f) for f in fields],
            F.count(F.lit(1)).alias("record_count"),
            F.countDistinct(RECORD_SOURCE).alias("source_count"),
        )
    import polars as pl

    out = (
        df.group_by(config.key)
        .agg(
            pl.len().cast(pl.Int64).alias("record_count"),
            pl.col(RECORD_SOURCE).n_unique().cast(pl.Int64).alias("source_count"),
        )
        .sort(config.key)
    )
    for name in fields:
        filled = pl.col(name).is_not_null()
        if df.schema[name] == pl.Utf8:
            filled = filled & (pl.col(name).str.strip_chars() != "")
        best = (
            df.filter(filled)
            .with_columns(pl.col(RECORD_SOURCE).replace_strict(order(name), return_dtype=pl.Int64).alias("_rank"))
            .sort("_rank", RECORD_KEY)
            .unique(subset=[config.key], keep="first", maintain_order=True)
            .select(config.key, pl.col(name).alias("_best"))
        )
        out = out.join(best, on=config.key, how="left").rename({"_best": name})
    return out


def apply_record_matching(contract: Any, df: Any, engine: str, adapter: Any, run_id: str) -> Tuple[Any, Dict[str, Any]]:
    """The one call the processor makes. Returns the new rows and what to show in the trace."""
    from olc.models.matching import matching_problems

    problems = matching_problems(contract)
    if problems:
        raise MatchingError("; ".join(problems))
    if engine not in ENGINES:
        raise MatchingError(f"record matching does not run on the {engine} engine yet ({', '.join(ENGINES)})")
    began = time.perf_counter()
    if contract.golden_record is not None:
        return apply_golden_record(contract, df), {"step": "Golden record"}
    rows, counts = apply_match(contract, df, engine, adapter, run_id)
    logger.info(
        f"Matched '{contract.match.name}': {counts['records_read']:,} records are {counts['ids_found']:,} "
        f"({counts['pairs_matched']:,} pairs joined, {counts['pairs_for_review']:,} for review) "
        f"in {time.perf_counter() - began:.1f}s"
    )
    return rows, {"step": f"Record matching ({contract.match.method})", **counts}
