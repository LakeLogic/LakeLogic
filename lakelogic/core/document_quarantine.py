"""When rejected DOCUMENTS fail a run (``quarantine.documents`` in the contract).

A table of rows fails its run when it rejects more than it keeps. That says nothing about
documents: they arrive a few at a time, so one blurred photo can be a whole batch. But a supplier
changing its layout rejects every document after it, and that must not pass as a warning. So the
share is judged over a number of documents, counting earlier runs when the batch is smaller
(owner, 2026-12-12). The pipeline and the quality service level both ask :func:`over_the_limit`.
"""

from typing import Any, Iterable, List, NamedTuple, Optional, Tuple

FAIL_ABOVE_REJECTED = 0.5
OVER_AT_LEAST = 10


class Limit(NamedTuple):
    share: float = FAIL_ABOVE_REJECTED
    documents: int = OVER_AT_LEAST


def _get(obj: Any, key: str) -> Any:
    return obj.get(key) if isinstance(obj, dict) else getattr(obj, key, None)


def reads_documents(contract: Any) -> bool:
    """Whether a contract (object or dict) reads a folder of documents, one or more rows each. A
    model reading a text COLUMN of a table does not: its rows are rows."""
    extraction = _get(contract, "extraction")
    if not extraction:
        return False
    from lakelogic.engines.llm import FILE_PROVIDERS

    return _get(extraction, "provider") in FILE_PROVIDERS or bool(_get(extraction, "preprocessing"))


def limit_of(contract: Any) -> Limit:
    """The contract's own limit, or the default where it names none."""
    spec = _get(_get(contract, "quarantine") or {}, "documents") or {}
    share, documents = _get(spec, "fail_above_rejected"), _get(spec, "over_at_least")
    return Limit(
        FAIL_ABOVE_REJECTED if share is None else float(share), OVER_AT_LEAST if documents is None else int(documents)
    )


def _documents_in(frame: Any, column: str) -> set:
    names = getattr(frame, "columns", None)  # pandas gives an Index, which has no true or false
    if names is None or column not in list(names):
        return set()
    if hasattr(frame, "sparkSession"):
        return {r[0] for r in frame.select(column).distinct().collect()} - {None}
    if hasattr(frame, "collect"):  # a lazy Polars frame
        frame = frame.select(column).collect()
    values = frame[column]
    return set(values.to_list() if hasattr(values, "to_list") else values) - {None}


def count_documents(contract: Any, good: Any, bad: Any) -> Optional[Tuple[int, int]]:
    """``(read, rejected)`` DOCUMENTS of one batch, not rows: a document is rejected when nothing of
    it was kept. None when no column names the document."""
    from lakelogic.engines.llm import _FILE_PATH_COLUMNS

    named = _get(_get(_get(contract, "extraction") or {}, "preprocessing") or {}, "file_column")
    for column in filter(None, (named, *_FILE_PATH_COLUMNS)):
        kept, refused = _documents_in(good, column), _documents_in(bad, column)
        if kept or refused:
            return len(kept | refused), len(refused - kept)
    return None


def over_the_limit(read: int, rejected: int, limit: Limit, earlier: Iterable[Tuple[int, int]] = ()) -> Optional[str]:
    """Why these documents fail the run, or None.

    ``earlier``: ``(read, rejected)`` of the runs before, newest first, read only for a batch smaller
    than the limit's. A batch with nothing rejected never fails on them: the documents before it were
    already judged, and the contract may since have been put right.
    """
    if not read or not rejected:
        return None
    total, refused, runs = read, float(rejected), 0
    if total < limit.documents:
        for before, refused_before in earlier:
            if not before:
                continue
            take = min(before, limit.documents - total)
            total, refused, runs = total + take, refused + refused_before * take / before, runs + 1
            if total >= limit.documents:
                break
    if total < limit.documents or refused / total <= limit.share:
        return None
    over = f"the last {total} documents" if runs else f"{total} documents"
    return (
        f"{refused / total:.0%} of {over} were rejected, more than the {limit.share:.0%} this contract allows "
        f"(quarantine.documents). A changed layout rejects every document after it: check the newest ones "
        f"in quarantine against the contract's fields"
    )


def earlier_documents(metadata: Any, datasets: List[str], layer: Optional[str], read: int, limit: Limit, engine: Any):
    """The runs :func:`over_the_limit` needs, looked up only when this batch is too small alone."""
    if read >= limit.documents:
        return []
    from lakelogic.core.run_log import recent_document_counts

    return recent_document_counts(metadata or {}, [d for d in datasets if d], layer, limit.documents, engine)
