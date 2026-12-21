"""Reading MANY documents: the spending limit, several model calls at once, and a Spark cluster.

Three parts, used by the two places a batch of documents is read (``engines.llm.extract_batch``
and ``DataProcessor``'s file readers):

* :class:`ModelBudget` - ``extraction.max_cost_per_run``, shared by every call of a run.
* :func:`in_order` - ``extraction.concurrency`` model calls at once, results in the given order.
* :func:`read_on_cluster` - a free, local reading (PDF text, OCR) done by Spark's workers.

Only the free reading goes to the workers. Model calls stay on the driver: the key never leaves
it, one place knows what has been spent, and a provider's rate limit is per account, so more
machines would not make the calls faster.
"""

from __future__ import annotations

import json
import os
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Dict, List, Optional, Sequence
from urllib.parse import unquote

from loguru import logger

#: Fewer documents than this are read on the driver: starting the workers costs more than it saves.
CLUSTER_FROM = 16
#: Documents per Spark job, so what comes back to the driver at once stays bounded.
CLUSTER_CHUNK = 500


class ModelBudget:
    """What a run may spend on model calls. ``limit`` None: no limit.

    A call's cost is known only after it, so calls in flight are assumed to cost as much as the
    dearest so far, and the first one runs alone. A run therefore passes its limit by one
    document at most, as it does when documents are read one at a time."""

    def __init__(self, limit: Optional[float] = None):
        self.limit = float(limit) if limit else None
        self.spent = 0.0
        self.unpriced = 0  # calls whose model has no known price: not counted as $0
        self._dearest: Optional[float] = None
        self._in_flight = 0
        self._changed = threading.Condition()

    def start(self) -> bool:
        """Whether another call may be made. Every True must be followed by :meth:`done`."""
        with self._changed:
            while self.limit is not None:
                if self.spent >= self.limit:
                    return False
                if not self._in_flight:
                    break
                if self._dearest is not None and self.spent + self._in_flight * self._dearest < self.limit:
                    break
                self._changed.wait()
            self._in_flight += 1
            return True

    def done(self, cost: Optional[float]) -> None:
        with self._changed:
            self._in_flight -= 1
            if cost is None:
                self.unpriced += 1
            self.spent += cost or 0.0
            self._dearest = max(self._dearest or 0.0, cost or 0.0)
            self._changed.notify_all()

    @property
    def refusal(self) -> str:
        """Why a document was not sent to the model, as its row says it."""
        return f"{LIMIT_REACHED} (extraction.max_cost_per_run: ${self.limit:g}) before a model could read this document"


#: How the reason starts when a document was not read because the run had spent its limit.
LIMIT_REACHED = "the spending limit was reached"


def in_order(items: Sequence[Any], work: Callable[[Any], Any], at_once: Any) -> List[Any]:
    """``[work(i) for i in items]`` with up to ``at_once`` running together."""
    workers = min(max(1, int(at_once or 1)), len(items) or 1)
    if workers == 1:
        return [work(i) for i in items]
    with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="lakelogic-model") as pool:
        return list(pool.map(work, items))


# ── Spark's workers ──────────────────────────────────────────────────────────


def _same_file(path: Any) -> str:
    """One spelling for a file Spark lists and the pipeline names: ``dbfs:/Volumes/a%20b.pdf`` is
    ``/Volumes/a b.pdf``."""
    text = unquote(str(path)).replace("\\", "/")
    for scheme in ("file:", "dbfs:"):
        if text.lower().startswith(scheme):
            text = text[len(scheme) :]
    scheme, sep, rest = text.partition("://")
    if sep:
        return f"{scheme.lower()}://{rest}"
    text = "/" + text.lstrip("/")
    return text.lower() if os.name == "nt" else text


def _worker(read: Callable[[str], Any]) -> Callable[[str, Any], str]:
    """``read(local_path)`` as a function of a file's path and bytes, answering in JSON."""

    def run(path: str, content: Any) -> str:
        import json
        import os
        import tempfile

        # One core per reader: Spark already runs one reader per core, and OCR taking every core
        # in each of them is slower than one at a time.
        os.environ.setdefault("LAKELOGIC_OCR_THREADS", "1")
        with tempfile.NamedTemporaryFile(suffix=os.path.splitext(str(path))[1], delete=False) as tmp:
            tmp.write(bytes(content or b""))
        try:
            return json.dumps({"got": read(tmp.name)})
        except Exception as exc:  # noqa: BLE001 - the driver reads this one itself, and reports it
            return json.dumps({"error": f"{type(exc).__name__}: {exc}"[:300]})
        finally:
            try:
                os.remove(tmp.name)
            except OSError:
                pass

    return run


def _one_machine(spark: Any) -> bool:
    """Whether Spark runs inside this machine (``local[*]``, a single-node cluster). One OCR reader
    already uses every core, so several sharing a machine gain nothing (2026-12-19: 2.6 s a photo
    for one reader, 3.2 to 6.3 s for four, on 4 cores). Spark Connect does not say, and has workers
    of its own."""
    try:
        return str(spark.sparkContext.master).startswith("local")
    except Exception:  # noqa: BLE001 - Spark Connect has no sparkContext
        return False


def read_on_cluster(spark: Any, paths: Sequence[str], read: Callable[[str], Any]) -> Dict[str, Any]:
    """``{path: read(local copy)}`` for the documents Spark's workers could read.

    ``read`` must give JSON values and needs no key. A path left OUT is the caller's to read: a
    batch too small to be worth it, Spark on one machine, a cluster without the document readers, a file whose reading
    failed there. So a cluster can only make a run faster, never lose a document."""
    if spark is None or len(paths) < CLUSTER_FROM or _one_machine(spark):
        return {}
    names: Dict[str, List[str]] = {}
    for p in paths:
        names.setdefault(_same_file(p), []).append(str(p))
    out: Dict[str, Any] = {}
    problems: List[str] = []
    try:
        from pyspark.sql.functions import udf
        from pyspark.sql.types import StringType

        # A plain UDF, not a pandas one: it takes files a few at a time, where an Arrow batch
        # would hold up to 10,000 of them in one worker's memory.
        reader = udf(_worker(read), StringType()).asNondeterministic()
        for i in range(0, len(paths), CLUSTER_CHUNK):
            chunk = [str(p) for p in paths[i : i + CLUSTER_CHUNK]]
            files = spark.read.format("binaryFile").load(chunk)
            for row in files.select("path", reader("path", "content").alias("reading")).collect():
                reading = json.loads(row["reading"])
                if "error" in reading:
                    problems.append(reading["error"])
                    continue
                for name in names.get(_same_file(row["path"]), ()):
                    out[name] = reading["got"]
    except Exception as exc:  # noqa: BLE001 - whatever the cluster cannot do, the driver can
        logger.warning(f"Documents could not be read on the cluster's workers ({str(exc)[:300]}).")
    left = len(paths) - len(out)
    if left:
        logger.warning(
            f"{left} of {len(paths)} document(s) are read on the driver, one at a time"
            + (f": {problems[0]}" if problems else ".")
        )
    if out:
        logger.info(f"{len(out)} document(s) read on the cluster's workers.")
    return out
