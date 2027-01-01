import os
import sys
import re
import warnings
from lakelogic.core.markers import CARRIED_MARKERS
from lakelogic.engines.llm import FILE_PROVIDERS
from typing import Any, Tuple, Union, Dict, Optional, List, Sequence
from pathlib import Path
from datetime import datetime, timezone

from lakelogic.core.models import DataContract
from olc.models._nested import SOURCE_TYPES
from lakelogic.engines.base import EngineAdapter
from lakelogic.notifications.base import (
    get_notification_adapter,
    render_notification_content,
)
from lakelogic.core.materialization import (
    materialize_dataframe,
    materialize_quarantine,
    write_run_log,
)
from loguru import logger

# ``source.type`` dispatch. The set of kinds is OLC's ``SOURCE_TYPES`` (one definition);
# these two tables say how the engine reads each one, and tests/test_source_type_dispatch.py
# pins that together they cover that set exactly.
#: Kinds with a dedicated reader: ``run_source`` hands off to the named method.
SOURCE_READERS: Dict[str, str] = {
    "dlt": "_run_dlt_source",
    "database": "_run_database_source",
    "sftp": "_run_sftp_source",
}
#: Kinds read from ``source.path`` by the file/table reader.
PATH_READ_SOURCE_TYPES = frozenset({"landing", "stream", "table", "delta", "iceberg"})
assert set(SOURCE_READERS) | PATH_READ_SOURCE_TYPES == set(SOURCE_TYPES), "source.type dispatch drifted from OLC"

#: ``source.type: stream`` + ``options.kind`` read from a broker instead of a folder of files.
KAFKA_STREAM_KINDS = frozenset({"kafka", "eventhubs"})
#: A lakehouse table read as a stream: Delta, or Iceberg (its appended snapshots).
TABLE_STREAM_KINDS = frozenset({"delta", "iceberg"})
#: A landing folder read as a stream: each new file once (Auto Loader on Databricks).
FILE_STREAM_KINDS = frozenset({"files"})
#: A cloud event service: Databricks' built-in source on Spark, a Python reader on Polars / DuckDB.
CLOUD_STREAM_KINDS = frozenset({"kinesis", "pubsub"})


class DatasetRulesFailed(ValueError):
    """A dataset rule failed and the contract says to stop (``fail_pipeline_on_dataset_error``).

    An expected outcome, not a crash: the CLI prints it as one line and exits 1. A ValueError
    subclass, so every caller that caught ValueError still does."""


def _describe_dataset_failure(result: Dict[str, Any]) -> str:
    """One failed dataset rule in words. A ``unique`` rule is compiled to "duplicates < 1", so
    its raw result read ``order_id_unique=1 (expected < 1.0)``; it now reads
    ``order_id_unique: 1 duplicate value(s)`` (fresh-agent test, 2026-11-18)."""
    import re

    name = str(result.get("name") or "rule")
    value = str(result.get("value") or "")
    got = re.match(r"^\s*(-?[\d.]+)\s*\(expected < 1(?:\.0)?\)\s*$", value)
    if got and name.endswith("_unique"):
        n = float(got.group(1))
        return f"{name}: {int(n) if n.is_integer() else n} duplicate value(s)"
    found = re.match(r"^\s*(.+?)\s*\((expected .+)\)\s*$", value)
    if found:
        # "expected < 1.0" -> "must be < 1": whole numbers without ".0", plainer words.
        got = re.sub(r"(\d)\.0\b", r"\1", found.group(1))
        must = re.sub(r"(\d)\.0\b", r"\1", found.group(2)).replace("expected", "must be", 1)
        return f"{name}: got {got}, {must}"
    return f"{name}: {value}" if value else name


def _dataset_failure_policy(quality: Any) -> str:
    """``continue`` / ``stop`` / ``quarantine``: ``quality.on_dataset_failure``, else ``stop``
    when the older ``fail_pipeline_on_dataset_error`` is set, else ``continue``."""
    if quality is None:
        return "continue"
    policy = getattr(quality, "dataset_failure_policy", None)
    if isinstance(policy, str):
        return policy
    explicit = getattr(quality, "on_dataset_failure", None)
    if explicit:
        return str(explicit)
    return "stop" if getattr(quality, "fail_pipeline_on_dataset_error", False) else "continue"


def _quarantine_failing_groups(
    adapter: Any, good_df: Any, failures: List[Dict[str, Any]], scope: List[str], dataset: Optional[str]
) -> Optional[Tuple[Any, Any, str]]:
    """Split the batch by ``quality.quarantine_scope``: rerun each failed dataset rule on every
    group (the engine's own compiled SQL and bounds) and return ``(good rows, rows of the
    groups that failed, reason)``. None - quarantine the whole batch - when the frame is not
    Polars, a scope column is missing, or no single group fails on its own."""
    try:
        import polars as pl
    except ImportError:  # pragma: no cover
        return None
    if not isinstance(good_df, pl.DataFrame) or not good_df.height or any(c not in good_df.columns for c in scope):
        return None
    failed_names = {r.get("name") for r in failures}
    rules = [
        r
        for r in (adapter.get_dataset_rules() if hasattr(adapter, "get_dataset_rules") else [])
        if getattr(r, "name", None) in failed_names and getattr(r, "sql", None)
    ]
    if not rules:
        return None
    bad_keys: Dict[Tuple[Any, ...], List[str]] = {}

    from lakelogic.engines.base import dataset_rule_verdict

    def _ok(rule: Any, val: Any) -> bool:
        return dataset_rule_verdict(rule, val)[0]

    # One GROUP BY query per rule where the rule is a plain aggregate (the common case): one SQL
    # call per group cost 0.76 s for 1,000 symbols (2026-11-19). Rules it cannot rewrite safely
    # keep the per-group loop below.
    from lakelogic.engines.polars_sql import SQLContext

    looped = []
    for rule in rules:
        grouped = _grouped_rule_values(rule.sql.replace("{dataset}", dataset or "source"), good_df, scope, dataset)
        if grouped is None:
            looped.append(rule)
            continue
        values, empty_value = grouped
        values = {_group_key(k): v for k, v in values.items()}
        for keys in good_df.select(scope).unique(maintain_order=True).iter_rows():
            gk = _group_key(keys)
            if gk not in values and empty_value is None:
                continue  # the rule's WHERE matched none of this group's rows: nothing broke it
            if not _ok(rule, values.get(gk, empty_value)):
                bad_keys.setdefault(tuple(keys), []).append(rule.name)
    rules = looped
    for keys, group in good_df.group_by(scope, maintain_order=True) if rules else []:
        ctx = SQLContext(source=group, eager=True)
        if dataset and dataset != "source":
            ctx.register(dataset, group)
        for rule in rules:
            _sql = rule.sql.replace("{dataset}", dataset or "source")
            try:
                val = ctx.execute(_sql).row(0)[0]
            except Exception:  # noqa: BLE001 - a rule that cannot run per group decides nothing
                continue
            if val is None:
                from lakelogic.engines.base import null_means_no_rows

                if null_means_no_rows(_sql, lambda q: ctx.execute(q).row(0)[0]):
                    continue
            if not _ok(rule, val):
                bad_keys.setdefault(tuple(keys), []).append(rule.name)
    if not bad_keys:
        return None
    marks = pl.DataFrame([dict(zip(scope, k)) for k in bad_keys], schema={c: good_df.schema[c] for c in scope})
    # A NULL scope value is a group too: a plain join never matches NULL, so a failing NULL
    # group was neither quarantined nor held back and its rows reached the target (2026-11-19).
    try:
        failed = good_df.join(marks, on=scope, how="semi", nulls_equal=True)
        kept = good_df.join(marks, on=scope, how="anti", nulls_equal=True)
    except TypeError:  # polars before 1.24 calls it join_nulls
        failed = good_df.join(marks, on=scope, how="semi", join_nulls=True)
        kept = good_df.join(marks, on=scope, how="anti", join_nulls=True)
    if kept.height == 0:
        # Every group failed: that is the whole batch, and it must be treated as one (nothing
        # reaches the target, batch_quarantined is set), not as an empty "good" batch.
        return None
    shown = ", ".join(
        "/".join(str(v) for v in k) + " (" + ", ".join(sorted(set(n))) + ")" for k, n in list(bad_keys.items())[:5]
    )
    if len(bad_keys) > 5:
        shown += f" and {len(bad_keys) - 5} more"
    return kept, failed, f"{len(bad_keys)} {'/'.join(scope)} group(s) failed: {shown}"


def _group_key(keys) -> tuple:
    """A group key that finds itself again: NaN never equals NaN, so a NaN group looked up by
    value fell back to the empty-group answer and its failing rows passed (2026-11-19)."""
    return tuple("__ll_nan__" if isinstance(v, float) and v != v else v for v in keys)


def _grouped_rule_values(sql: str, frame: Any, scope: List[str], dataset: Optional[str]):
    """``({group key tuple: value}, value for a group the WHERE leaves empty)`` from ONE query,
    or None when the rule is not a single-aggregate SELECT over one table (no GROUP BY,
    HAVING, join, subquery, window or DISTINCT) and must be checked group by group."""
    try:
        import sqlglot
        from sqlglot import exp

        from lakelogic.engines.polars_sql import SQLContext

        tree = sqlglot.parse_one(sql, read="duckdb")
        if not isinstance(tree, exp.Select) or len(tree.expressions) != 1:
            return None
        if any(tree.args.get(k) for k in ("group", "having", "joins", "distinct", "qualify", "order", "limit")):
            return None
        if tree.find(exp.Subquery) or tree.find(exp.Window) or len(list(tree.find_all(exp.Select))) > 1:
            return None
        if not tree.expressions[0].find(exp.AggFunc):
            return None
        names = [f"__ll_g{i}" for i in range(len(scope))]
        grouped = tree.copy()
        grouped.set(
            "expressions",
            [exp.alias_(tree.expressions[0].copy(), "__ll_v")]
            + [exp.alias_(exp.column(c, quoted=True), n) for c, n in zip(scope, names)],
        )
        grouped.set("group", exp.Group(expressions=[exp.column(c, quoted=True) for c in scope]))

        def _run(df):
            ctx = SQLContext(source=df, eager=True)
            if dataset and dataset != "source":
                ctx.register(dataset, df)
            return ctx

        out = _run(frame).execute(grouped.sql(dialect="duckdb"))
        empty = _run(frame.clear()).execute(sql).row(0)[0]
        values = {tuple(r[1:]): r[0] for r in out.select(["__ll_v"] + names).iter_rows()}
        return values, empty
    except Exception:  # noqa: BLE001 - anything unusual is checked group by group
        return None


def _quarantine_whole_batch(good_df: Any, bad_df: Any, reason: str) -> Tuple[Any, Any]:
    """Every row of the batch into quarantine: good rows join the bad ones, tagged with
    ``reason`` in the same columns a failed row carries. Returns ``(empty good, all bad)``.
    Rows already quarantined keep their own reasons."""
    try:
        import polars as pl

        if isinstance(good_df, pl.DataFrame):
            tagged = good_df.with_columns(
                pl.lit([reason], dtype=pl.List(pl.Utf8)).alias("_lakelogic_errors"),
                pl.lit(["dataset"], dtype=pl.List(pl.Utf8)).alias("_lakelogic_categories"),
                pl.lit("active").alias("quarantine_state"),
                pl.lit(False).alias("quarantine_reprocessed"),
            )
            frames = [f for f in (bad_df, tagged) if f is not None and f.height]
            all_bad = pl.concat(frames, how="diagonal_relaxed") if frames else tagged
            return good_df.clear(), all_bad
    except ImportError:  # pragma: no cover - polars is a core dependency
        pass
    if hasattr(good_df, "sparkSession"):  # pragma: no cover - needs a Spark session
        from pyspark.sql import functions as F

        tagged = (
            good_df.withColumn("_lakelogic_errors", F.array(F.lit(reason)))
            .withColumn("_lakelogic_categories", F.array(F.lit("dataset")))
            .withColumn("quarantine_state", F.lit("active"))
            .withColumn("quarantine_reprocessed", F.lit(False))
        )
        all_bad = bad_df.unionByName(tagged, allowMissingColumns=True) if bad_df is not None else tagged
        return good_df.limit(0), all_bad
    import pandas as pd

    tagged = good_df.copy()
    tagged["_lakelogic_errors"] = [[reason] for _ in range(len(tagged))]
    tagged["_lakelogic_categories"] = [["dataset"] for _ in range(len(tagged))]
    tagged["quarantine_state"] = "active"
    tagged["quarantine_reprocessed"] = False
    all_bad = pd.concat([bad_df, tagged], ignore_index=True) if bad_df is not None else tagged
    return good_df.iloc[0:0], all_bad


_EXTENSION_FORMATS = {
    ".csv": "csv",
    ".tsv": "csv",
    ".parquet": "parquet",
    ".json": "json",
    ".jsonl": "ndjson",
    ".ndjson": "ndjson",
    ".xlsx": "excel",
    ".xls": "excel",
    ".xml": "xml",
    ".avro": "avro",
    ".orc": "orc",
}


def _format_from_extension(path: str) -> Optional[str]:
    """The format a file path's extension names (``orders.csv`` -> ``csv``), or None for a folder,
    a glob without one, or an unknown extension. Compressed files use the inner extension."""
    p = path.lower().rstrip("/\\")
    for comp in (".gz", ".bz2", ".zst", ".snappy"):
        if p.endswith(comp):
            p = p[: -len(comp)]
    for ext, fmt in _EXTENSION_FORMATS.items():
        if p.endswith(ext):
            return fmt
    return None


def _duckdb_with_extension(ext: str):
    """A DuckDB connection with a database extension loaded, or None when it cannot load.

    The caller then reads without DuckDB. Only the extension itself falls back: a wrong password
    or a missing table still raises.
    """
    import duckdb

    from lakelogic.engines.duckdb_version import ExtensionUnavailable, load_extension

    con = duckdb.connect()
    try:
        load_extension(con, ext)
        return con
    except ExtensionUnavailable as e:
        con.close()
        logger.warning(f"This source is read without DuckDB's own reader. {e}")
        return None


def _same_file(path: Any) -> str:
    """One spelling per file: Spark says ``file:///C:/in/a%20b.csv`` for ``C:\\in\\a b.csv``."""
    from urllib.parse import unquote

    text = str(path or "").replace("\\", "/")
    if text.lower().startswith("file:"):
        text = unquote(text[5:])
    elif "://" in text:
        return unquote(text)
    text = "/" + text.lstrip("/")
    return text.lower() if re.match(r"^/[A-Za-z]:/", text) else text


def _read_database(query: str, uri: str):
    """Run ``query`` in the database at ``uri``: with ConnectorX when installed, else its Python driver.

    ConnectorX is in none of LakeLogic's extras, so ``pip install lakelogic[postgresql]`` could read
    in batches (``fetch_size``) but failed every ordinary read (found 2026-12-25).
    """
    import polars as pl

    if uri.lower().startswith("sqlite:"):
        path = uri.split("://", 1)[1]
        return _read_sqlite(query, path[1:] if path.startswith("/") else path)
    try:
        return pl.read_database_uri(query, uri)
    except ImportError:
        pass
    try:
        import sqlalchemy

        engine = sqlalchemy.create_engine(_sqlalchemy_db_uri(uri))
        try:
            with engine.connect() as conn:
                return pl.read_database(query, connection=conn, infer_schema_length=None)
        finally:
            engine.dispose()
    except ImportError as e:
        scheme = uri.split("://", 1)[0].split("+", 1)[0].lower()
        extra = {
            "postgres": "postgresql",
            "postgresql": "postgresql",
            "mysql": "mysql",
            "mssql": "azuresql",
            "sqlserver": "azuresql",
        }.get(scheme, "sql")
        raise ImportError(
            f"Reading this database needs {getattr(e, 'name', None) or 'a driver'}, which is not installed. "
            f'Run: pip install "lakelogic[{extra}]"'
        ) from e


def _read_sqlite(query: str, path: str):
    """Run ``query`` in a SQLite file, opened read-only, with Python's own reader."""
    import sqlite3
    from pathlib import Path

    import polars as pl

    con = sqlite3.connect(f"{Path(path).resolve().as_uri()}?mode=ro", uri=True)
    try:
        return pl.read_database(query, con, infer_schema_length=None)
    finally:
        con.close()


def _sqlite_absolute(uri: Optional[str]) -> Optional[str]:
    """``sqlite:///data/x.db`` is RELATIVE (SQLAlchemy's convention) — ConnectorX read it as ``/data``.

    Make it absolute against the working directory so every reader agrees.
    """
    if not uri or not str(uri).lower().startswith("sqlite:///"):
        return uri
    rest = str(uri)[len("sqlite:///") :]
    if rest.startswith("/") or re.match(r"^[A-Za-z]:[/\\]", rest) or rest.startswith(":memory:"):
        return uri
    return "sqlite:///" + Path(rest).resolve().as_posix()


_FABRIC_MOUNT = "/lakehouse/default/"


def _spark_checkpoint(checkpoint: str, folder: str) -> str:
    """A checkpoint Spark can write. Fabric's ``/lakehouse/default/`` is a mount only Python
    sees: Spark sent it to OneLake as a lakehouse named "lakehouse" and got 400 (2026-11-01).
    Such a checkpoint moves to ``Files/_checkpoints/`` in the source folder's lakehouse."""
    if not checkpoint.startswith(_FABRIC_MOUNT) or ".Lakehouse/Files/" not in folder:
        return checkpoint
    name = checkpoint.rstrip("/").rsplit("/", 1)[-1]
    return folder.split(".Lakehouse/Files/")[0] + f".Lakehouse/Files/_checkpoints/{name}"


def _stream_kind(source: Any) -> Optional[str]:
    if source is None or getattr(source, "type", None) != "stream":
        return None
    kind = (getattr(source, "options", None) or {}).get("kind")
    return str(kind).lower() if kind else None


def _delta_stream_as_incremental_table(source: Any) -> Any:
    """A ``kind: delta`` stream source as the incremental table read engines without streaming do."""
    o = dict(getattr(source, "options", None) or {})
    table = str(o.get("table") or getattr(source, "path", "") or "").strip()
    path = table if table.startswith("table:") else f"table:{table}"
    return source.model_copy(
        update={
            "type": "table",
            "path": path,
            "options": None,
            "load_mode": "incremental",  # a stream read as a table: only what is new
            "watermark_field": getattr(source, "watermark_field", None) or "_lakelogic_processed_at",
        }
    )


def _with_input_file(stream: Any) -> Any:
    """Each streamed row's own file, as ``INPUT_FILE_COLUMN``: lineage writes it to
    ``_lakelogic_source``, which a stream run has no single path for (it was empty, 2026-10-27)."""
    from pyspark.sql import functions as F

    from lakelogic.core.lineage import INPUT_FILE_COLUMN

    return stream.withColumn(INPUT_FILE_COLUMN, F.col("_metadata.file_path"))


def _file_stream_as_incremental_landing(source: Any) -> Any:
    """A ``kind: files`` stream as the incremental landing read engines without streaming do:
    the same folder, only the files that are new."""
    return source.model_copy(update={"type": "landing", "options": None, "load_mode": "incremental"})


FILE_CHECKPOINT_NAME = "lakelogic_files.json"


def _file_checkpoint_uri(checkpoint: str) -> str:
    return str(checkpoint).replace("\\", "/").rstrip("/") + "/" + FILE_CHECKPOINT_NAME


class _LocalCheckpointFS:
    """The few filesystem calls the file-stream checkpoint makes, on local disk, with the stdlib.

    fsspec ships only in the ``azure`` extra, so a local checkpoint must not need it: a BigQuery
    install (``lakelogic[polars,cloud,...]``) failed every ``kind: files`` stream with
    "No module named 'fsspec'" while its landing folder and checkpoint were both on local disk."""

    @staticmethod
    def exists(p: str) -> bool:
        return Path(p).exists()

    @staticmethod
    def open(p: str, mode: str = "r", encoding: str = "utf-8") -> Any:
        return open(p, mode, encoding=encoding)

    @staticmethod
    def makedirs(p: str, exist_ok: bool = True) -> None:
        Path(p).mkdir(parents=True, exist_ok=exist_ok)

    @staticmethod
    def rm(p: str) -> None:
        Path(p).unlink()

    @staticmethod
    def mv(src: str, dst: str) -> None:
        os.replace(src, dst)


def _checkpoint_fs(uri: str) -> Tuple[Any, str]:
    """``(filesystem, path)`` for a checkpoint: the stdlib for a local path, fsspec for a URI."""
    from lakelogic.core.paths import is_uri_path

    if not is_uri_path(uri):
        return _LocalCheckpointFS(), uri
    import fsspec

    return fsspec.core.url_to_fs(uri)


def read_file_checkpoint(checkpoint: str) -> Dict[str, float]:
    """The files a ``kind: files`` stream has already committed: ``{path: mtime}``.

    Off Spark there is no Structured Streaming checkpoint, so LakeLogic keeps its own at the
    same ``options.checkpoint`` location. Same semantics as Spark's file source: a file is read
    once, by its path, however old its mtime or partition folder."""
    import json as _json

    uri = _file_checkpoint_uri(checkpoint)
    try:
        fs, fpath = _checkpoint_fs(uri)
        if not fs.exists(fpath):
            return {}
        with fs.open(fpath, "r", encoding="utf-8") as f:
            data = _json.load(f)
        return {str(k): float(v or 0) for k, v in (data.get("files") or {}).items()}
    except Exception as exc:
        logger.warning(f"File stream checkpoint {uri} unreadable ({exc}); treating every file as new.")
        return {}


def commit_file_checkpoint(checkpoint: str, files: List[Dict[str, Any]]) -> None:
    """Add ``files`` (``{path, mtime}``) to the checkpoint, written whole then moved into place."""
    import json as _json

    if not files:
        return
    done = read_file_checkpoint(checkpoint)
    for f in files:
        done[str(f.get("path"))] = float(f.get("mtime") or 0)
    uri = _file_checkpoint_uri(checkpoint)
    fs, fpath = _checkpoint_fs(uri)
    parent = fpath.rsplit("/", 1)[0]
    try:
        fs.makedirs(parent, exist_ok=True)
    except Exception:
        pass
    tmp = fpath + ".tmp"
    with fs.open(tmp, "w", encoding="utf-8") as f:
        _json.dump({"version": 1, "files": done}, f, indent=0)
    try:
        if fs.exists(fpath):
            fs.rm(fpath)
    except Exception:
        pass
    fs.mv(tmp, fpath)


def _env_secret(options: Dict[str, Any], key: str) -> Optional[str]:
    """``options[key]`` resolved from the environment; a literal secret in a contract is refused."""
    from lakelogic.core.materialization import _resolve_env_value

    raw = options.get(key)
    if raw is None:
        return None
    if not str(raw).strip().startswith(("env:", "${ENV:")):
        raise ValueError(
            f"source.options.{key} must reference an environment variable (env:VAR) — "
            "secrets are never written into a contract"
        )
    # A secret piped into a store usually ends with a line break (PowerShell adds \r\n): it broke
    # the Kafka login string, "Value not specified for key ' password='" (2026-10-27).
    val = (_resolve_env_value(str(raw)) or "").strip()
    if not val or val == raw:
        raise ValueError(f"source.options.{key}: the environment variable in {raw!r} is not set")
    return val


def _kinesis_stream_settings(source: Any) -> Dict[str, Any]:
    """The Kinesis settings a ``kind: kinesis`` contract declares, secrets resolved.

    ``options``: ``stream`` (default ``source.path``), ``region`` (``env:VAR`` allowed),
    ``starting_position`` (earliest | latest), and either ``role_arn`` (an IAM role the compute
    can assume) or ``access_key_id`` + ``secret_access_key`` (both ``env:VAR``); neither means the
    compute's own identity. ``checkpoint``, ``trigger``, ``processing_time`` as for Kafka.
    """
    from lakelogic.core.materialization import _resolve_env_value

    o = dict(getattr(source, "options", None) or {})
    stream = o.get("stream") or getattr(source, "path", None)
    if not stream:
        raise ValueError("kind: kinesis needs source.options.stream (or source.path)")
    region = _resolve_env_value(str(o["region"])) if o.get("region") else None
    if not region:
        raise ValueError("kind: kinesis needs source.options.region")
    auth: Dict[str, str] = {}
    if o.get("role_arn"):
        auth["roleArn"] = _resolve_env_value(str(o["role_arn"]))
    key_id, secret = _env_secret(o, "access_key_id"), _env_secret(o, "secret_access_key")
    if bool(key_id) != bool(secret):
        raise ValueError("kind: kinesis needs both access_key_id and secret_access_key, or neither")
    if key_id:
        auth.update({"awsAccessKey": key_id, "awsSecretKey": secret})
    return {
        "kind": "kinesis",
        "stream": str(stream),
        "region": region,
        "starting_position": str(o.get("starting_position") or "earliest"),
        "checkpoint": o.get("checkpoint"),
        "trigger": str(o.get("trigger") or "available_now"),
        "processing_time": o.get("processing_time"),
        "batch_size": int(o.get("batch_size") or 1000),
        "auth": auth,
    }


def _pubsub_stream_settings(source: Any) -> Dict[str, Any]:
    """The Pub/Sub settings a ``kind: pubsub`` contract declares, the login resolved.

    ``options``: ``subscription`` (default ``source.path``), ``topic`` (default: the
    subscription), ``project`` (``env:VAR`` allowed) and ``credentials_json: env:VAR``, a service
    account key file's JSON kept whole in one secret; neither means the compute's own identity.
    """
    import json as _json

    from lakelogic.core.materialization import _resolve_env_value

    o = dict(getattr(source, "options", None) or {})
    subscription = o.get("subscription") or getattr(source, "path", None)
    if not subscription:
        raise ValueError("kind: pubsub needs source.options.subscription (or source.path)")
    project = _resolve_env_value(str(o["project"])) if o.get("project") else None
    if not project:
        raise ValueError("kind: pubsub needs source.options.project")
    auth: Dict[str, str] = {}
    info: Optional[Dict[str, Any]] = None
    raw = _env_secret(o, "credentials_json")
    if raw:
        try:
            key = _json.loads(raw)
        except ValueError as exc:
            raise ValueError("source.options.credentials_json: the secret is not a service account key's JSON") from exc
        missing = [k for k in ("client_id", "client_email", "private_key", "private_key_id") if not key.get(k)]
        if missing:
            raise ValueError(f"source.options.credentials_json: the key has no {', '.join(missing)}")
        info = key
        auth = {
            "clientId": key["client_id"],
            "clientEmail": key["client_email"],
            "privateKey": key["private_key"],
            "privateKeyId": key["private_key_id"],
        }
    return {
        "kind": "pubsub",
        "subscription": str(subscription),
        "topic": str(o.get("topic") or subscription),
        "project": project,
        "checkpoint": o.get("checkpoint"),
        "trigger": str(o.get("trigger") or "available_now"),
        "processing_time": o.get("processing_time"),
        "batch_size": int(o.get("batch_size") or 1000),
        "auth": auth,
        # The whole key, for the Python reader (Polars / DuckDB); Spark takes ``auth``.
        "credentials_info": info,
    }


def _jaas_quote(value: Any) -> str:
    """A value inside a JAAS ``key="..."`` pair, with backslashes and quotes escaped so a password
    holding either still parses."""
    return str(value or "").replace("\\", "\\\\").replace('"', '\\"')


def _plain_login_module() -> str:
    """The SASL PLAIN login class Spark's Kafka source needs on THIS runtime.

    Databricks ships its Kafka client shaded under ``kafkashaded.``, so the open-source class name
    does not load there and an Event Hubs (or any SASL) stream fails to log in. Every Databricks
    runtime, serverless included, sets ``DATABRICKS_RUNTIME_VERSION``.
    """
    name = "org.apache.kafka.common.security.plain.PlainLoginModule"
    return f"kafkashaded.{name}" if os.environ.get("DATABRICKS_RUNTIME_VERSION") else name


def _kafka_stream_settings(source: Any) -> Dict[str, Any]:
    """The broker settings a ``source.type: stream`` contract declares, secrets resolved.

    ``options``: ``kind`` (kafka | eventhubs), ``topic`` (default: ``source.path``), ``brokers``
    (``env:VAR`` allowed), ``group_id``, ``starting_offsets`` (earliest | latest), ``checkpoint``
    (an ``s3://`` / ``abfss://`` / ``gs://`` location keeps it beside the data — the durable store,
    so a fresh container resumes; a local path is a SQLite file for Polars/DuckDB, a folder for
    Spark; default ``$LAKELOGIC_CHECKPOINT_ROOT/<dataset>`` when that is set, else
    ``_checkpoints/<dataset>`` next to the contract), ``batch_size``, ``trigger``
    (available_now | continuous), ``processing_time``, ``max_offsets_per_trigger``, and auth:
    ``security_protocol``, ``sasl_mechanism``,
    ``sasl_username``, ``sasl_password``. ``kind: eventhubs`` needs only ``connection_string``: it
    fills SASL_SSL / PLAIN / ``$ConnectionString`` and the namespace's port 9093. Secrets must be
    ``env:VAR`` or ``${ENV:VAR}`` — a literal password in a contract is refused.
    """
    from lakelogic.core.materialization import _resolve_env_value

    o = dict(getattr(source, "options", None) or {})
    kind = str(o.get("kind")).lower()

    def secret(key: str) -> Optional[str]:
        raw = o.get(key)
        if raw is None:
            return None
        if not str(raw).strip().startswith(("env:", "${ENV:")):
            raise ValueError(
                f"source.options.{key} must reference an environment variable (env:VAR) — "
                "secrets are never written into a contract"
            )
        val = (_resolve_env_value(str(raw)) or "").strip()  # a piped secret ends with \n (see _env_secret)
        if not val or val == raw:
            raise ValueError(f"source.options.{key}: the environment variable in {raw!r} is not set")
        return val

    topic = o.get("topic") or getattr(source, "path", None)
    if not topic:
        raise ValueError("A Kafka stream source needs source.options.topic (or source.path)")
    brokers = _resolve_env_value(str(o["brokers"])) if o.get("brokers") else None
    auth: Dict[str, Any] = {}
    if kind == "eventhubs":
        conn = secret("connection_string")
        if not conn:
            raise ValueError("kind: eventhubs needs source.options.connection_string: env:VAR")
        if not brokers:
            ns = next((p.split("=", 1)[1] for p in conn.split(";") if p.lower().startswith("endpoint=")), "")
            brokers = ns.replace("sb://", "").strip("/") + ":9093"
        auth = {
            "security_protocol": "SASL_SSL",
            "sasl_mechanism": "PLAIN",
            "sasl_username": "$ConnectionString",
            "sasl_password": conn,
        }
    else:
        for k in ("security_protocol", "sasl_mechanism"):
            if o.get(k):
                auth[k] = str(o[k])
        if o.get("sasl_username"):
            auth["sasl_username"] = (_resolve_env_value(str(o["sasl_username"])) or "").strip()
        if o.get("sasl_password"):
            auth["sasl_password"] = secret("sasl_password")
    if not brokers:
        raise ValueError("A Kafka stream source needs source.options.brokers")
    return {
        "kind": kind,
        "topic": str(topic),
        "brokers": brokers,
        "group_id": o.get("group_id"),
        "starting_offsets": str(o.get("starting_offsets") or "earliest"),
        "checkpoint": o.get("checkpoint"),
        "batch_size": int(o.get("batch_size") or 1000),
        "trigger": str(o.get("trigger") or "available_now"),
        "processing_time": o.get("processing_time"),
        "max_offsets_per_trigger": o.get("max_offsets_per_trigger"),
        "auth": auth,
        # Parallel sinks on one topic (non-Spark engines): ``workers: N`` in the contract; each
        # process says which one it is with LAKELOGIC_STREAM_WORKER (0 .. N-1).
        **_stream_worker(o),
    }


def _stream_worker(o: Dict[str, Any]) -> Dict[str, int]:
    """``{"workers": N, "worker": i}``: N from ``source.options.workers`` (default 1), i from the
    LAKELOGIC_STREAM_WORKER environment variable. With N > 1 a missing or out-of-range i is
    refused: every worker reading everything would double-process the topic."""
    workers = int(o.get("workers") or 1)
    if workers < 1:
        raise ValueError("source.options.workers must be 1 or more")
    raw = os.environ.get("LAKELOGIC_STREAM_WORKER")
    if workers == 1:
        return {"workers": 1, "worker": 0}
    if raw is None or not str(raw).strip().isdigit() or not (0 <= int(raw) < workers):
        raise ValueError(
            f"source.options.workers is {workers}: set LAKELOGIC_STREAM_WORKER to this process's number "
            f"(0 to {workers - 1}), one per process"
        )
    return {"workers": workers, "worker": int(raw)}


#: The largest earlier worker count a new layout is seeded from (see StreamSink.seed_keys).
MAX_SEED_WORKERS = 16


def stream_worker_keys(name: str, worker: int, workers: int) -> Dict[str, Any]:
    """This worker's checkpoint key and the keys of every other layout it may seed from."""
    base = f"stream::{name}"
    layouts = [base] + [f"{base}#{j}/{m}" for m in range(2, MAX_SEED_WORKERS + 1) for j in range(m)]
    key = base if workers == 1 else f"{base}#{worker}/{workers}"
    # Every key of every OTHER layout (the same layout's other workers own other partitions).
    seeds = [k for k in layouts if not (k == base and workers == 1) and not k.endswith(f"/{workers}")]
    return {"key": key, "seeds": seeds}


class ValidationResult:
    """
    Result object for LakeLogic runs.

    Unpacks as ``good_df, bad_df = processor.run(df)`` for the common
    two-variable pattern.  The raw (pre-validation) frame and the
    execution trace are available via ``.raw`` and ``.trace`` attributes.

    Use ``.source_count``, ``.good_count``, and ``.bad_count`` for
    engine-agnostic row counts (works with Polars, Pandas, Spark, DuckDB).
    """

    def __init__(self, good, bad, raw=None, trace=None, auto_fix_hint: Optional[str] = None):
        self.good = good
        self.bad = bad
        self.raw = raw
        self.trace = trace
        # Populated from contract-defined remediation templates.
        # SaaS layer uses this to surface Zeus AI fix suggestions
        # without embedding LLM calls in the OSS engine.
        self.auto_fix_hint: Optional[str] = auto_fix_hint

    # ── Engine-agnostic row counting ──────────────────────────────
    @staticmethod
    def _count_rows(obj):
        """Return the row count of any DataFrame-like object (Polars, Pandas, Spark, DuckDB)."""
        if obj is None:
            return 0
        # Polars DataFrame / LazyFrame
        if hasattr(obj, "height"):
            return obj.height
        # Spark DataFrame — .count() returns an int directly
        if hasattr(obj, "count") and callable(getattr(obj, "count")):
            try:
                res = obj.count()
                if isinstance(res, int):
                    return res
                # DuckDB relation — .count() returns a cursor
                if hasattr(res, "fetchall"):
                    return res.fetchall()[0][0]
            except Exception:
                pass
        # Pandas / list / anything with len()
        try:
            return len(obj)
        except Exception:
            return 0

    @property
    def source_count(self) -> int:
        """Row count of the raw (pre-validation) data."""
        return self._count_rows(self.raw)

    @property
    def good_count(self) -> int:
        """Row count of records that passed all quality rules."""
        return self._count_rows(self.good)

    @property
    def bad_count(self) -> int:
        """Row count of records routed to quarantine."""
        return self._count_rows(self.bad)

    @property
    def quarantine_ratio(self) -> float:
        """Ratio of bad records to total records (0.0 to 1.0)."""
        total = self.source_count
        if total == 0:
            return 0.0
        return self.bad_count / total

    @property
    def quality_score(self) -> float:
        """Quality score as a percentage (0-100). Calculated as (1 - quarantine_ratio) * 100."""
        return (1 - self.quarantine_ratio) * 100

    # ── Standard dunder methods ───────────────────────────────────
    def __iter__(self):
        yield self.good
        yield self.bad

    def __getitem__(self, idx):
        return [self.good, self.bad][idx]

    def __len__(self):
        return 2

    def __repr__(self):
        return f"ValidationResult(good={self.good_count}, bad={self.bad_count})"


def _whole_number(value, name: str):
    """A database read option that counts something (``fetch_size``, ``partition_num``) as an int.
    Text holding a whole number is accepted; anything else is refused by name."""
    if value is None or isinstance(value, bool):
        return None if value is None else _refuse_count(name, value)
    if isinstance(value, int):
        return value
    text = str(value).strip()
    if text.isdigit():
        return int(text)
    return _refuse_count(name, value)


def _refuse_count(name: str, value):
    raise ValueError(f"source.options.{name} must be a whole number of rows or slices, not {value!r}")


def _quote_table_name(name: str) -> str:
    """Quote each part of ``schema.table`` (or ``db.schema.table``) on its own.

    Quoted whole, ``"housing.tenancies"`` names one table whose name holds a dot, and
    PostgreSQL answers "relation does not exist". A part already quoted is kept as written."""
    parts = [p.strip() for p in str(name).split(".")] if '"' not in str(name) else [str(name)]
    if len(parts) == 1 and '"' in parts[0]:
        return parts[0]
    return ".".join(f'"{p}"' for p in parts)


def _sqlalchemy_uri_to_jdbc(uri: str) -> dict:
    """Translate a SQLAlchemy connection URI into Spark JDBC parameters.

    LakeLogic contracts declare database sources with SQLAlchemy-style URIs
    (``postgresql://user:pass@host:5432/db``, ``mysql+pymysql://...``). Spark's
    JDBC reader needs a different URL shape (``jdbc:postgresql://host:5432/db``)
    plus a driver class, so this maps between them. Parsed with stdlib only — no
    SQLAlchemy dependency required.

    Returns a dict with ``url``, ``driver``, ``jar_hint`` and — when present in the
    URI — ``user`` / ``password``. Raises :class:`ValueError` for dialects with no
    known JDBC mapping (use the polars or duckdb engine for those instead).
    """
    from urllib.parse import unquote, urlparse

    try:
        parsed = urlparse(uri)
    except Exception as e:  # pragma: no cover - defensive parse guard
        raise ValueError(f"Could not parse database URI for Spark JDBC: {e}") from e

    # SQLAlchemy schemes may carry a driver suffix (mysql+pymysql) — the JDBC
    # dialect is the part before the '+'.
    backend = (parsed.scheme or "").split("+")[0].lower()
    host = parsed.hostname or ""
    port = parsed.port
    db = (parsed.path or "").lstrip("/")

    creds: dict = {}
    if parsed.username:
        creds["user"] = unquote(parsed.username)
    if parsed.password:
        creds["password"] = unquote(parsed.password)

    if backend == "sqlite":
        # For SQLite the "database" component is the file path. SQLAlchemy uses
        # sqlite:///relative and sqlite:////absolute — everything after the first
        # three slashes is the path (so absolute paths keep their leading slash).
        sqlite_path = uri.split(":///", 1)[1] if ":///" in uri else db
        return {
            "url": f"jdbc:sqlite:{sqlite_path}",
            "driver": "org.sqlite.JDBC",
            "jar_hint": "org.xerial:sqlite-jdbc",
            **creds,
        }
    if backend == "postgresql":
        return {
            "url": f"jdbc:postgresql://{host}:{port or 5432}/{db}",
            "driver": "org.postgresql.Driver",
            "jar_hint": "org.postgresql:postgresql",
            **creds,
        }
    if backend == "mysql":
        return {
            "url": f"jdbc:mysql://{host}:{port or 3306}/{db}",
            "driver": "com.mysql.cj.jdbc.Driver",
            "jar_hint": "com.mysql:mysql-connector-j",
            **creds,
        }
    if backend in ("mssql", "sqlserver"):
        return {
            "url": f"jdbc:sqlserver://{host}:{port or 1433};databaseName={db}",
            "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
            "jar_hint": "com.microsoft.sqlserver:mssql-jdbc",
            **creds,
        }
    if backend == "oracle":
        return {
            "url": f"jdbc:oracle:thin:@{host}:{port or 1521}/{db}",
            "driver": "oracle.jdbc.OracleDriver",
            "jar_hint": "com.oracle.database.jdbc:ojdbc11",
            **creds,
        }
    raise ValueError(
        f"No Spark JDBC mapping for dialect '{backend}'. Supported: postgresql, mysql, mssql, "
        "oracle, sqlite. Use the polars or duckdb engine for this source, or extend "
        "_sqlalchemy_uri_to_jdbc()."
    )


def _xml_tag(tag: str) -> str:
    """``{namespace}name`` -> ``name``."""
    return tag.rsplit("}", 1)[-1]


def _xml_is_list_of(parent: str, child: str) -> bool:
    """``<items>`` holding ``<item>``: the plural/list naming that marks a list wrapper.

    XML cannot say "a list of one", so ``<items><item/></items>`` would otherwise read as an
    object. Matches ``item``→``items``/``itemes``, ``entry``→``entries``, and ``…List`` /
    ``…_list`` / ``…Collection`` wrappers, case-insensitively.
    """
    p, c = parent.lower(), child.lower()
    return p in (c + "s", c + "es", c + "list", c + "_list", c + "collection") or (
        c.endswith("y") and p == c[:-1] + "ies"
    )


def _xml_value(el: Any) -> Any:
    """An element as a plain value: text for a leaf, a dict for one with children.

    Children that repeat (``<items><item/><item/></items>``) become a list; attributes are
    kept as ``@name`` keys only where the element also has content, so a leaf with no
    attributes stays a plain string.
    """
    children = list(el)
    if not children:
        text = (el.text or "").strip() or None
        if el.attrib:
            out = {f"@{_xml_tag(k)}": v for k, v in el.attrib.items()}
            if text is not None:
                out["#text"] = text
            return out
        return text
    out: Dict[str, Any] = {_xml_tag(k): v for k, v in el.attrib.items()}
    counts: Dict[str, int] = {}
    for ch in children:
        counts[_xml_tag(ch.tag)] = counts.get(_xml_tag(ch.tag), 0) + 1
    only = next(iter(counts)) if len(counts) == 1 else None
    if only and (len(children) > 1 or _xml_is_list_of(_xml_tag(el.tag), only)):
        return [_xml_value(ch) for ch in children]  # a list wrapper: <items><item/>…</items>
    for ch in children:
        name, val = _xml_tag(ch.tag), _xml_value(ch)
        if counts[name] > 1:
            out.setdefault(name, []).append(val)
        else:
            out[name] = val
    return out


def _read_xml_records(path: str, options: Optional[Dict[str, Any]] = None) -> Any:
    """An XML file as a Polars frame: one row per repeated record element.

    Polars has no ``read_xml`` (the old calls raised AttributeError on every XML source,
    found 2026-10-07). Standard library only. The records are the children of the first
    element that has more than one child — so ``<orders><order>…</order>…</orders>`` and
    ``<export><orders><order>…`` both work. A record's attributes and leaf children are text
    columns; a NESTED child (an object, or a repeated element) is a JSON-text column — the
    same shape a nested JSON source lands in, so ``source.flatten_nested``, ``json_extract``
    and ``explode`` treat XML and JSON alike. Namespaces are stripped. Every leaf is text, like
    a raw landing CSV: the typed cast downstream quarantines what does not fit.

    A file holding ONE record (``<orders><order>…</order></orders>``) is still one row: the
    walk stops at a plural wrapper (see ``_xml_is_list_of``). When the layout is unusual, name
    the record element: ``source.options.row_tag: order`` (every ``<order>``, at any depth).
    """
    import json as _json
    import xml.etree.ElementTree as ET

    import polars as pl

    root = ET.parse(path).getroot()
    row_tag = (options or {}).get("row_tag")
    if row_tag:
        elements = [el for el in root.iter() if _xml_tag(el.tag) == row_tag]
    else:
        node = root
        while len(node) == 1 and len(node[0]) > 0 and not _xml_is_list_of(_xml_tag(node.tag), _xml_tag(node[0].tag)):
            node = node[0]
        elements = list(node)
    records = []
    for rec in elements:
        val = _xml_value(rec)
        records.append(val if isinstance(val, dict) else {_xml_tag(rec.tag): val})
    # XML cannot tell a one-element list from an object: <items><item/></items> reads as
    # {"item": {...}} while two items read as a list. A column that is a list in ANY record
    # is a list in every record, so explode sees the same shape for one item or many.
    list_cols = {k for r in records for k, v in r.items() if isinstance(v, list)}
    for r in records:
        for k in list_cols:
            v = r.get(k)
            if v is None or isinstance(v, list):
                continue
            if isinstance(v, dict) and len(v) == 1 and isinstance(next(iter(v.values())), dict):
                v = next(iter(v.values()))  # the wrapper's lone child
            r[k] = [v]
    rows = [
        {k: (_json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list)) else v) for k, v in r.items()}
        for r in records
    ]
    cols: List[str] = []
    for r in rows:
        for k in r:
            if k not in cols:
                cols.append(k)
    return pl.DataFrame({c: [r.get(c) for r in rows] for c in cols}, schema={c: pl.Utf8 for c in cols})


def _xls_rows(path: str, sheet: Optional[str]) -> List[tuple]:
    """Rows of an old-format ``.xls`` (Excel 97-2003) sheet, via ``xlrd``.

    ``openpyxl`` reads only ``.xlsx``; an ``.xls`` used to fail with "File is not a zip file"
    (found 2026-10-07). Finance and ops systems still export ``.xls``. Empty cells are None
    and date cells become ``datetime`` (xlrd stores them as day-count floats).
    """
    try:
        import xlrd
    except ImportError as exc:
        raise ImportError(
            "Reading .xls files needs xlrd: pip install 'lakelogic[polars]' (or pip install xlrd)"
        ) from exc

    book = xlrd.open_workbook(path)
    names = book.sheet_names()
    if sheet is not None and sheet not in names:
        raise ValueError(f"Excel sheet {sheet!r} not found in {path}; sheets: {names}")
    ws = book.sheet_by_name(sheet) if sheet is not None else book.sheet_by_index(0)
    rows = []
    for r in range(ws.nrows):
        row = []
        for c in range(ws.ncols):
            cell = ws.cell(r, c)
            if cell.ctype in (xlrd.XL_CELL_EMPTY, xlrd.XL_CELL_BLANK):
                row.append(None)
            elif cell.ctype == xlrd.XL_CELL_DATE:
                row.append(xlrd.xldate_as_datetime(cell.value, book.datemode))
            else:
                row.append(cell.value)
        rows.append(tuple(row))
    return rows


def _read_excel_polars(path: str, options: Optional[Dict[str, Any]] = None) -> Any:
    """An Excel sheet as a Polars frame, with a reader Core actually installs.

    ``pl.read_excel`` defaults to the ``calamine`` engine, which needs ``fastexcel`` — not a
    LakeLogic dependency — so every Excel source failed with "required package 'fastexcel'
    not found" (found 2026-10-07). Read with ``openpyxl`` (installed by the polars and duckdb
    extras), so the result is the same whichever extras are present.

    ``source.options``:
      * ``sheet_name`` — the tab to read (default: the first sheet);
      * ``header_row`` — the 1-based row holding the column names (default 1); rows above it
        (a title, a logo, notes) are skipped;
      * ``skip_footer`` — rows to drop from the bottom (totals, notes).
    Every value is read as text, like a raw landing CSV; empty rows are dropped.
    """
    import datetime as _dt

    import polars as pl

    opts = options or {}
    if not str(path).lower().endswith(".xls"):
        import openpyxl
    header_row = int(opts.get("header_row") or 1)
    skip_footer = int(opts.get("skip_footer") or 0)
    sheet = opts.get("sheet_name")
    if str(path).lower().endswith(".xls"):
        rows = _xls_rows(path, sheet)
    else:
        wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
        try:
            if sheet is not None and sheet not in wb.sheetnames:
                raise ValueError(f"Excel sheet {sheet!r} not found in {path}; sheets: {wb.sheetnames}")
            ws = wb[sheet] if sheet is not None else wb.worksheets[0]
            rows = list(ws.iter_rows(values_only=True))
        finally:
            wb.close()
    if len(rows) < header_row:
        return pl.DataFrame()
    header = [str(h).strip() if h is not None else f"column_{i + 1}" for i, h in enumerate(rows[header_row - 1])]
    body = rows[header_row : len(rows) - skip_footer if skip_footer else None]
    body = [r for r in body if any(v is not None and str(v).strip() != "" for v in r)]

    def _text(v: Any) -> Optional[str]:
        if v is None:
            return None
        if isinstance(v, float) and v.is_integer():
            return str(int(v))
        if isinstance(v, _dt.datetime):
            # A date-only cell comes back as midnight; "2026-10-01 00:00:00" does not cast
            # to a `date` field, so give the date alone (found 2026-10-07).
            return v.date().isoformat() if v.time() == _dt.time(0) else v.isoformat(sep=" ")
        if isinstance(v, (_dt.date, _dt.time)):
            return v.isoformat()
        return str(v)

    data = {h: [_text(r[i]) if i < len(r) else None for r in body] for i, h in enumerate(header)}
    return pl.DataFrame(data, schema={h: pl.Utf8 for h in header})


RECORD_ERROR_COLUMN = "__type_err__record"
_LOGGING_CONFIGURED = False  # see DataProcessor._configure_logging
_LOGGING_HANDLER: Optional[Tuple[int, Any]] = None  # (loguru id, stream) of LakeLogic's own handler
_GZIP_MAGIC = bytes([0x1F, 0x8B])


def _is_iceberg_table_dir(path: str, source_type: Optional[str] = None, fmt: Optional[str] = None) -> bool:
    """A local directory holding an Iceberg table: ``metadata/`` with at least one metadata file."""
    if "://" in str(path):
        return False
    meta = Path(path) / "metadata"
    # The directory's own shape decides, as `_delta_log` does for Delta: a table directory is
    # never a file to parse, whatever `type`/`format` the contract names.
    return meta.is_dir() and any(meta.glob("*.metadata.json"))


def _read_iceberg_table_dir(path: str) -> Any:
    """An Iceberg table directory as a Polars frame, read through its newest metadata file.

    ``source.type: iceberg`` is documented as "an Iceberg table directory, read by path without
    a catalog", but only Spark could: on Polars and DuckDB the directory went to the FILE reader
    and failed with "expected a file path; ... is a directory".

    The newest metadata is the one ``metadata/version-hint.text`` names, else the highest version
    number among ``*.metadata.json`` (``v3.metadata.json`` or ``00003-<uuid>.metadata.json``).
    A local path is opened through pyiceberg's fsspec file layer: its default (pyarrow) layer
    turns ``C:\\...`` into ``/C:/...`` and cannot open it.
    """
    import re

    import polars as pl
    from pyiceberg.table import StaticTable

    meta = Path(path) / "metadata"
    chosen = None
    hint = meta / "version-hint.text"
    if hint.exists():
        version = hint.read_text(encoding="utf-8").strip()
        for name in (f"v{version}.metadata.json", f"{version}.metadata.json"):
            if (meta / name).exists():
                chosen = meta / name
    if chosen is None:

        def _version(f: Path) -> int:
            m = re.match(r"v?(\d+)", f.name)
            return int(m.group(1)) if m else -1

        chosen = max(meta.glob("*.metadata.json"), key=_version)
    table = StaticTable.from_metadata(
        chosen.resolve().as_uri(), properties={"py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO"}
    )
    return pl.scan_iceberg(table).collect()


def _fixed_width_layout(options: Dict[str, Any], fields: Optional[List[Any]]) -> List[Tuple[str, int, int]]:
    """``[(name, start0, width)]`` from either way a contract can declare a fixed-width layout.

    * ``source.options.columns: [{name, start, width}]`` — ``start`` 1-based, as bank and
      mainframe layout documents print it;
    * ``model.fields[].range: [start, end]`` — 0-based, end-exclusive (``[0, 1]`` is the first
      character), so each field carries its own position.

    The options list wins when both are present. Overlapping ranges are allowed (a layout may
    expose a sub-field), but a range must be non-empty.
    """
    layout: List[Tuple[str, int, int]] = []
    columns = options.get("columns") or []
    for c in columns:
        try:
            name, start, width = str(c["name"]), int(c["start"]), int(c["width"])
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError(f"fixed_width column needs name, start and width: {c!r}") from exc
        if start < 1 or width < 1:
            raise ValueError(f"fixed_width column {name!r}: start and width must be >= 1")
        layout.append((name, start - 1, width))
    if layout:
        return layout
    for f in fields or []:
        rng = getattr(f, "range", None) if not isinstance(f, dict) else f.get("range")
        if rng is None:
            continue
        name = getattr(f, "name", None) if not isinstance(f, dict) else f.get("name")
        try:
            lo, hi = int(rng[0]), int(rng[1])
        except (TypeError, ValueError, IndexError) as exc:
            raise ValueError(f"fixed_width field {name!r}: range must be [start, end], got {rng!r}") from exc
        if lo < 0 or hi <= lo:
            raise ValueError(f"fixed_width field {name!r}: range [{lo}, {hi}] must have 0 <= start < end")
        layout.append((str(name), lo, hi - lo))
    if not layout:
        raise ValueError(
            "source.format 'fixed_width' needs a layout: model.fields[].range: [start, end] "
            "(0-based, end-exclusive) or source.options.columns: [{name, start, width}] (1-based)"
        )
    return layout


def _read_fixed_width(
    path: str,
    options: Optional[Dict[str, Any]] = None,
    *,
    fields: Optional[List[Any]] = None,
    data: Optional[bytes] = None,
) -> Any:
    """A fixed-width file (mainframe, BACS/bank, payroll feeds) as a Polars frame.

    There are no separators: each field sits at fixed character positions. The layout comes
    from the contract (see ``_fixed_width_layout``). Settings, on ``source`` or
    ``source.options``:

      * ``record_length`` — every record's length. Records that differ are QUARANTINED with
        "Line length mismatch: expected 100, got 84" — the value is still sliced, so the bad
        row is readable. A file with no line breaks at all is split every ``record_length``
        characters (mainframe-style fixed-length records).
      * ``encoding`` — default ``utf-8``; ``ascii``, ``latin-1``, ``cp1252``, ``cp037`` (EBCDIC);
      * ``skip_rows`` / ``skip_footer`` — header and trailer records to drop;
      * ``strip`` — trim the padding spaces (default true).

    Slicing is vectorised (Polars ``str.slice`` over one column of records, no per-row Python).
    Every value is text, like a raw landing CSV: padded numbers (``00001050``) and dates are
    cast — and quarantined if they do not fit — by the typed model downstream. Blank lines are
    dropped. ``data`` lets the caller pass bytes it already read (a cloud object).
    """
    import polars as pl

    opts = dict(options or {})
    layout = _fixed_width_layout(opts, fields)
    encoding = opts.get("encoding") or "utf-8"
    record_length = opts.get("record_length")
    record_length = int(record_length) if record_length not in (None, "") else None
    if record_length is not None and record_length < 1:
        raise ValueError(f"record_length must be >= 1, got {record_length}")

    if data is None:
        with open(path, "rb") as fh:
            data = fh.read()
    text = data.decode(encoding)
    if record_length and "\n" not in text and "\r" not in text:
        records = [text[i : i + record_length] for i in range(0, len(text), record_length)]
    else:
        records = text.splitlines()
    skip_rows, skip_footer = int(opts.get("skip_rows") or 0), int(opts.get("skip_footer") or 0)
    records = records[skip_rows : len(records) - skip_footer if skip_footer else None]
    records = [r for r in records if r.strip()]

    rec = pl.col("_record")
    exprs = []
    for name, start, width in layout:
        e = rec.str.slice(start, width)
        if opts.get("strip", True):
            e = e.str.strip_chars()
        exprs.append(pl.when(e.str.len_chars() == 0).then(None).otherwise(e).alias(name))
    if record_length:
        length = rec.str.len_chars()
        exprs.append(
            pl.when(length != record_length)
            .then(pl.lit(f"Line length mismatch: expected {record_length}, got ") + length.cast(pl.Utf8))
            .otherwise(None)
            .alias(RECORD_ERROR_COLUMN)
        )
    frame = pl.DataFrame({"_record": pl.Series(records, dtype=pl.Utf8)})
    return frame.select(exprs)


_FORMAT_EXTENSIONS = {
    "csv": (".csv", ".tsv"),  # not .txt: a README.txt in an archive is not data; use archive_member
    "json": (".json",),
    "ndjson": (".ndjson", ".jsonl"),
    "jsonl": (".ndjson", ".jsonl"),
    "xml": (".xml",),
    "xlsx": (".xlsx",),
    "xls": (".xls",),
    "excel": (".xlsx", ".xls"),
    "parquet": (".parquet",),
    "avro": (".avro",),
    "fixed_width": (".txt", ".dat", ".fwf"),
}

_CSV_OPTION_KEYS = {
    "delimiter": "separator",  # one spelling (OLC 0.21 typed options); `sep` / `separator` are refused
    "encoding": "encoding",
    "skip_rows": "skip_rows",
    "quote_char": "quote_char",
    "has_header": "has_header",
    "null_values": "null_values",
    "comment_prefix": "comment_prefix",
}
# Applied after the read, not by Polars: landing CSV is read all-text, and Polars only
# honours decimal_comma when it parses the number itself. See _apply_decimal_comma.


def _csv_read_kwargs(options: Optional[Dict[str, Any]], lazy: bool = False) -> Dict[str, Any]:
    """CSV dialect from ``source.options`` as Polars ``read_csv``/``scan_csv`` keywords.

    Before 2026-10-07 every landing CSV was read with Polars defaults (comma, UTF-8, header on
    line 1), so a tab/pipe/semicolon file landed as ONE column and a Latin-1 export failed.

      * ``delimiter`` (or ``separator``/``sep``) — ``","`` default; ``"\t"``, ``"|"``, ``";"``;
      * ``encoding`` — ``utf-8`` default; ``latin-1``/``cp1252`` etc. are decoded in memory;
      * ``skip_rows`` — lines above the header (a title, export notes);
      * ``quote_char``, ``has_header``, ``null_values``, ``comment_prefix``;
      * ``decimal_comma`` — ``10,50`` means 10.5 (see ``_apply_decimal_comma``).

    Quoted fields containing line breaks are read correctly by default. A non-UTF-8 encoding
    cannot be streamed (``lazy=True``): that raises rather than silently mis-decoding.
    """
    out: Dict[str, Any] = {}
    for key, value in (options or {}).items():
        target = _CSV_OPTION_KEYS.get(key)
        if target and value is not None:
            out[target] = value
    if out.get("separator") in ("\\t", "tab", "TAB"):
        out["separator"] = "\t"
    enc = out.get("encoding")
    if enc is not None:
        norm = str(enc).lower().replace("-", "").replace("_", "")
        if norm == "utf8":
            out.pop("encoding")
        elif norm == "utf8lossy":
            out["encoding"] = "utf8-lossy"
        elif lazy:
            raise ValueError(
                f"source.options.encoding={enc!r} needs an in-memory read; it is supported for "
                "local CSV files, not for this streamed (cloud) read."
            )
    return out


def _apply_decimal_comma(df: Any, contract: Any) -> Any:
    """``source.options.decimal_comma: true`` — ``1.234,50`` means 1234.5 in the numeric fields.

    European exports write decimals with a comma and group thousands with a dot. Only the
    fields the model declares as numbers (float/double/decimal) are rewritten — a comma in a
    name or a note is left alone. Runs on the all-text landing frame, before the typed cast.
    """
    import polars as pl

    opts = getattr(getattr(contract, "source", None), "options", None) or {}
    if not opts.get("decimal_comma") or not isinstance(df, pl.DataFrame):
        return df
    fields = getattr(getattr(contract, "model", None), "fields", None) or []
    numeric = {
        getattr(f, "name", None)
        for f in fields
        if str(getattr(f, "type", "")).lower().split("(")[0]
        in {"float", "double", "decimal", "number", "numeric", "real"}
    }
    cols = [c for c in df.columns if c in numeric and df.schema[c] == pl.Utf8]
    if not cols:
        return df
    return df.with_columns(
        [pl.col(c).str.replace_all(".", "", literal=True).str.replace(",", ".", literal=True) for c in cols]
    )


_JAVA_CHARSETS = {
    "utf-8": "UTF-8",
    "utf-16": "UTF-16",
    "ascii": "US-ASCII",
    "iso8859-1": "ISO-8859-1",
    "iso8859-15": "ISO-8859-15",
    "cp1252": "windows-1252",
    "cp1250": "windows-1250",
    "cp037": "IBM037",
    "cp500": "IBM500",
    "cp437": "IBM437",
    "cp850": "IBM850",
    "shift_jis": "Shift_JIS",
    "euc_jp": "EUC-JP",
    "gbk": "GBK",
    "gb2312": "GB2312",
    "big5": "Big5",
    "koi8-r": "KOI8-R",
}


def _java_charset(encoding: str) -> str:
    """A Python encoding name (``latin-1``, ``cp1252``) as the name Spark's Java reader knows."""
    import codecs

    try:
        name = codecs.lookup(encoding).name
    except LookupError:
        return encoding
    return _JAVA_CHARSETS.get(name, name.upper())


def _first_bytes_are_text(path: str, encoding: str, opener: Any = None, size: int = 1 << 20) -> Optional[str]:
    """An error message when a file's first MB does not decode with ``encoding``, else None.

    Spark replaces undecodable bytes with U+FFFD and calls the row good — "Zoë" in a Latin-1
    file read as UTF-8 lands as "Zo�". Polars and DuckDB refuse the file. This check
    gives Spark the same answer (found 2026-10-07).
    """
    import codecs

    try:
        with opener(path) if opener else open(path, "rb") as fh:
            head = fh.read(size)
        codecs.getincrementaldecoder(encoding)(errors="strict").decode(head, final=len(head) < size)
    except UnicodeDecodeError as exc:
        return (
            f"{path} is not valid {encoding} (byte {exc.start}: {head[exc.start : exc.start + 4]!r}). "
            "Declare the file's encoding: source.options.encoding (e.g. latin-1, cp1252)."
        )
    except Exception:
        return None
    return None


def _engine_options(source: Any) -> Dict[str, Any]:
    """``source.options.engine_options``: the contract's engine-specific extras (OLC 0.21)."""
    opts = getattr(source, "options", None) or {}
    extra = opts.get("engine_options") if isinstance(opts, dict) else None
    return dict(extra) if isinstance(extra, dict) else {}


def _apply_spark_engine_options(reader: Any, source: Any) -> Any:
    """Pass ``engine_options`` to a Spark file reader as written, one ``.option()`` each.

    OLC says they are "passed through as they are"; until 2026-10-13 nothing read them, so an
    option that existed only here was dropped without a word. Called BEFORE the framework sets
    its own reader options, so a declared key (``has_header``, ``multiline`` ...) still decides.
    """
    for key, value in _engine_options(source).items():
        reader = reader.option(str(key), value if isinstance(value, (str, int, float, bool)) else str(value))
    return reader


def _warn_engine_options_unused(source: Any, engine_name: str) -> None:
    """Say so when an engine other than Spark is given ``engine_options``: they are Spark reader
    options by name (``recursiveFileLookup``, ``mergeSchema`` ...) and are not applied here."""
    extra = _engine_options(source)
    if extra and engine_name not in ("spark", "pyspark"):
        logger.warning(
            "source.options.engine_options ({}) is applied by the Spark file reader only; "
            "the {} engine does not use it.",
            ", ".join(sorted(map(str, extra))),
            engine_name,
        )


def _spark_csv_options(options: Dict[str, Any]) -> Dict[str, str]:
    """The CSV dialect settings Spark's CSV reader can express, as Spark option names.

    ``skip_rows`` and several ``null_values`` have no Spark option; those files are read on the
    driver instead (see ``DataProcessor._spark_read_file_source``). ``decimal_comma``,
    ``implied_decimals`` and ``date_formats`` are applied after the read on every engine.
    """
    out: Dict[str, str] = {}
    sep = options.get("delimiter")
    if sep:
        out["sep"] = "\t" if sep in ("\\t", "tab", "TAB") else str(sep)
    if options.get("encoding"):
        out["encoding"] = _java_charset(str(options["encoding"]))
    if options.get("quote_char"):
        out["quote"] = str(options["quote_char"])
    if options.get("comment_prefix"):
        out["comment"] = str(options["comment_prefix"])
    nulls = options.get("null_values") or []
    if isinstance(nulls, str):
        nulls = [nulls]
    if len(nulls) == 1:
        out["nullValue"] = str(nulls[0])
    enc = str(options.get("encoding") or "utf-8").lower().replace("-", "")
    if enc in ("utf8", "ascii"):
        out["multiLine"] = "true"  # a quoted value may hold a line break, as Polars reads it
    return out


def _java_to_strftime(fmt: str) -> str:
    """A Spark/Java date pattern (``yyyyMMdd``) as strftime (``%Y%m%d``) — the form contracts use."""
    out = str(fmt)
    for java, py in (
        ("yyyy", "%Y"),
        ("yy", "%y"),
        ("MM", "%m"),
        ("dd", "%d"),
        ("HH", "%H"),
        ("mm", "%M"),
        ("ss", "%S"),
        ("SSS", "%3f"),
    ):
        out = out.replace(java, py)
    return out


def _apply_landing_text_options(df: Any, contract: Any, engine: str) -> Any:
    """Per-field text conventions from ``source.options``, applied right after the read.

    Raw landing values are text; these turn a source's conventions into values the typed model
    can cast. A value that does not fit is left AS IT IS, so the typed cast QUARANTINES it with
    a reason — never a silent null. Same result on Polars, DuckDB and Spark.

      * ``decimal_comma: true`` — ``1.234,50`` → ``1234.50`` in fields declared as numbers;
      * ``implied_decimals: {amount_pence: 2}`` — ``00001050`` → ``10.50`` (mainframe and bank
        files store money without the point);
      * ``date_formats: {signup_date: "yyyyMMdd"}`` — parse with that pattern (Spark/Java style,
        as ``try_to_date`` uses). ``20261399`` (month 13) stays as it is and is quarantined
        by the ``date`` cast; ``try_to_date`` would have turned it into null.
    """
    opts = getattr(getattr(contract, "source", None), "options", None) or {}
    implied = {k: int(v) for k, v in (opts.get("implied_decimals") or {}).items() if int(v) > 0}
    dates = dict(opts.get("date_formats") or {})
    numeric: set = set()
    if opts.get("decimal_comma"):
        numeric = {
            getattr(f, "name", None)
            for f in (getattr(getattr(contract, "model", None), "fields", None) or [])
            if str(getattr(f, "type", "")).lower().split("(")[0]
            in {"float", "double", "decimal", "number", "numeric", "real"}
        }
    if not (implied or dates or numeric) or df is None:
        return df

    if engine == "spark":
        from pyspark.sql import functions as F

        cols = set(df.columns)
        string_cols = {c for c, t in df.dtypes if t == "string"}
        for c in numeric & string_cols:
            df = df.withColumn(c, F.regexp_replace(F.regexp_replace(F.col(c), r"\.", ""), ",", "."))
        for c, n in implied.items():
            if c in string_cols:
                t = F.trim(F.col(c))
                scaled = (F.expr(f"CAST(TRIM(`{c}`) AS DECIMAL(38,0))") / F.lit(10**n)).cast(f"decimal(38,{n})")
                df = df.withColumn(c, F.when(t.rlike(r"^[+-]?[0-9]+$"), scaled.cast("string")).otherwise(F.col(c)))
        for c, fmt in dates.items():
            if c in cols:
                parsed = F.to_date(F.trim(F.col(c).cast("string")), str(fmt))
                df = df.withColumn(
                    c, F.when(parsed.isNotNull(), F.date_format(parsed, "yyyy-MM-dd")).otherwise(F.col(c))
                )
        return df

    import polars as pl

    if not isinstance(df, pl.DataFrame):
        return df
    exprs = []
    for c in df.columns:
        if df.schema[c] != pl.Utf8:
            continue
        e = pl.col(c)
        if c in numeric:
            e = e.str.replace_all(".", "", literal=True).str.replace(",", ".", literal=True)
        if c in implied:
            n = implied[c]
            t = e.str.strip_chars()
            neg = t.str.starts_with("-")
            digits = t.str.replace(r"^[+-]", "").str.zfill(n + 1)
            whole = digits.str.slice(0, digits.str.len_chars() - n)
            frac = digits.str.slice(-n)
            scaled = pl.when(neg).then(pl.lit("-")).otherwise(pl.lit("")) + whole + pl.lit(".") + frac
            e = pl.when(t.str.contains(r"^[+-]?\d+$")).then(scaled).otherwise(e)
        if c in dates:
            fmt = _java_to_strftime(dates[c])
            parsed = e.str.strip_chars().str.strptime(pl.Date, fmt, strict=False)
            e = pl.when(parsed.is_not_null()).then(parsed.dt.strftime("%Y-%m-%d")).otherwise(e)
        if c in numeric or c in implied or c in dates:
            exprs.append(e.alias(c))
    return df.with_columns(exprs) if exprs else df


def _decompress_local(
    paths: List[str], options: Optional[Dict[str, Any]] = None, fmt: Optional[str] = None
) -> Tuple[List[str], Dict[str, str]]:
    """Local ``.gz`` and ``.zip`` files unpacked to a temp folder, ready for the normal readers.

    Export pipelines and SFTP drops compress almost everything; before 2026-10-07 an
    ``orders.csv.gz`` was handed to the CSV reader as-is. ``.gz`` holds one file — its format
    comes from the inner name (``.csv.gz`` → CSV, ``.json.gz`` → JSON, ``.xml.gz`` → XML).
    A ``.zip`` may hold many: every file is read (macOS ``__MACOSX`` and dot-files skipped),
    or only those matching ``source.options.archive_member`` (a glob such as ``"*.csv"``); with
    no pattern, only the files of the contract's ``source.format`` (a README is not data).
    Members are written by BASE NAME only, so a hostile ``../`` path cannot escape the temp
    folder. Returns the new paths and ``{temp_path: original}`` (``archive.zip!member`` for
    zip members) so ``_source_file`` reports where each row really came from.
    """
    import fnmatch
    import gzip
    import shutil
    import tempfile
    import zipfile

    out: List[str] = []
    origin: Dict[str, str] = {}
    tmp: Optional[str] = None

    def _target(name: str) -> str:
        nonlocal tmp
        tmp = tmp or tempfile.mkdtemp(prefix="lakelogic_unpack_")
        return os.path.join(tmp, f"{len(out):04d}_{os.path.basename(name)}")

    pattern = (options or {}).get("archive_member")
    for p in paths:
        low = str(p).lower()
        if low.endswith(".gz"):
            target = _target(os.path.basename(p)[:-3])
            with gzip.open(p, "rb") as src, open(target, "wb") as dst:
                shutil.copyfileobj(src, dst)
            out.append(target)
            origin[target] = p
        elif low.endswith(".zip"):
            with zipfile.ZipFile(p) as zf:
                members = [
                    m
                    for m in zf.namelist()
                    if not m.endswith("/") and "__MACOSX" not in m and not os.path.basename(m).startswith(".")
                ]
                if pattern:
                    members = [
                        m
                        for m in members
                        if fnmatch.fnmatch(m, pattern) or fnmatch.fnmatch(os.path.basename(m), pattern)
                    ]
                else:
                    # No pattern: take the files of the contract's format, so a README or a
                    # manifest in the archive is not read as data. Unknown format: take all.
                    exts = _FORMAT_EXTENSIONS.get(str(fmt or "").lower())
                    if exts:
                        members = [m for m in members if m.lower().endswith(exts)]
                if not members:
                    raise ValueError(
                        f"No files in {p} match archive_member={pattern!r}; it holds: {zf.namelist()[:20]}"
                    )
                for m in sorted(members):
                    target = _target(m)
                    with zf.open(m) as src, open(target, "wb") as dst:
                        shutil.copyfileobj(src, dst)
                    out.append(target)
                    origin[target] = f"{p}!{m}"
        else:
            out.append(p)
    return out, origin


def _archive_structure_check(
    paths: List[str], origin: Dict[str, str], fmt: Optional[str], options: Optional[Dict[str, Any]] = None
) -> Optional[str]:
    """A warning when the files unpacked from one archive do not share one set of columns.

    Several files are combined BY COLUMN NAME, so a file missing a column contributes nulls
    and an extra column appears only for its rows — easy to miss in a zip of regional or
    monthly extracts. Column ORDER is not compared. Only header-bearing formats are checked
    (CSV and JSON/JSONL, read cheaply: the header line or the first record). Returns the
    message, or None when they agree; the caller logs it.
    """
    import json as _json

    import polars as pl

    fmt = str(fmt or "").lower()
    cols: Dict[str, List[str]] = {}
    for p in paths:
        name = origin.get(p, p)
        low = p.lower()
        try:
            if fmt in ("csv", "") and low.endswith((".csv", ".tsv", ".txt")):
                cols[name] = pl.read_csv(p, n_rows=0, **_csv_read_kwargs(options)).columns
            elif low.endswith((".jsonl", ".ndjson")) or fmt in ("ndjson", "jsonl"):
                with open(p, encoding="utf-8") as fh:
                    first = next((ln for ln in fh if ln.strip()), "{}")
                cols[name] = list(_json.loads(first))
            elif low.endswith(".json") or fmt == "json":
                data = _json.loads(open(p, encoding="utf-8").read() or "[]")
                rec = data[0] if isinstance(data, list) and data else data
                cols[name] = list(rec) if isinstance(rec, dict) else []
        except Exception:  # a broken file is reported by the real read, not here
            continue
    if len(cols) < 2:
        return None
    union = sorted({c for v in cols.values() for c in v})
    diffs = []
    for name, cs in cols.items():
        missing, extra = sorted(set(union) - set(cs)), sorted(set(cs) - set.intersection(*map(set, cols.values())))
        if missing:
            diffs.append(f"{name.rsplit('!', 1)[-1]} lacks {missing}")
        elif extra:
            diffs.append(f"{name.rsplit('!', 1)[-1]} adds {extra}")
    if not diffs:
        return None
    archives = sorted({v.split("!", 1)[0] for v in origin.values()})
    return (
        f"Files in {', '.join(os.path.basename(a) for a in archives)} do not share one structure: "
        f"{'; '.join(diffs)}. They are combined by column name, so a missing column is null for "
        "that file's rows. Pick files with source.options.archive_member if they are different feeds."
    )


def _read_avro_records(path: str) -> Any:
    """An Avro file (Kafka / Debezium / Confluent exports) as a Polars frame.

    Polars reads Avro natively — no extra dependency. Scalar columns keep their Avro types;
    nested records and arrays become JSON text, the same shape as a nested JSON or XML source,
    so ``flatten_nested``, ``json_extract`` and ``explode`` work on all three alike.
    """
    import json as _json

    import polars as pl

    df = pl.read_avro(path)
    nested = [c for c, t in df.schema.items() if isinstance(t, (pl.Struct, pl.List, pl.Array))]
    for c in nested:
        df = df.with_columns(
            pl.Series(
                c,
                [None if v is None else _json.dumps(v, ensure_ascii=False, default=str) for v in df[c].to_list()],
                dtype=pl.Utf8,
            )
        )
    return df


def _nested_to_json_text(df: Any) -> Any:
    """Struct/list columns of a Polars frame as JSON text — the shape flatten_nested expects."""
    import json as _json

    import polars as pl

    for c, t in df.schema.items():
        if isinstance(t, (pl.Struct, pl.List, pl.Array)):
            df = df.with_columns(
                pl.Series(
                    c,
                    [None if v is None else _json.dumps(v, ensure_ascii=False, default=str) for v in df[c].to_list()],
                    dtype=pl.Utf8,
                )
            )
    return df


def _polars_read_local_file(fp: str, fmt: str, options: Dict[str, Any], fields: List[Any]) -> Any:
    """One LOCAL landing file as a Polars frame, by format — the readers every engine shares.

    Spark uses this on the driver for the formats it has no reader for (XML, Excel, archives,
    and fixed-width/CSV settings Spark cannot express), so one contract gives one answer on
    every engine. Raw values are text where the format is text, as in the Polars path.
    """
    import json as _json

    import polars as pl

    low = fp.lower()
    fmt = (fmt or "").lower()
    if fmt == "fixed_width":
        return _read_fixed_width(fp, options, fields=fields)
    if fmt == "avro" or low.endswith(".avro"):
        return _read_avro_records(fp)
    if fmt == "xml" or low.endswith(".xml"):
        return _read_xml_records(fp, options)
    if fmt in ("xlsx", "xls", "excel") or low.endswith((".xlsx", ".xls")):
        return _read_excel_polars(fp, options)
    if fmt == "parquet" or low.endswith(".parquet"):
        return _nested_to_json_text(pl.read_parquet(fp))
    if fmt in ("ndjson", "jsonl") or low.endswith((".ndjson", ".jsonl")):
        return _nested_to_json_text(pl.read_ndjson(fp, infer_schema_length=None))
    if fmt == "json" or low.endswith(".json"):
        text = open(fp, encoding="utf-8").read()
        try:
            data = _json.loads(text)
        except ValueError:
            data = [_json.loads(ln) for ln in text.splitlines() if ln.strip()]
        rows = data if isinstance(data, list) else [data]
        flat = [
            {k: (_json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list)) else v) for k, v in r.items()}
            for r in rows
            if isinstance(r, dict)
        ]
        return pl.DataFrame(flat, infer_schema_length=None) if flat else pl.DataFrame()
    return pl.read_csv(fp, infer_schema_length=0, **_csv_read_kwargs(options))


def _polars_to_spark(spark: Any, df: Any) -> Any:
    """A Polars frame as a Spark DataFrame with an explicit schema (no inference on nulls)."""
    import polars as pl
    from pyspark.sql import types as T

    mapping = {
        pl.Utf8: T.StringType(),
        pl.Int64: T.LongType(),
        pl.Int32: T.IntegerType(),
        pl.Int16: T.ShortType(),
        pl.Int8: T.ByteType(),
        pl.Float64: T.DoubleType(),
        pl.Float32: T.FloatType(),
        pl.Boolean: T.BooleanType(),
        pl.Date: T.DateType(),
    }
    fields, casts = [], []
    for c, t in df.schema.items():
        st = mapping.get(t.base_type() if hasattr(t, "base_type") else t)
        if st is None and isinstance(t, pl.Datetime):
            st = T.TimestampType()
        if st is None:
            st, casts = T.StringType(), casts + [c]
        fields.append(T.StructField(c, st, True))
    if casts:
        df = df.with_columns([pl.col(c).cast(pl.Utf8) for c in casts])
    return spark.createDataFrame(df.rows(), T.StructType(fields))


def _sqlalchemy_db_uri(uri: str) -> str:
    """A database URI SQLAlchemy can open, from the form ConnectorX/contracts use.

    ``mssql://user:pw@host/db`` works for ConnectorX, but SQLAlchemy maps bare ``mssql`` to pyodbc
    with NO driver name, which fails ("Data source name not found") — so every chunked
    (``fetch_size``) read from Azure SQL / SQL Server failed (found 2026-10-07). Add the newest
    installed "ODBC Driver NN for SQL Server" when the URI names none.
    """
    from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

    parts = urlsplit(uri)
    scheme = parts.scheme.lower()
    # SQLAlchemy no longer knows `postgres`, and reads a bare `mysql` with a driver we do not install.
    # Its default PostgreSQL driver is psycopg 3 from SQLAlchemy 2.1; our extras install psycopg2.
    from importlib.util import find_spec

    postgres = "postgresql+psycopg2" if find_spec("psycopg2") or not find_spec("psycopg") else "postgresql+psycopg"
    renamed = {"postgres": postgres, "postgresql": postgres, "mysql": "mysql+pymysql", "mariadb": "mysql+pymysql"}.get(
        scheme
    )
    if renamed:
        return renamed + uri[len(parts.scheme) :]
    if scheme not in ("mssql", "mssql+pyodbc", "sqlserver"):
        return uri
    params = dict(parse_qsl(parts.query, keep_blank_values=True))
    if "driver" not in {k.lower() for k in params}:
        driver = "ODBC Driver 18 for SQL Server"
        try:
            import pyodbc

            found = sorted(d for d in pyodbc.drivers() if d.startswith("ODBC Driver") and "SQL Server" in d)
            if found:
                driver = found[-1]
        except Exception:  # pragma: no cover - pyodbc missing: SQLAlchemy will say so
            pass
        params["driver"] = driver
    if str(params.get("encrypt", "")).lower() == "true":  # ConnectorX spelling -> ODBC spelling
        params.pop("encrypt")
        params["Encrypt"] = "yes"
    return urlunsplit(("mssql+pyodbc", parts.netloc, parts.path, urlencode(params), parts.fragment))


def _compact_entity(name: str, layer: Optional[str], system: Optional[str]) -> str:
    """Drop the leading `<layer>_` / `<system>_` from a table name for log display.

    `bronze_rideflow_rider_profiles` inside a line already tagged
    `marketplace/rideflow/bronze/` repeats both facts. Stripping them leaves
    `rider_profiles`, which is the part that actually identifies the table.

    Only leading segments are removed, and only when they match the run's own layer
    and system, so a table legitimately called `bronze_totals` in some other layer
    keeps its name.
    """
    compact = str(name)
    for prefix in (layer, system):
        if prefix and compact.lower().startswith(f"{str(prefix).lower()}_"):
            compact = compact[len(str(prefix)) + 1 :]
    return compact or str(name)


#: What every engine writes for a row whose partition column is NULL. Hive's sentinel,
#: used verbatim by Spark and delta-rs; `__NULL__` appears in a few older writers.
_HIVE_NULL_PARTITION_VALUES = frozenset({"__HIVE_DEFAULT_PARTITION__", "__NULL__"})


#: Marks rows a table has never loaded, while a reprocess on Spark reads its window.
_UNREAD = "_lakelogic_unread"


class _WaitOneRun(Exception):
    """A reprocess request waits: rows outside its window must be loaded first."""


#: The engines ``DataProcessor(engine=...)`` runs. ``tests/test_documented_engines.py`` checks the docs
#: against this list. Snowflake and BigQuery process tables only.
SUPPORTED_ENGINES = ("polars", "duckdb", "spark", "snowflake", "bigquery")


def _column_names(df: Any) -> List[str]:
    """The column names of a table on any engine. pandas gives an ``Index``, which has no
    true or false: ``df.columns or []`` stopped every Snowflake and BigQuery run (2.19.0 to 2.21.0)."""
    names = getattr(df, "columns", None)
    return [] if names is None else list(names)


class DataProcessor:
    """
    The main entry point for running LakeLogic contracts.

    This class handles contract loading, engine selection, and dispatches
    processing to the appropriate engine adapter.
    """

    def __init__(
        self,
        contract: Union[str, Path, dict, DataContract],
        engine: Optional[str] = None,
        *,
        stage: Optional[str] = None,
        pipeline_run_id: Optional[str] = None,
        trace: bool = False,
        run_log_mode: Optional[str] = None,
        strict: bool = False,
        #: Where this contract was LOADED FROM, when the caller knows and the contract itself
        #: cannot say. A pipeline passes contracts as dicts, so `contract._contract_path` is
        #: unset on every real run — and the local-mount translation that depends on it then
        #: silently does nothing. See :meth:`_local_mount_prefix`.
        contract_path: Optional[Union[str, Path]] = None,
    ):
        """
        Initialize the DataProcessor.

        Args:
            contract: The Data Contract definition (path to YAML, dict, or DataContract object).
            engine: The execution engine to use. If None, it uses the auto-discovery logic.
            stage: Optional stage override (e.g., bronze/silver) applied from contract "stages".
            pipeline_run_id: Optional pipeline-level run id for correlation across contracts.
            trace: Enable detailed execution tracing and row debugging.
            run_log_mode: Which run log backends to use: "dir", "table", or "all" (default).
            strict: Opt-in — gate the contract on the public OLC standard
                (``OLCContractV1``) before running. Off by default so the lenient
                runtime path is unchanged; the default flips to strict once the
                fleet is validated (Phase 6 of the alignment refactor).
        """
        self._configure_logging()
        self._strict = strict
        self._explicit_contract_path = contract_path
        self.engine_name = (engine or self._discover_engine()).lower()
        self.stage = stage
        self.contract = self._load_contract(contract)
        # Pre-flight: catch contracts that would silently materialize the WRONG
        # output (keyless merge, tiebreaker-less dedup, SCD2 with no tracked
        # columns) before we run. Non-breaking — logs by default; raises only
        # under LAKELOGIC_STRICT_PREFLIGHT. Same validator as `lakelogic validate`.
        self._run_preflight(contract)
        # Support trace=True or trace="enabled"
        self.trace_enabled = trace is True or str(trace).lower() == "enabled"
        self.adapter = self._get_adapter()
        self.adapter.engine_name = self.engine_name
        self.adapter.trace_enabled = self.trace_enabled
        self.last_report: Optional[Dict[str, Any]] = None
        self.batch_quarantined: Optional[str] = None
        self.groups_quarantined: Optional[str] = None
        self.last_run_id: Optional[str] = None
        self.pipeline_run_id: Optional[str] = pipeline_run_id
        self.last_source_path: Optional[str] = None
        self._source_files: List[Dict[str, Any]] = []
        #: Documents of this load whose contents could not be read: their files are set aside as
        #: errors (``landing_lifecycle``), never cleaned up as loaded ones.
        self._unreadable_files: List[str] = []
        #: Why the READER failed on documents of this load (a model that could not be called).
        self._reader_failures: List[str] = []
        self._source_max_mtime: Optional[float] = None
        # Hive-style landing keys (`country=GB/`) the CONTRACT declares as fields. Resolved
        # per read (see `_declared_path_keys`); empty for every contract that declares none,
        # which is what keeps this from changing any existing pipeline's schema.
        self._path_key_fields: Tuple[str, ...] = ()
        # Partition-presence telemetry for partitioned landing sources.
        # Stays None unless `source.partition` drove a partition scan — absence
        # of the key in the run report means "not measured", never "complete".
        self._partition_presence: Optional[Dict[str, Any]] = None
        self._run_log_mode: Optional[str] = run_log_mode

        # ── Resolve contract context once ─────────────────────────────
        # These are used by notify(), _notification_template_context(),
        # _build_report(), and run() — resolved once to avoid fragmentation.
        _metadata = getattr(self.contract, "metadata", {}) or {}
        _info = getattr(self.contract, "info", None)
        self._resolved_domain = _metadata.get("domain") or (getattr(_info, "domain", None) if _info else None)
        self._resolved_system = _metadata.get("system") or (getattr(_info, "system", None) if _info else None)
        self._resolved_environment = (
            _metadata.get("environment") or os.environ.get("ENVIRONMENT") or os.environ.get("ENV") or "local"
        )
        self._resolved_data_layer = (
            _metadata.get("data_layer")
            or (getattr(_info, "data_layer", None) if _info else None)
            or (getattr(_info, "target_layer", None) if _info else None)
        )

    # ------------------------------------------------------------------
    # Alternative constructors
    # ------------------------------------------------------------------

    @classmethod
    def from_dbt(
        cls,
        schema_path: Union[str, "Path"],
        *,
        model: Optional[str] = None,
        source_name: Optional[str] = None,
        source_table: Optional[str] = None,
        engine: Optional[str] = None,
        stage: Optional[str] = None,
    ) -> "DataProcessor":
        """
        Create a ``DataProcessor`` from a dbt ``schema.yml`` or ``sources.yml``.

        Reads the dbt file, converts the specified model/source to a
        ``DataContract``, and returns a fully initialised ``DataProcessor``.
        All downstream LakeLogic APIs (``run``, ``run_source``,
        ``run_source_streaming``, GDPR tools, etc.) work identically.

        Parameters
        ----------
        schema_path
            Path to the dbt schema YAML file.
        model
            Name of the dbt model to import.  If the file contains exactly
            one model, this may be omitted.
        source_name
            dbt source name (for ``sources.yml`` files).
        source_table
            dbt source table name (for ``sources.yml`` files).
        engine
            Execution engine override. Defaults to auto-discovery.
        stage
            Stage override (``bronze``/``silver``/``gold``).

        Examples
        --------
        >>> proc = DataProcessor.from_dbt("models/schema.yml", model="customers")
        >>> good, bad = proc.run(df)

        >>> proc = DataProcessor.from_dbt(
        ...     "models/sources.yml",
        ...     source_name="raw",
        ...     source_table="orders",
        ... )
        """
        from lakelogic.adapters.dbt import load_contract_from_dbt

        contract = load_contract_from_dbt(
            schema_path,
            model=model,
            source_name=source_name,
            source_table=source_table,
        )
        return cls(contract, engine, stage=stage)

    def reset(
        self,
        *,
        targets: Optional[List[str]] = None,
        dry_run: bool = False,
    ) -> Dict[str, Any]:
        """
        Delete all data managed by this contract's outputs.

        Delegates to ``DataContract.reset()``.  See that method for full
        documentation on ``targets`` and ``dry_run``.

        Examples
        --------
        ::

            proc = DataProcessor("contracts/bronze_zoopla.yaml")

            # Preview what would be removed
            proc.reset(dry_run=True)

            # Wipe everything, then re-run from scratch
            proc.reset()
            proc.run_source()

            # Quarantine only
            proc.reset(targets=["quarantine"])
        """
        return self.contract.reset(targets=targets, dry_run=dry_run)

    def _discover_engine(self) -> str:
        """
        Automatically discovers the best available engine.
        Priority:
        1. LAKELOGIC_ENGINE env var
        2. Spark (if running in Databricks/Spark environment)
        3. Polars (if installed, default fallback)
        """
        # 1. Check Env Var
        env_engine = os.getenv("LAKELOGIC_ENGINE")
        if env_engine:
            return env_engine

        # 2. Check for Spark (Databricks/Synapse detection)
        if "pyspark" in sys.modules or "spark" in globals():
            return "spark"

        # 3. Default to Polars
        return "polars"

    def _get_adapter(self) -> EngineAdapter:
        """
        Instantiates the correct adapter based on the engine name.
        """
        if self.engine_name == "polars":
            from lakelogic.engines.polars import PolarsAdapter

            return PolarsAdapter(self.contract)
        elif self.engine_name in ["spark", "pyspark"]:  # pragma: no cover
            from lakelogic.engines.spark import SparkAdapter

            return SparkAdapter(self.contract)
        elif self.engine_name == "snowflake":
            from lakelogic.engines.snowflake import SnowflakeAdapter

            return SnowflakeAdapter(self.contract)
        elif self.engine_name == "bigquery":
            from lakelogic.engines.bigquery import BigQueryAdapter

            return BigQueryAdapter(self.contract)
        elif self.engine_name == "duckdb":
            from lakelogic.engines.duckdb import DuckDBAdapter

            return DuckDBAdapter(self.contract)
        else:
            hint = (
                " A pandas DataFrame can be passed to run(); it is processed by Polars or DuckDB."
                if self.engine_name == "pandas"
                else ""
            )
            raise ValueError(
                f"Unsupported engine: {self.engine_name}. Use one of: {', '.join(SUPPORTED_ENGINES)}.{hint}"
            )

    def _run_preflight(self, contract_input: Union[str, Path, dict, DataContract]) -> None:
        """Pre-flight materialization validation (see lakelogic.core.preflight).

        Best-effort + non-breaking: logs any materialization blockers, and raises
        ``PreflightError`` only when ``LAKELOGIC_STRICT_PREFLIGHT`` is set, so
        existing pipelines are unaffected until a team opts into fail-fast.
        """
        try:
            from lakelogic.core.preflight import preflight_check, PreflightError
            from loguru import logger as _logger
        except Exception:
            return

        name = None
        try:
            _info = getattr(self.contract, "info", None)
            name = getattr(_info, "table_name", None) if _info else None
        except Exception:
            pass
        name = name or "contract"

        try:
            findings = preflight_check(contract_input, name)
        except Exception:
            return  # pre-flight must never break the processor

        if not findings:
            return
        for f in findings:
            _logger.warning(f"PRE-FLIGHT {f.check_id} [{name}]: {f.message}")
        strict = os.environ.get("LAKELOGIC_STRICT_PREFLIGHT", "").strip().lower() in ("1", "true", "yes")
        if strict:
            raise PreflightError(name, findings)

    @staticmethod
    def _extract_file_via_spark(spark, file_path: str, config, extract, storage_options=None) -> list:
        """Run a local-file extractor (pdfplumber / easyocr) on a file Spark can read.

        The providers open files with the local filesystem, so a remote URI
        (abfss://, s3://, gs://, dbfs:/, ...) fails with ENOENT. Read its bytes through
        Spark's binaryFile reader into a temp file, extract, then put the original
        path back wherever the temp path leaked into a row. Without Spark (polars, duckdb)
        fsspec fetches it, as it does for every other remote file those engines read.
        """
        spark_path = str(file_path)
        if spark_path.startswith("/dbfs/"):
            spark_path = "dbfs:/" + spark_path.removeprefix("/dbfs/")
        use_spark = spark is not None and (
            str(file_path).startswith("dbfs:/")
            or (str(file_path).startswith(("/Volumes/", "/dbfs/")) and not os.path.isfile(file_path))
        )
        if not use_spark and ("://" not in spark_path or spark_path.startswith("file://")):
            from lakelogic.pipeline.landing_lifecycle import mounted

            local = mounted(str(file_path))
            if local == str(file_path):
                return extract(file_path, config)
            return [{k: (file_path if v == local else v) for k, v in r.items()} for r in extract(local, config)]
        import tempfile

        if spark is None:
            import fsspec

            with fsspec.open(str(file_path), "rb", **(storage_options or {})) as fh:
                content = (fh.read(),)
        else:
            content = spark.read.format("binaryFile").load(spark_path).select("content").head()
        if content is None:
            raise FileNotFoundError(file_path)
        suffix = os.path.splitext(str(file_path))[1]
        with tempfile.NamedTemporaryFile(suffix=suffix, delete=False) as tmp:
            tmp.write(bytes(content[0]))
            local = tmp.name
        try:
            rows = extract(local, config)
        finally:
            try:
                os.remove(local)
            except OSError:
                pass
        return [{k: (file_path if v == local else v) for k, v in r.items()} for r in rows]

    def _read_document_files(self, spark: Any, file_paths: list, cfg: Any) -> list:
        """Every row of a folder of documents, for a contract whose reader opens FILES.

        LakeLogic's own reader goes first, on Spark's workers where there are enough documents.
        The model of ``extraction.escalate`` then reads, from here, the ones it read badly: several
        at once (``extraction.concurrency``) and within ``extraction.max_cost_per_run``. Rows keep
        the order of the files."""
        from lakelogic.core.document_batch import ModelBudget, in_order, read_on_cluster
        from lakelogic.engines.llm import (
            extract_file,
            finish_reading,
            first_reading,
            log_spending,
            needs_model,
            read_nothing,
            reader_failures,
            unreadable_document,
        )

        provider = str(getattr(cfg, "provider", "") or "").lower()
        logger.info(f"File extraction: provider={provider}, files={len(file_paths)}")

        def opened(fp: Any, read: Any) -> list:
            return self._extract_file_via_spark(
                spark, fp, cfg, read, None if spark is not None else self._get_cloud_storage_options(fp)
            )

        budget = ModelBudget(getattr(cfg, "max_cost_per_run", None))
        done: dict = {}  # file -> its rows, or the error that stopped it
        for_model: list = []
        own = provider == "document"
        on_cluster = read_on_cluster(spark, file_paths, lambda local: first_reading(local, cfg)) if own else {}
        for fp in file_paths:
            try:
                if not own:
                    done[fp] = opened(fp, extract_file)
                    continue
                reading = on_cluster.pop(str(fp), None) or opened(fp, lambda local, c: [first_reading(local, c)])[0]
                if needs_model(reading, cfg):
                    for_model.append((fp, reading))
                else:
                    done[fp] = finish_reading(str(fp), reading, cfg)
            except Exception as exc:  # noqa: BLE001 - one unreadable file must not hide the rest
                done[fp] = exc

        def ask(item: tuple) -> Any:
            fp, reading = item
            try:
                return opened(fp, lambda local, c: finish_reading(local, reading, c, budget=budget))
            except Exception as exc:  # noqa: BLE001
                return exc

        done.update(zip([fp for fp, _ in for_model], in_order(for_model, ask, getattr(cfg, "concurrency", 1))))
        if for_model:
            log_spending(budget, cfg, f"{len(for_model)} of {len(file_paths)} document(s) needed a model")

        rows: list = []
        errors: list = []
        for fp in file_paths:
            got = done[fp]
            if isinstance(got, Exception):
                logger.warning(f"extract_file failed for {fp}: {got}")
                errors.append(f"{fp}: {got}")
                if isinstance(got, ImportError):
                    self._reader_failures.append(str(got))
                self._unreadable_files.append(str(fp))
                rows.extend(filter(None, [unreadable_document(fp, cfg, got)]))
                continue
            rows.extend(got)
            self._reader_failures.extend(reader_failures(got))
            if read_nothing(got, cfg):
                self._unreadable_files.append(str(fp))
        self._raise_if_all_files_failed(provider, file_paths, errors)
        return rows

    def _model_document_frame(self, file_paths: list, fmt: str) -> Any:
        """One row per document — ``{file_column: path, text_column: text}`` — for a MODEL reader.

        The text is read here, by the engine's own preprocessor for the format (the shared
        pdfplumber / RapidOCR reader for PDFs), so a remote file (abfss://, s3://, dbfs:/) is
        fetched through Spark exactly as the file readers fetch it. ``preprocess_row`` then sees
        the text already present and does not read the file a second time.
        """
        from lakelogic.engines.llm import (
            _PREPROCESSORS,
            DOCUMENT_PICTURES,
            _sends_pictures,
            document_pictures,
            pack_pictures,
        )

        cfg = self.contract.extraction
        if not getattr(cfg, "output_schema", None):
            # The fields are the model's instruction (``engines.llm._fields_prompt``).
            _fields = getattr(getattr(self.contract, "model", None), "fields", None)
            if _fields:
                cfg.output_schema = list(_fields)
        prep = getattr(cfg, "preprocessing", None)
        file_col = (getattr(prep, "file_column", None) if prep else None) or "file_path"
        text_col = (
            (getattr(prep, "text_output_column", None) if prep else None)
            or getattr(cfg, "text_column", None)
            or "document_text"
        )
        content_type = (getattr(prep, "content_type", None) if prep else None) or fmt or "pdf"
        reader = _PREPROCESSORS.get(content_type) or _PREPROCESSORS["document"]
        options = ((getattr(prep, "ocr", None) or {}) if prep else {}) or {}
        pictures = _sends_pictures(cfg)
        columns = [file_col, text_col] + ([DOCUMENT_PICTURES] if pictures else [])

        def _one(local_path: str, _config: Any) -> list:
            row = {file_col: local_path, text_col: reader(local_path, options)}
            if pictures:
                # Read here, where a remote file is a local copy: the model sees the scan itself.
                row[DOCUMENT_PICTURES] = pack_pictures(document_pictures(local_path))
            return [row]

        spark = None
        if self.engine_name == "spark":
            from pyspark.sql import SparkSession

            spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
        from lakelogic.core.document_batch import read_on_cluster

        on_cluster = read_on_cluster(spark, file_paths, lambda local: _one(local, None))
        rows: list = []
        errors: list = []
        for fp in file_paths:
            if str(fp) in on_cluster:
                rows.extend({**r, file_col: fp} for r in on_cluster.pop(str(fp)))
                continue
            try:
                rows.extend(
                    self._extract_file_via_spark(
                        spark, fp, cfg, _one, None if spark else self._get_cloud_storage_options(fp)
                    )
                )
            except Exception as exc:  # noqa: BLE001 — one unreadable file must not hide the rest
                logger.warning(f"could not read the text of {fp}: {exc}")
                errors.append(f"{fp}: {exc}")
                # Its row stays, with no text: extraction marks it failed, so it is quarantined by
                # name. Left out, the batch was one document short and nothing said so.
                rows.append({file_col: fp, text_col: ""})
        self._raise_if_all_files_failed(str(getattr(cfg, "provider", "")), file_paths, errors)
        logger.info(f"Model extraction: {len(rows)} document(s) read to text for provider={cfg.provider}")

        if spark is not None:
            from pyspark.sql.types import StringType, StructField, StructType

            schema = StructType([StructField(c, StringType(), True) for c in columns])
            return spark.createDataFrame([tuple(r.get(c) for c in columns) for r in rows], schema)
        import polars as pl

        return pl.DataFrame([{c: r.get(c) for c in columns} for r in rows], schema={c: pl.Utf8 for c in columns})

    def _raise_if_all_files_failed(self, provider: str, file_paths: list, errors: list) -> None:
        """Fail the run when a file provider could not read a single matched file.

        Per-file warnings alone produced a green run over an empty frame, which is
        indistinguishable from "there was no data". If nothing could be read, the
        run is broken and must say so.
        """
        if file_paths and errors and len(errors) == len(file_paths):
            raise RuntimeError(
                f"File extraction failed for all {len(file_paths)} file(s) using provider '{provider}': {errors[0]}"
            )

    def _enforce_strict(self, data: dict) -> None:
        """Opt-in gate: validate the raw contract against the public OLC standard.

        No-op unless ``strict=True`` was passed to the constructor. Raises
        ``pydantic.ValidationError`` / ``ValueError`` for non-canonical contracts.
        The lenient ``DataContract`` is still what the runtime uses; this only
        adds an up-front conformance check on the strict path.
        """
        if not getattr(self, "_strict", False):
            return
        from lakelogic.core.contracts import load_strict

        load_strict(data)

    def _load_contract(self, contract: Union[str, Path, dict, DataContract]) -> DataContract:
        """
        Loads the contract from various formats.

        Args:
            contract: YAML path, inline YAML string, dict, or DataContract instance.

        Returns:
            Loaded DataContract.
        """
        if isinstance(contract, DataContract):
            self._enforce_strict(contract.model_dump(exclude_none=True))
            loaded = self._apply_stage_overrides(contract)
            loaded = self._apply_fact_governance(loaded)
            return self._apply_cdc_defaults(loaded)
        from lakelogic.core.shared_definitions import for_run

        if isinstance(contract, dict):
            self._enforce_strict(contract)
            self._contract_as_written = contract
            loaded = DataContract(**for_run(contract, contract.get("__file__")))
            # Anchor _base_path to the contract YAML's directory so packaging
            # artefacts referenced by relative path (external_logic.path,
            # schema includes, contract-bundled fixtures) resolve consistently
            # regardless of how the contract was loaded.
            #
            # Storage targets (materialization, quarantine, run_log) are
            # explicitly NOT affected — those resolve from registry placeholders
            # ({storage_root}/{bronze_path}/etc) and are independent of where
            # the contract YAML happens to live. See materialization.py /
            # quarantine.py / run_log.py for the explicit `_resolve_path(...,
            # None)` calls that enforce this separation.
            _file = contract.get("__file__")
            if _file:
                from pathlib import Path as _Path

                try:
                    loaded._base_path = _Path(_file).resolve().parent
                except Exception:
                    pass
            loaded = self._apply_stage_overrides(loaded)
            loaded = self._apply_fact_governance(loaded)
            return self._apply_cdc_defaults(loaded)

        # The one contract YAML reader (on/off/yes/no stay strings). This copy used to edit
        # SafeLoader's shared resolver table in place, changing `yaml.safe_load` process-wide.
        from lakelogic.core.contract_yaml import load_contract_yaml as _load_yaml_no_on_bool

        # Handle inline YAML strings
        if isinstance(contract, str) and ("\n" in contract or "version:" in contract):
            data = _load_yaml_no_on_bool(contract)
            self._enforce_strict(data)
            self._contract_as_written = data
            contract_obj = DataContract(**for_run(data, None))
            loaded = self._apply_stage_overrides(contract_obj)
            loaded = self._apply_fact_governance(loaded)
            return self._apply_cdc_defaults(loaded)

        path = Path(contract)
        if not path.exists():
            raise FileNotFoundError(f"Contract file not found: {path}")

        # UTF-8 always: on Windows the default is cp1252, which turned "—" in contract titles into
        # "â€”" — the run then could not be matched to its contract on the platform (2026-10-26).
        with open(path, "r", encoding="utf-8") as f:
            data = _load_yaml_no_on_bool(f)
            self._enforce_strict(data)
            self._contract_as_written = data
            contract_obj = DataContract(**for_run(data, path))
            try:
                contract_obj._base_path = path.parent
                contract_obj._contract_path = path
            except Exception:  # pragma: no cover - defensive: pydantic models permit attr set
                pass
            loaded = self._apply_stage_overrides(contract_obj)
            loaded = self._apply_fact_governance(loaded)
            return self._apply_cdc_defaults(loaded)

    def _apply_fact_governance(self, contract: DataContract) -> DataContract:
        """
        Auto-injects Kimball governance rules based on `materialization.fact` config.
        """
        if not contract.materialization or not contract.materialization.fact:
            return contract

        fact_cfg = contract.materialization.fact
        fact_type = str(fact_cfg.type).strip().lower()

        # 1. Transaction Facts -> Must be immutable append-only ledgers
        if fact_type == "transaction":
            if contract.materialization.strategy != "append":
                raise ValueError(
                    f"Fact table type 'transaction' requires strategy 'append'. "
                    f"Found '{contract.materialization.strategy}'."
                )

        # 2. Factless Facts -> Must contain no metric columns (only keys)
        if fact_type == "factless" and contract.model and contract.model.fields:
            pk_cols = set(contract.primary_key or [])
            for field in contract.model.fields:
                is_key = (
                    field.name in pk_cols
                    or field.name.endswith("_sk")
                    or field.name.endswith("_id")
                    or field.foreign_key is not None
                )
                is_num = any(t in str(field.type).lower() for t in ["int", "float", "double", "decimal", "numeric"])
                if is_num and not is_key:
                    logger.warning(
                        f"Factless Fact Warning: Column '{field.name}' appears to be a metric "
                        f"but fact type is 'factless'."
                    )

        # 3. Accumulating Snapshots -> Generate timestamp sequence rules
        if fact_type == "accumulating_snapshot" and fact_cfg.milestone_dates:
            from lakelogic.core.models import Quality, QualityRule

            milestones = fact_cfg.milestone_dates
            if not contract.quality:
                contract.quality = Quality()

            for i in range(len(milestones) - 1):
                start_col = milestones[i]
                end_col = milestones[i + 1]
                rule_name = f"fact_milestone_{start_col}_to_{end_col}"

                # Check if user already defined this rule so we don't duplicate
                existing = [r for r in contract.quality.row_rules if getattr(r, "name", "") == rule_name]
                if not existing:
                    contract.quality.row_rules.insert(
                        0,  # Insert at the front so they run first!
                        QualityRule(
                            name=rule_name,
                            # Either milestone missing means there is no ORDER to check:
                            # `opened_at >= NULL` is NULL, which failed every notification
                            # opened without a recorded delivery. Completeness is a
                            # separate rule's claim, not this one's.
                            # Compared as timestamps: a DATE milestone beside a TIMESTAMP one
                            # (`arrival_date >= created_at`) is an error on BigQuery, which
                            # will not compare the two types (seen live on GCP).
                            sql=(
                                f"({end_col} IS NULL) OR ({start_col} IS NULL) OR "
                                f"(CAST({end_col} AS TIMESTAMP) >= CAST({start_col} AS TIMESTAMP))"
                            ),
                            severity="high",
                            category="consistency",
                            description=(
                                f"Auto-generated Fact milestone constraint: {end_col} must occur after {start_col}"
                            ),
                        ),
                    )

        return contract

    def _apply_cdc_defaults(self, contract: DataContract) -> DataContract:
        """
        Auto-injects soft-delete column configuration when load_mode is 'cdc'
        and the user hasn't explicitly configured a hard-delete behavior.
        """
        if contract.source and str(getattr(contract.source, "load_mode", "")).lower() == "cdc":
            # Change watermark strategy to pipeline_log to correctly utilize CDC timestamps
            c_strat = getattr(contract.source, "watermark_strategy", None)
            if c_strat in [None, "max_target"]:
                contract.source.watermark_strategy = "pipeline_log"

            # Ensure materialization exists — system defaults may not have been
            # merged yet if the contract was loaded directly (not via runner).
            if contract.materialization is None:
                from lakelogic.core.models import Materialization

                contract.materialization = Materialization()

            # CDC processing inherently requires a merge strategy
            if getattr(contract.materialization, "strategy", None) in [None, "append"]:
                contract.materialization.strategy = "merge"

            if contract.materialization.soft_delete_column is None:
                contract.materialization.soft_delete_column = "_lakelogic_is_deleted"
                if contract.materialization.soft_delete_time_column is None:
                    contract.materialization.soft_delete_time_column = "_lakelogic_deleted_at"
                if contract.materialization.soft_delete_reason_column is None:
                    contract.materialization.soft_delete_reason_column = "_lakelogic_delete_reason"
        return contract

    def _apply_stage_overrides(self, contract: DataContract) -> DataContract:
        """
        Apply stage-specific overrides from the contract "stages" block.

        Args:
            contract: Loaded DataContract.

        Returns:
            DataContract with stage overrides applied.
        """
        if not self.stage:
            return contract
        stage_key = str(self.stage).strip()
        if not stage_key:
            return contract

        stage_map = getattr(contract, "stages", None)
        if not isinstance(stage_map, dict):
            data = contract.model_dump()
            stage_map = data.get("stages")
        if not isinstance(stage_map, dict):
            return contract

        overrides = None
        if stage_key in stage_map:
            overrides = stage_map.get(stage_key)
        else:
            lower = stage_key.lower()
            for key, value in stage_map.items():
                if isinstance(key, str) and key.lower() == lower:
                    overrides = value
                    break
        if not isinstance(overrides, dict):
            return contract

        base_data = contract.model_dump(by_alias=True)
        merged = self._deep_merge(base_data, overrides)
        new_contract = DataContract(**merged)
        try:
            new_contract._base_path = getattr(contract, "_base_path", None)
            new_contract._contract_path = getattr(contract, "_contract_path", None)
        except Exception:
            pass
        return new_contract

    def _deep_merge(self, base: Dict[str, Any], override: Dict[str, Any]) -> Dict[str, Any]:
        """
        Recursively merge override into base (dicts only). Lists and scalars replace.
        """
        merged = dict(base)
        for key, value in override.items():
            if isinstance(value, dict) and isinstance(merged.get(key), dict):
                merged[key] = self._deep_merge(merged[key], value)
            else:
                merged[key] = value
        return merged

    def run(
        self,
        df: Any,
        source_path: Optional[Union[str, Path]] = None,
        materialize: bool = False,
        materialize_target: Optional[Union[str, Path]] = None,
        reset_trace: bool = True,
    ) -> ValidationResult:
        """
        Runs the contract against the provided dataframe.

        Args:
            df: Input dataframe.
            source_path: Optional source path for lineage/run reporting.
            materialize: Whether to write outputs to materialization targets.
            materialize_target: Optional override target for materialization.
            reset_trace: Whether to clear the current trace before starting.

        Returns:
            ValidationResult object (unpacks to good_df, bad_df).
        """
        self._refuse_ignored_settings()
        self._validation_started = True
        if source_path is None:
            # A DataFrame handed in read no files. Keeping the previous run_source()'s file list
            # gave these rows that load's retry key, so writing them DELETED the file's rows
            # (append replaces its own batch). Found 2026-11-19.
            self._source_files = []
            self._fingerprint_files = []
        if reset_trace or not hasattr(self, "_active_trace_steps"):
            self._active_trace_steps = []
        contract_title = self.contract.info.title if self.contract.info else (self.contract.dataset or "unknown")
        import time
        from uuid import uuid4 as _uuid4

        from lakelogic.core.models import ExecutionTrace, TraceStep

        # Generate run_id at the very start so inject_lineage can stamp it.
        # Only reset if not already set (streaming / incremental callers pre-set it).
        if not self.last_run_id:
            self.last_run_id = str(_uuid4())
        # Set when a failed dataset rule quarantined this batch (on_dataset_failure: quarantine).
        self.batch_quarantined: Optional[str] = None
        self.groups_quarantined: Optional[str] = None

        start_time = time.perf_counter()
        start_time_utc = time.time()

        # Capture source_path for run report
        if source_path and not self.last_source_path:
            self.last_source_path = str(source_path)

        # ── EXTRACTION HOOK ──
        # If the contract declares an `extraction:` block, turn a free-text column
        # into structured fields (LLM / local model / file reader / deterministic
        # regex) BEFORE schema + quality enforcement, so the extracted output is
        # governed by the contract like any other column.
        # Skipped when run_source already ran a file provider (pdfplumber/easyocr)
        # over the matched files: `df` is then the extracted output, and running
        # extraction again looked for a text/path column that no longer exists —
        # which is how every row ended up extracting from ''.
        if getattr(self.contract, "extraction", None) is not None and not getattr(
            self, "_file_extraction_applied", False
        ):
            from lakelogic.core.extraction import apply_extraction

            _pre_ex = time.perf_counter()
            df = apply_extraction(self.contract, df, self.engine_name, self._unreadable_files, self._reader_failures)
            self._active_trace_steps.append(
                TraceStep(
                    step=f"Extraction ({self.contract.extraction.provider})",
                    timestamp=time.time(),
                    duration_ms=(time.perf_counter() - _pre_ex) * 1000,
                    details={"provider": self.contract.extraction.provider},
                    status="ok",
                )
            )

        # ── RECORD MATCHING ──
        # Before the engine runs, so the link table and the golden record meet the same schema and
        # quality rules as any other output.
        if getattr(self.contract, "match", None) or getattr(self.contract, "golden_record", None):
            from lakelogic.core.record_matching import apply_record_matching

            _pre_match = time.perf_counter()
            df, _matched = apply_record_matching(self.contract, df, self.engine_name, self.adapter, self.last_run_id)
            self._active_trace_steps.append(
                TraceStep(
                    step=_matched.pop("step"),
                    timestamp=time.time(),
                    duration_ms=(time.perf_counter() - _pre_match) * 1000,
                    details=_matched,
                    status="ok",
                )
            )

        # ── EXTERNAL LOGIC HOOK ──
        # We run this BEFORE adapter.execute() so that the framework's strict schema
        # drift and data quality rules natively validate the new transformed dataframe.
        from lakelogic.core.external_logic import apply_external_logic

        if self.contract.external_logic:
            pre_count = 0
            if hasattr(self.adapter, "_get_row_count"):
                try:
                    pre_count = self.adapter._get_row_count(df)
                except Exception:  # pragma: no cover - defensive: row-count tolerated to fail
                    pass

            step_start = time.perf_counter()
            df, external_handled = apply_external_logic(
                self.contract,
                df,
                self.engine_name,
                self.last_run_id,
                self.last_source_path,
                add_trace_fn=self._add_current_trace,
                trace_step_fn=self.trace_step,
            )

            post_count = 0
            if hasattr(self.adapter, "_get_row_count"):
                try:
                    post_count = self.adapter._get_row_count(df)
                except Exception:  # pragma: no cover - defensive: row-count tolerated to fail
                    pass

            self._active_trace_steps.append(
                TraceStep(
                    step=f"External Logic ({self.contract.external_logic.type})",
                    timestamp=time.time(),
                    input_rows=pre_count,
                    output_rows=post_count,
                    duration_ms=(time.perf_counter() - step_start) * 1000,
                    details={"path": self.contract.external_logic.path},
                    status="ok",
                )
            )
        else:
            df, external_handled = apply_external_logic(
                self.contract,
                df,
                self.engine_name,
                self.last_run_id,
                self.last_source_path,
            )

        # If this run's output is going straight back into the same warehouse, tell
        # the adapter not to bring it home first. Decided BEFORE execute() because
        # the fetch happens inside it — by the time materialize() runs, the round
        # trip has already been paid.
        self._set_defer_fetch(materialize, materialize_target)

        # Superseded rows (`deduplicate: {superseded: keep}`) are collected by the in-frame
        # engines. A warehouse engine dedups inside its own SQL and cannot hand them back yet:
        # refused, so `keep` never silently means `drop`.
        from lakelogic.core.superseded import keeps_superseded

        _keep_superseded = keeps_superseded(self.contract)
        if _keep_superseded and self.engine_name not in ("polars", "duckdb", "spark"):
            raise ValueError(
                f"`deduplicate: {{superseded: keep}}` is not supported on the {self.engine_name} engine yet "
                "(supported: polars, duckdb, spark). Use `superseded: drop`, or run this contract on one of those."
            )
        self._superseded_frames = []

        # Execute via adapter (pre/post-transforms, schema bounds, and row rules)
        good_df, bad_df = self.adapter.execute(df)
        if _keep_superseded:
            self._superseded_frames = list(getattr(self.adapter, "dedup_superseded", None) or [])

        # Merge adapter trace if present
        if hasattr(self.adapter, "trace") and self.adapter.trace:
            self._active_trace_steps.extend(self.adapter.trace)

        # ── INTERNALLY ENFORCE SQL FIELD LIST ────────────────────────────────
        # If the user defined an explicit model and wants unknown_fields dropped,
        # prune undocumented columns.
        if good_df is not None and self.contract.model and self.contract.model.fields:
            # Resolve unknown_fields policy: server.schema_policy > contract.schema_policy > SchemaPolicy default
            from lakelogic.core.models import SchemaPolicy as _SP

            from lakelogic.core.models import effective_schema_policy

            policy = (effective_schema_policy(self.contract).unknown_fields or _SP().unknown_fields).lower()

            # If policy is 'drop', prune unknown columns.
            if policy == "drop":
                expected_cols = [f.name for f in self.contract.model.fields]
                # `_synthetic` marks generated test rows; it must survive every layer so a
                # synthetic row stays distinguishable from a real one downstream.
                expected_cols += [c for c in CARRIED_MARKERS if c not in expected_cols]

                # Polars Engine
                if self.engine_name == "polars":
                    existing = good_df.columns
                    kepts = [c for c in expected_cols if c in existing]
                    if kepts:
                        good_df = good_df.select(kepts)

                # Spark Engine
                elif self.engine_name == "spark":  # pragma: no cover
                    existing = good_df.columns
                    kepts = [c for c in expected_cols if c in existing]
                    # Preserve _source_file for lineage injection (added during load)
                    if "_source_file" in existing and "_source_file" not in kepts:
                        kepts.append("_source_file")
                    if kepts:
                        good_df = good_df.select(*kepts)

                # DuckDB / SQLite Engines
                elif self.engine_name in ("duckdb", "sqlite"):
                    existing = list(good_df.columns) if hasattr(good_df, "columns") else []
                    kepts = [c for c in expected_cols if c in existing]
                    if kepts and hasattr(good_df, "select"):
                        try:
                            # DuckDB PyRelation supports string args in select()
                            good_df = good_df.select(*kepts)
                        except Exception as exc:  # pragma: no cover - defensive: DuckDB API variance
                            logger.warning(f"DuckDB column select failed ({exc}), schema enforcement skipped")

                # Pandas Engine
                elif self.engine_name == "pandas":
                    existing = good_df.columns.tolist()
                    kepts = [c for c in expected_cols if c in existing]
                    if kepts:
                        good_df = good_df[kepts]

        # Inject lineage metadata
        step_start = time.perf_counter()
        from lakelogic.core.lineage import inject_lineage

        good_df, bad_df = inject_lineage(
            good_df,
            bad_df,
            self.contract,
            self.engine_name,
            self.last_run_id,
            self.pipeline_run_id,
            source_path,
        )
        # The same run id and source on the superseded rows, so they join to this run.
        self._superseded_frames = [
            inject_lineage(
                sf, sf, self.contract, self.engine_name, self.last_run_id, self.pipeline_run_id, source_path
            )[0]
            for sf in self._superseded_frames
        ]
        self._active_trace_steps.append(
            TraceStep(
                step="Lineage Injection",
                timestamp=time.time(),
                duration_ms=(time.perf_counter() - step_start) * 1000,
                status="ok",
            )
        )

        # `_source_file` only carries each row's file to the lineage column. Without `lineage:` it
        # was never dropped, so a load of two files had a column a load of one did not (2026-12-26).
        if not getattr(self, "_unpacked_origin", None):  # an archive always reports its members
            good_df, bad_df = (self._without_file_tag(f) for f in (good_df, bad_df))
            self._superseded_frames = [self._without_file_tag(f) for f in self._superseded_frames]

        # ── PII Masking ──────────────────────────────────────────────────
        # Apply per-field masking strategies defined in the contract model.
        # This runs AFTER lineage injection so lineage columns are preserved,
        # and BEFORE materialization so masked data is what gets written.
        # Tagged with ANY of the three categories, matching MaskingEngine's own
        # selector. This guard used to read `f.pii` alone while the engine masked
        # `pii or phi or sensitive`, so a contract whose confidential columns were
        # tagged `sensitive:` (or `phi:`) and none tagged `pii:` never constructed
        # the engine at all — the capability existed and silently never ran.
        #
        # Deliberately NOT also requiring `f.masking` here: the engine warns about
        # tagged fields that have no strategy, and that warning is the only signal a
        # user gets that their PII is going out unmasked. Gating on `masking` would
        # skip the engine and take the warning with it.
        pii_fields = []
        if self.contract.model and self.contract.model.fields:
            pii_fields = [f for f in self.contract.model.fields if f.pii or f.phi or f.sensitive]

        if pii_fields and good_df is not None:
            step_start_mask = time.perf_counter()
            try:
                from lakelogic.core.masking_engine import MaskingEngine

                # Resolve user groups from environment or contract metadata
                user_groups_raw = os.environ.get("LAKELOGIC_USER_GROUPS", "")
                user_groups = [g.strip() for g in user_groups_raw.split(",") if g.strip()] or None

                engine = MaskingEngine(
                    self.contract,
                    encryption_key=os.environ.get("LAKELOGIC_PII_KEY", ""),
                    hash_salt=os.environ.get("LAKELOGIC_PII_SALT", ""),
                )
                good_df = engine.apply(good_df, user_groups=user_groups)
                bad_df = self._mask_quarantine(engine, bad_df, user_groups, pii_fields)
                # Superseded rows carry the same personal data as quarantine rows: masked alike.
                self._superseded_frames = [
                    self._mask_quarantine(engine, sf, user_groups, pii_fields) for sf in self._superseded_frames
                ]

                # Extract PII vault DataFrame for dual-write if any fields
                # specify pii_vault
                vault_fields = engine.get_vault_fields()
                if vault_fields:
                    logger.info(
                        f"PII vault fields detected: {[f.name for f in vault_fields]}. "
                        f"Vault extraction available via MaskingEngine.extract_vault_df()."
                    )

                self._active_trace_steps.append(
                    TraceStep(
                        step="PII Masking",
                        timestamp=time.time(),
                        duration_ms=(time.perf_counter() - step_start_mask) * 1000,
                        status="ok",
                        details={
                            "fields_masked": len(engine.get_fields_to_mask(user_groups)),
                            # `getattr`, not attribute access: this line only builds an
                            # observability trace, and it sits INSIDE the masking try-block.
                            # A field object without `masking` would otherwise raise here —
                            # after masking already succeeded — and now that masking fails
                            # closed, a trace-building slip would abort a run whose data was
                            # correctly masked. Recording the trace must never be able to do
                            # that.
                            "strategies": {f.name: getattr(f, "masking", None) or "redact" for f in pii_fields},
                            "user_groups": user_groups,
                        },
                    )
                )
            except Exception as mask_exc:
                # FAIL CLOSED. Masking that fails must never fall through to writing the
                # rows unmasked: the contract declared those fields sensitive, and a
                # pipeline that quietly publishes them is worse than one that stops. This
                # previously warned and continued, which on Databricks serverless meant
                # every PII field a contract declared was written in the clear.
                #
                # `LAKELOGIC_ON_MASKING_FAILURE=warn` restores the old behaviour for an
                # operator who consciously accepts that risk; the default is to raise.
                on_failure = os.environ.get("LAKELOGIC_ON_MASKING_FAILURE", "fail").strip().lower()
                masked_fields = [f.name for f in pii_fields]
                if on_failure != "warn":
                    raise RuntimeError(
                        f"PII masking failed ({mask_exc}) — refusing to write "
                        f"{len(masked_fields)} declared sensitive field(s) unmasked: "
                        f"{', '.join(masked_fields)}. Fix the masking failure, or set "
                        f"LAKELOGIC_ON_MASKING_FAILURE=warn to publish unmasked deliberately."
                    ) from mask_exc
                logger.warning(
                    f"PII masking failed ({mask_exc}); LAKELOGIC_ON_MASKING_FAILURE=warn is "
                    f"set, so these fields are being written UNMASKED: {', '.join(masked_fields)}"
                )
                self._active_trace_steps.append(
                    TraceStep(
                        step="PII Masking",
                        timestamp=time.time(),
                        duration_ms=(time.perf_counter() - step_start_mask) * 1000,
                        status="error",
                        details={"error": str(mask_exc)},
                    )
                )

        # Summary logging
        counts = self._compute_counts(df, good_df, bad_df)
        # Rows whose dedup key was blank: never grouped, so never "deduplicated" —
        # they land in good (blank_keys: keep) or quarantine (blank_keys: quarantine)
        # and are already inside good + quarantined. Reported, not re-subtracted.
        _blank_keys = getattr(getattr(self, "adapter", None), "dedup_blank_keys", None)
        if _blank_keys is not None:
            counts["dedup_blank_keys"] = int(_blank_keys)
        if _keep_superseded:
            # Measured, not inferred: the rows the dedups removed are in hand. This is the
            # figure the superseded table must reconcile to.
            try:
                counts["deduplicated"] = sum(
                    int(sf.count()) if hasattr(sf, "sparkSession") else int(len(sf)) for sf in self._superseded_frames
                )
            except Exception as _sup_exc:  # pragma: no cover - a frame we cannot count
                logger.warning(f"Could not count superseded rows: {_sup_exc}")
        source_total = counts.get("source")
        total = counts.get("total")
        bad = counts.get("quarantined")
        if total is not None and bad is not None:
            quality_cfg = getattr(self.contract, "quality", None)
            enforce_required = True
            has_row_rules = False
            has_dataset_rules = False
            if quality_cfg is not None:
                enforce_required = bool(getattr(quality_cfg, "enforce_required", True))
                has_row_rules = bool(getattr(quality_cfg, "row_rules", []))
                has_dataset_rules = bool(getattr(quality_cfg, "dataset_rules", []))
            quality_enabled = enforce_required or has_row_rules or has_dataset_rules
            metadata = getattr(self.contract, "metadata", {}) or {}
            domain = self._resolved_domain
            system = self._resolved_system
            data_layer = self._resolved_data_layer
            # Resolve the target identifier for the run logs, most specific first.
            # `table_name` is what the run actually writes, so it wins; `dataset` is
            # the contract's own identifier; `title` is prose ("Trip cancellations")
            # and is a last resort — before this ordering a contract carrying BOTH a
            # dataset and a title logged the TITLE, so the line named something that
            # matches no table in the catalog.
            _info = getattr(self.contract, "info", None)
            _target_name = (
                getattr(_info, "table_name", None)
                or getattr(self.contract, "dataset", None)
                or getattr(_info, "title", None)
                or "unknown"
            )
            # Scope as a path rather than key=value pairs. The dataset is what makes
            # these lines tellable apart — one system emits a "Run complete" per
            # contract, so domain/system/layer alone repeat verbatim — but spelled out
            # as `[domain=marketplace, system=rideflow, layer=bronze,
            # dataset=bronze_rideflow_rider_profiles]` that is 91 characters saying
            # "rideflow" and "bronze" twice each, because the table name already
            # carries both. The path form is 44 characters and holds the same four
            # facts, which is the difference between a log line that fits one row and
            # one that wraps.
            tags = [part for part in (domain, system, data_layer) if part]
            if _target_name and _target_name != "unknown":
                tags.append(_compact_entity(_target_name, data_layer, system))
            tags_display = f" [{'/'.join(tags)}]" if tags else ""
            ratio = counts.get("quarantine_ratio")
            ratio_display = f"{ratio:.2%}" if ratio is not None else "n/a"
            dropped = counts.get("pre_transform_dropped")

            # Detect whether the transformations perform aggregation
            # (GROUP BY, COUNT, SUM, AVG, etc.).  When aggregation is present,
            # the row-count reduction is intentional summarisation — not data loss.
            _is_aggregation = False
            _transforms = getattr(self.contract, "transformations", None) or []
            if not isinstance(_transforms, list):  # pragma: no cover - defensive
                try:
                    _transforms = list(_transforms)
                except Exception:
                    _transforms = []
            for _t in _transforms:
                _sql = getattr(_t, "sql", None) or ""
                if _sql and any(
                    kw in _sql.upper() for kw in ("GROUP BY", "GROUP  BY", "SUM(", "COUNT(", "AVG(", "MIN(", "MAX(")
                ):
                    _is_aggregation = True
                    break

            # The mirror of the aggregation case above. A run that emits MORE rows
            # than it read is either an intended expansion (the contract declares an
            # explode) or an unintended fan-out — almost always a join on a
            # non-unique key, which duplicates revenue and is expensive to find
            # later because every row still looks individually valid.
            added = counts.get("pre_transform_added")
            _added_line = ""
            if added:
                _is_expansion = any(
                    getattr(_t, "explode", None) is not None or getattr(_t, "date_range_explode", None) is not None
                    for _t in _transforms
                )
                if _is_expansion:
                    counts["expanded_rows"] = added
                    counts["pre_transform_added"] = None  # declared, so not a finding
                    _added_line = f" | Expanded: {added}"
                else:
                    # Deliberately NOT reclassified away: nothing in the contract
                    # explains the extra rows, so this stays visible as itself.
                    _added_line = f" | UNEXPLAINED ROW INCREASE: {added}"
                    logger.warning(
                        f"Run emitted {added} more row(s) than it read "
                        f"({counts.get('total')} out vs {counts.get('source')} in) and no "
                        f"explode transformation is declared. A join on a non-unique key "
                        f"is the usual cause; every duplicated row still validates."
                    )

            # Choose the appropriate label and update counts dict for run log
            if dropped is not None and dropped > 0:
                if _is_aggregation:
                    _dropped_label = "Aggregated"
                    # Reclassify in counts so the run log and telemetry
                    # correctly distinguish summarisation from data loss.
                    counts["aggregated_rows"] = dropped
                    counts["pre_transform_dropped"] = 0
                else:
                    _dropped_label = "Pre-Transform Dropped"
                _dropped_line = f" | {_dropped_label}: {dropped}"
            else:
                _dropped_line = ""

            _dropped_display = f", {_dropped_label}: {dropped}" if dropped is not None and dropped > 0 else ""  # noqa: F841
            _source_display = f"Source: {source_total}, " if source_total is not None else ""  # noqa: F841
            # Abbreviated field names, same fields. "Source: 391 | Total: 391 | Good:
            # 391 | Quarantine: 0 | Ratio: 0.00%" is 70 characters of mostly labels;
            # "src=391 rows=391 ok=391 qtn=0 0.00%" is 35 and still says every one of
            # them. `n/a` is preserved deliberately: an unmeasured source must never
            # render as a confident 0.
            _src_display = source_total if source_total is not None else "n/a"
            # Say the FINAL outcome: a failed dataset rule under on_dataset_failure: quarantine
            # sets the whole batch aside just below, and "ok=3 qtn=0" printed before "Batch
            # quarantined" contradicted it (2026-11-18).
            _batch_bound = _dataset_failure_policy(self.contract.quality) == "quarantine" and any(
                not r.get("passed") for r in (getattr(self.adapter, "dataset_rule_results", None) or [])
            )
            _scoped = (
                list(getattr(self.contract.quality, "quarantine_scope", None) or []) if self.contract.quality else []
            )
            if quality_enabled and _batch_bound and _scoped:
                # Only the failing groups are set aside (decided just below); not "ok=0".
                logger.info(
                    f"Run complete{tags_display} | src={_src_display} rows={total}{_dropped_line}{_added_line} "
                    f"(a dataset rule failed: failing {'/'.join(_scoped)} groups are quarantined)"
                )
            elif quality_enabled and _batch_bound:
                logger.info(
                    f"Run complete{tags_display} | src={_src_display} rows={total} ok=0 "
                    f"qtn={total}{_dropped_line}{_added_line} (batch quarantined: a dataset rule failed)"
                )
            elif quality_enabled:
                logger.info(
                    f"Run complete{tags_display} | "
                    f"src={_src_display} rows={total} ok={counts.get('good')} "
                    f"qtn={bad}{_dropped_line}{_added_line} {ratio_display}"
                )
            else:
                logger.info(f"Run complete{tags_display} | src={_src_display} rows={total}{_dropped_line}{_added_line}")

            if bad > 0:
                reason_summary = ""
                if bad_df is not None:
                    error_col = getattr(self.adapter, "ERROR_COLUMN", "_lakelogic_errors")
                    reasons = []
                    try:
                        import polars as pl

                        if isinstance(bad_df, pl.DataFrame) and error_col in bad_df.columns:
                            s = bad_df.get_column(error_col).explode().drop_nulls()
                            if len(s) > 0:
                                counts_df = s.value_counts(sort=True)
                                reasons = [f"{row[0]} ({row[1]})" for row in counts_df.iter_rows() if row[0]]
                    except Exception:  # pragma: no cover - defensive: polars schema variance
                        pass

                    if not reasons:
                        try:
                            import pandas as pd

                            if isinstance(bad_df, pd.DataFrame) and error_col in bad_df.columns:
                                err_counts = bad_df[error_col].explode().dropna().value_counts()
                                reasons = [f"{k} ({v})" for k, v in err_counts.items() if k]
                        except Exception:  # pragma: no cover - defensive: pandas schema variance
                            pass

                    if not reasons and hasattr(bad_df, "select") and hasattr(bad_df, "groupBy"):
                        try:
                            from pyspark.sql.functions import col, explode_outer

                            if error_col in bad_df.columns:
                                err_counts = (
                                    bad_df.select(explode_outer(col(error_col)).alias("err"))
                                    .filter(col("err").isNotNull())
                                    .groupBy("err")
                                    .count()
                                    .orderBy(col("count").desc())
                                    .limit(10)
                                    .collect()
                                )
                                reasons = [f"{row['err']} ({row['count']})" for row in err_counts if row["err"]]
                        except Exception:  # pragma: no cover - defensive: requires Spark fixture
                            pass

                    if reasons:
                        top_reasons = reasons[:10]
                        if len(reasons) > 10:
                            top_reasons.append(f"...and {len(reasons) - 10} more")
                        reason_summary = (
                            "\n\nRule Failure Breakdown (records can fail multiple rules):\n- "
                            + "\n- ".join(top_reasons)
                        )

                msg = (
                    f"LakeLogic Alert: {bad} records quarantined in '{contract_title}'. "
                    f"Total (post-transform): {total} (ratio {ratio_display}){reason_summary}"
                )
                self.notify(event="quarantine", message=msg)

        # Check dataset rules
        if hasattr(self.adapter, "dataset_rule_results"):
            failures = [r for r in self.adapter.dataset_rule_results if not r.get("passed")]
            if failures:
                details = "; ".join([f"{r.get('name')}={r.get('value')}" for r in failures])
                msg = f"LakeLogic Dataset Quality Check failed in '{contract_title}': {details}"
                self.notify(event="dataset_quality_check", message=msg)

                # What a failed dataset rule does to the batch (quality.on_dataset_failure).
                readable = "; ".join(_describe_dataset_failure(r) for r in failures)
                policy = _dataset_failure_policy(self.contract.quality)
                if policy == "stop":
                    raise DatasetRulesFailed(
                        f"Pipeline halted: Dataset Quality rules failed in '{contract_title}': {readable}"
                    )
                scope = list(
                    getattr(self.contract.quality, "quarantine_scope", None)
                    or (getattr(self.contract.quality, "model_extra", None) or {}).get("quarantine_scope")
                    or []
                )
                scoped = (
                    _quarantine_failing_groups(self.adapter, good_df, failures, scope, self.contract.dataset)
                    if policy == "quarantine" and scope
                    else None
                )
                if scoped is not None:
                    # Only the groups that failed are set aside (quality.quarantine_scope); the
                    # rest of the batch is written (2026-11-18: "only symbols that failed").
                    good_df, failed_part, groups_reason = scoped
                    _, failed_part = _quarantine_whole_batch(failed_part, None, f"Group rejected: {groups_reason}")
                    import polars as _pl

                    frames = [f for f in (bad_df, failed_part) if f is not None and f.height]
                    bad_df = _pl.concat(frames, how="diagonal_relaxed") if frames else failed_part
                    counts = self._compute_counts(df, good_df, bad_df)
                    self.groups_quarantined = groups_reason
                    logger.warning(f"Groups quarantined for '{contract_title}': {groups_reason}. The rest is written.")
                elif policy == "quarantine":
                    # The whole batch goes to quarantine with the rule as its reason; nothing
                    # reaches the target, and the run carries on (2026-11-18).
                    good_df, bad_df = _quarantine_whole_batch(good_df, bad_df, f"Batch rejected: {readable}")
                    self.batch_quarantined = readable
                    counts = self._compute_counts(df, good_df, bad_df)
                    logger.warning(
                        f"Batch quarantined for '{contract_title}': {readable}. "
                        "Nothing is written to the target; the run carries on."
                    )

        # Schema drift detection (ingest mode)
        drift = getattr(self.adapter, "schema_drift", {}) or {}
        self._soft_delete_absent = []
        if drift.get("missing_fields") or drift.get("unknown_fields"):
            # Exclude columns that will be created by transformations
            derived_fields = set()
            rename_targets = set()  # new names (will appear after rename)
            rename_sources = set()  # old names (expected in source, removed after rename)
            drop_columns = set()  # columns explicitly dropped (acknowledged, not drift)
            if self.contract.transformations:
                for t in self.contract.transformations:
                    t_dict = t if isinstance(t, dict) else (t.model_dump() if hasattr(t, "model_dump") else {})
                    # Derived columns (phase: post)
                    derive = t_dict.get("derive") or {}
                    if derive.get("field"):
                        derived_fields.add(derive["field"])
                    # Rename mappings — source → target
                    rename = t_dict.get("rename") or {}
                    mappings = rename.get("mappings") or {}
                    for src, tgt in mappings.items():
                        rename_sources.add(src)
                        rename_targets.add(tgt)
                    # Nested-data steps: their OUTPUT is created here (not missing from the
                    # source) and their INPUT is consumed here (not unknown). Without this every
                    # flatten→explode→json_extract contract warned missing=[sku] unknown=[items].
                    for _step in ("explode", "json_extract"):
                        cfg = t_dict.get(_step) or {}
                        if not cfg:
                            continue
                        out = cfg.get("output") or cfg.get("field")
                        if out:
                            derived_fields.add(out)
                        for _in in (cfg.get("source"), cfg.get("field") if _step == "explode" else None):
                            if _in:
                                rename_sources.add(_in)
                    # Drop columns — explicitly removed by the contract
                    drop = t_dict.get("drop") or {}
                    drop_cols = drop.get("columns") or []
                    for col in drop_cols:
                        drop_columns.add(col)

            # Filter out false alarms
            missing = drift.get("missing_fields", [])
            unknown = drift.get("unknown_fields", [])
            # _source_file is a transient column from _metadata.file_path
            # capture — excluded from drift as it's dropped after lineage.
            internal_cols = {"_source_file"}
            # Check if the contract has SQL transformations (post-phase).
            # When SQL transforms exist, the source DataFrame columns are
            # intermediate inputs consumed by SQL — they are NOT drift.
            # e.g. bronze has 'event_params_json' which is transformed to
            # 'ga_session_id' in silver. Without this, every bronze column
            # that isn't in the silver model gets flagged as "unknown".
            has_sql_transforms = False
            if self.contract.transformations:
                import re

                _KNOWN_TYPES = {
                    "VARCHAR",
                    "BIGINT",
                    "SMALLINT",
                    "TINYINT",
                    "INTEGER",
                    "BOOLEAN",
                    "STRING",
                    "INT",
                    "LONG",
                    "DOUBLE",
                    "FLOAT",
                    "DATE",
                    "TIMESTAMP",
                }
                for t in self.contract.transformations:
                    t_dict = t if isinstance(t, dict) else (t.model_dump() if hasattr(t, "model_dump") else {})
                    sql_text = t_dict.get("sql")
                    if sql_text:
                        has_sql_transforms = True
                        # Best effort: parse AS aliases so they aren't flagged as missing schema drift
                        for m in re.finditer(r'\bAS\s+(["\w]+)', str(sql_text), re.IGNORECASE):
                            alias = m.group(1).strip("\"'")
                            if alias.upper() not in _KNOWN_TYPES:
                                derived_fields.add(alias)
            # ── SCD2 control columns are injected by the materializer ────────
            # They won't exist in the source DataFrame at drift-check time,
            # so suppress them from "missing" warnings.
            _mat_cfg = getattr(self.contract, "materialization", None)
            _mat_strategy = getattr(_mat_cfg, "strategy", None) if _mat_cfg else None
            if _mat_strategy == "scd2":
                _scd2_cfg = getattr(_mat_cfg, "scd2", None)
                if _scd2_cfg:
                    _scd2_dict = (
                        _scd2_cfg
                        if isinstance(_scd2_cfg, dict)
                        else (_scd2_cfg.model_dump() if hasattr(_scd2_cfg, "model_dump") else {})
                    )
                    for _scd2_key in (
                        "surrogate_key",
                        "effective_from_field",
                        "effective_to_field",
                        "current_flag_field",
                        "version_column",
                        "change_reason_column",
                    ):
                        _scd2_val = _scd2_dict.get(_scd2_key)
                        if _scd2_val:
                            derived_fields.add(_scd2_val)

            # ── Soft delete columns are written by the merge, not the source ──
            # Not drift, but still absent from the batch: the merge must leave their stored
            # values alone (_without_absent_columns_for_merge), so they are remembered.
            _soft_delete = {
                getattr(_mat_cfg, _key, None)
                for _key in ("soft_delete_column", "soft_delete_time_column", "soft_delete_reason_column")
            } - {None}
            if _mat_strategy == "merge":
                self._soft_delete_absent = sorted(set(missing) & _soft_delete)

            real_missing = sorted(set(missing) - derived_fields - rename_targets - set(self._soft_delete_absent))

            # Remove rename sources, drop columns, internal columns, and framework lineage columns
            real_unknown = sorted(
                c
                for c in set(unknown) - rename_sources - drop_columns - internal_cols - derived_fields
                if not c.startswith(("_lakelogic_", "__"))  # "__": reader/engine scratch (e.g. __type_err__record)
                and c not in CARRIED_MARKERS
            )

            # If SQL transformations exist, source columns are expected to
            # differ from model fields — suppress unknown column warnings.
            if has_sql_transforms:
                real_unknown = []

            # Update the drift dictionary to suppress these internal columns in the final run log
            if "missing_fields" in drift:
                drift["missing_fields"] = real_missing
            if "unknown_fields" in drift:
                drift["unknown_fields"] = real_unknown

            from lakelogic.core.models import SchemaPolicy as _SP

            _default_policy = _SP().unknown_fields
            policy = drift.get("policy", _default_policy)
            if real_missing or real_unknown:
                drift_msg = (
                    f"Schema drift detected for '{contract_title}': missing={real_missing}, unknown={real_unknown}"
                )
                logger.warning(drift_msg)
                if policy == "quarantine":
                    self.notify(event="schema_drift", message=drift_msg)

        # Extract validation failure details early so both fail-fast paths can surface them
        row_rule_failures = self._extract_row_rule_failures(bad_df)

        # Fail-fast if quarantine is disabled
        if self.contract.quarantine and not self.contract.quarantine.enabled:
            if bad and bad > 0:
                _detail_lines = []
                for f in row_rule_failures[:10]:
                    _msg = f.get("message") or f.get("name") or str(f)
                    _detail_lines.append(f"  • {_msg}")
                _detail_str = "\n".join(_detail_lines) if _detail_lines else "  (no rule details captured)"
                raise ValueError(
                    f"Quarantine disabled but {bad} record(s) failed validation for '{contract_title}'.\n"
                    f"Validation failures:\n{_detail_str}"
                )

        # Build run report and optionally write a log
        try:
            from lakelogic.core.slo import compute_slos

            slos = compute_slos(self.contract, good_df, counts, self.engine_name)
        except ImportError:
            # compute_slos was removed; SLOValidator uses a DomainRegistry now.
            # Per-contract SLO checks are deferred to the pipeline level.
            slos = []
        self.last_report = self._build_report(contract_title, counts, slos, row_rule_failures, drift)
        if getattr(self, "_is_reprocess", False):
            self._attach_reprocess_checks(good_df)
        # Bad rows per severity level, for the domain's `slo.quality.by_severity`. Absent = not counted.
        _by_level = self._rows_failed_by_severity(bad_df, bad)
        if _by_level is not None:
            self.last_report["rule_failures_by_severity"] = _by_level
        # Every run says how it ended, in the run log's `status` (it was empty for normal runs,
        # and a quarantined batch looked like 100% failed rows; 2026-11-18). A run that fails
        # raises before here; capture_failure() records "failed".
        self.last_report.setdefault("status", "success")
        if self.batch_quarantined:
            # Counted apart from quarantined ROWS: a batch rejected by a dataset rule.
            self.last_report["status"] = "batch_quarantined"
            self.last_report["batch_quarantined"] = True
            self.last_report["batch_quarantine_reason"] = self.batch_quarantined
            self.last_report["error_message"] = f"Batch rejected: {self.batch_quarantined}"
        elif self.groups_quarantined:
            # Some groups (quality.quarantine_scope) were set aside: "success" hid them from
            # monitoring, which saw only a row count (2026-11-19).
            self.last_report["status"] = "success_with_rejects"
            self.last_report["groups_quarantined_reason"] = self.groups_quarantined
            # The run log's `rejects_reason` column; error_message stays empty on a success.

        # Extract pre-transform filter string for run log
        pre_filters = []
        if self.contract.transformations:
            for t in self.contract.transformations:
                t_dict = t if isinstance(t, dict) else (t.model_dump() if hasattr(t, "model_dump") else {})
                t_phase = (t_dict.get("phase") or "post").lower()
                if t_phase == "pre" and t_dict.get("filter") and t_dict["filter"].get("sql"):
                    pre_filters.append(t_dict["filter"]["sql"])
        if pre_filters:
            self.last_report["pre_transform_filter"] = " AND ".join(f"({f})" for f in pre_filters)

        # Extract max watermark value if computed
        inc_meta = getattr(self, "_incremental_metadata", {})
        if "max_watermark_value" in inc_meta:
            self.last_report["max_watermark_value"] = inc_meta["max_watermark_value"]

        # Attach dlt extraction state for persistence in run log
        _dlt_state = getattr(self, "_pending_dlt_state_json", None)
        if _dlt_state:
            self.last_report["dlt_state_json"] = _dlt_state

        # Capture contract-level SLO row count thresholds for point-in-time auditability
        slo_cfg = getattr(self.contract, "service_levels", None)
        if slo_cfg:
            rc = (
                getattr(slo_cfg, "row_count", None)
                if hasattr(slo_cfg, "row_count")
                else (slo_cfg.get("row_count") if isinstance(slo_cfg, dict) else None)
            )
            if rc:
                min_r = (
                    getattr(rc, "min_rows", None)
                    if hasattr(rc, "min_rows")
                    else (rc.get("min_rows") if isinstance(rc, dict) else None)
                )
                max_r = (
                    getattr(rc, "max_rows", None)
                    if hasattr(rc, "max_rows")
                    else (rc.get("max_rows") if isinstance(rc, dict) else None)
                )
                if min_r is not None:
                    self.last_report["slo_row_count_min"] = min_r
                if max_r is not None:
                    self.last_report["slo_row_count_max"] = max_r

        # ── SLO breach notification dispatch ──────────────────────────
        # Check computed SLO results for failures and fire slo_breach
        # events through the existing notification system.
        # Skip config-mismatch failures (inherited SLO referencing fields
        # that don't exist on this contract's schema).
        _SLO_SKIP_REASONS = {"no_data", "no_data_or_threshold"}
        if slos and isinstance(slos, dict):
            breaches = []
            for check_name, check_result in slos.items():
                if isinstance(check_result, dict) and check_result.get("passed") is False:
                    reason = check_result.get("reason", "")
                    if reason in _SLO_SKIP_REASONS:
                        logger.debug(
                            f"SLO {check_name} skipped for '{contract_title}': "
                            f"field={check_result.get('field', '?')} ({reason})"
                        )
                        continue
                    detail_parts = []
                    if check_result.get("field"):
                        detail_parts.append(f"field={check_result['field']}")
                    if check_name == "row_count":
                        low, high = check_result.get("min_rows"), check_result.get("max_rows")
                        limits = [f"at least {low:,}"] if low is not None else []
                        limits += [f"at most {high:,}"] if high is not None else []
                        detail_parts = [f"{check_result.get('rows', 0):,} rows, expected {' and '.join(limits)}"]
                    if check_result.get("delay_seconds") is not None:
                        delay_min = round(check_result["delay_seconds"] / 60, 1)
                        detail_parts.append(f"delay={delay_min}min")
                    if check_result.get("threshold"):
                        detail_parts.append(f"threshold={check_result['threshold']}")
                    if check_result.get("actual_pct") is not None:
                        detail_parts.append(f"actual={check_result['actual_pct']}%")
                    if check_result.get("reason"):
                        detail_parts.append(check_result["reason"])
                    breaches.append(
                        {
                            "check": check_name,
                            "detail": ", ".join(detail_parts) if detail_parts else "failed",
                        }
                    )

            if breaches:
                breach_lines = [f"  • {b['check']}: {b['detail']}" for b in breaches]
                breach_msg = f"SLO breach detected for '{contract_title}':\n" + "\n".join(breach_lines)
                logger.warning(breach_msg)
                try:
                    self.notify(event="slo_breach", message=breach_msg)
                except Exception as e:  # pragma: no cover - defensive: notify backend optional
                    logger.debug(f"SLO breach notification failed: {e}")

        # Run log is written by the pipeline runner after materialize()
        # so it can capture the final status (succeeded/failed).

        # Materialize if requested
        if materialize and not external_handled:
            step_start = time.perf_counter()
            self.materialize(good_df, bad_df, target_path=materialize_target)
            self._active_trace_steps.append(
                TraceStep(
                    step="Materialization",
                    timestamp=time.time(),
                    duration_ms=(time.perf_counter() - step_start) * 1000,
                    status="ok",
                )
            )

        # Optional Remote Reporting (SaaS Bridge)
        try:  # pragma: no cover - defensive: RemoteObserver is opt-in SaaS feature
            from lakelogic.core.observer import RemoteObserver

            observer = RemoteObserver()
            observer.report(self.last_report)
        except Exception as exc:
            logger.debug(f"Remote observer not available or failed: {exc}")

        # Call to action for SaaS (opt-in only)
        quarantined = counts.get("quarantined")
        if quarantined is None:
            quarantined = 0
        if quarantined > 0 and os.getenv("LAKELOGIC_SHOW_TIPS", "false").lower() == "true":
            logger.info(
                "🛡️  View deep quarantine analysis & historical drift on Lineage Logic: https://lineagelogic.com"
            )

        total_duration_ms = (time.perf_counter() - start_time) * 1000
        end_time_utc = time.time()

        import datetime

        self.last_report["start_time"] = datetime.datetime.fromtimestamp(
            start_time_utc, tz=datetime.timezone.utc
        ).isoformat()
        self.last_report["end_time"] = datetime.datetime.fromtimestamp(
            end_time_utc, tz=datetime.timezone.utc
        ).isoformat()
        self.last_report["run_duration_seconds"] = total_duration_ms / 1000.0

        # ── Cost estimation ───────────────────────────────────────────
        try:
            from lakelogic.core.cost_provider import resolve_cost_provider

            cost_config = None
            metadata = getattr(self.contract, "metadata", {}) or {}
            cost_config = metadata.get("cost")
            cost_provider = resolve_cost_provider(cost_config)
            _counts = self.last_report.get("counts", {})
            cost_estimate = cost_provider.estimate(
                run_id=self.last_run_id or "",
                duration_seconds=total_duration_ms / 1000.0,
                rows=_counts.get("total", 0) if isinstance(_counts, dict) else 0,
                domain=metadata.get("domain", ""),
                system=metadata.get("system", ""),
                layer=metadata.get("data_layer", ""),
            )
            # No provider → 0.0 at confidence "none": that is "not measured", not
            # "free". Record NULL so no reader shows a confident 0.00 USD.
            _measured = (cost_estimate.confidence or "none") != "none"
            self.last_report["estimated_cost"] = cost_estimate.estimated_cost if _measured else None
            self.last_report["cost_currency"] = cost_estimate.currency if _measured else None
            self.last_report["cost_confidence"] = cost_estimate.confidence or "none"
        except Exception as _cost_exc:
            logger.debug(f"Cost estimation skipped: {_cost_exc}")
            self.last_report["estimated_cost"] = None
            self.last_report["cost_currency"] = None
            self.last_report["cost_confidence"] = "none"

        trace = ExecutionTrace(
            run_id=self.last_run_id,
            steps=self._active_trace_steps,
            total_duration_ms=total_duration_ms,
        )
        # Clear active trace steps after run
        self._active_trace_steps = []

        result = ValidationResult(good_df, bad_df, raw=df, trace=trace)
        self.last_result = result

        if self.trace_enabled:
            self.show_trace(trace)
            self._log_row_samples(result)

        return result

    def show_trace(self, trace: Optional[Any] = None):
        """Manually display the execution trace for the last run."""
        try:
            from lakelogic.cli.main import _display_trace

            has_cli = True
        except ImportError:
            has_cli = False

        trace_to_show = trace
        if not trace_to_show:
            if hasattr(self, "last_result") and self.last_result and self.last_result.trace:
                trace_to_show = self.last_result.trace
            elif hasattr(self, "_active_trace_steps") and self._active_trace_steps:
                from lakelogic.core.models import ExecutionTrace

                trace_to_show = ExecutionTrace(run_id=self.last_run_id or "latest", steps=self._active_trace_steps)

        if not trace_to_show:
            return

        if has_cli:
            _display_trace(trace_to_show)
        else:
            logger.info(f"Execution Trace: run_id={trace_to_show.run_id}")
            for step in trace_to_show.steps:
                logger.info(f"[{step.status.upper()}] {step.step} ({step.duration_ms}ms)")

    def _log_row_samples(self, result: ValidationResult):
        """Log sample rows for debugging when tracing is enabled."""
        try:
            if result.good is not None:
                count = self.adapter._get_row_count(result.good)
                if count and count > 0:
                    logger.debug(f"Row Sample (GOOD): {self._get_sample_text(result.good)}")
            if result.bad is not None:
                count = self.adapter._get_row_count(result.bad)
                if count and count > 0:
                    logger.debug(f"Row Sample (QUARANTINED): {self._get_sample_text(result.bad)}")
        except Exception as e:  # pragma: no cover - defensive: row sampling tolerated to fail
            logger.debug(f"Could not log row samples: {e}")

    def _get_sample_text(self, df: Any) -> str:
        """Convert a slice of the dataframe to a readable string."""
        if df is None:
            return "None"
        try:
            # Polars
            if hasattr(df, "head"):
                return "\n" + str(df.head(3))
            # Pandas
            if hasattr(df, "iloc"):
                return "\n" + str(df.head(3))
            # DuckDB
            if hasattr(df, "limit"):
                return "\n" + str(df.limit(3).df())
            return str(df)
        except Exception:  # pragma: no cover - defensive: sample conversion tolerated to fail
            return "(sample conversion failed)"

    @staticmethod
    def _path_key_values(file_path: str) -> Dict[str, str]:
        """`{key: value}` for every `key=value` folder in one file's path.

        `landing/orders/country=GB/dt=2026-09-11/part.parquet` ->
        `{"country": "GB", "dt": "2026-09-11"}`. Order is outermost-first; a later segment
        wins on the (pathological) repeat, which is the folder nearest the file.
        """
        out: Dict[str, str] = {}
        for segment in str(file_path).replace("\\", "/").split("/"):
            if "=" not in segment:
                continue
            key, _, value = segment.partition("=")
            key, value = key.strip(), value.strip()
            if not (key and value and key.replace("_", "").isalnum()):
                continue
            # HIVE'S NULL IS A NULL, NOT A VALUE CALLED "__HIVE_DEFAULT_PARTITION__".
            #
            # A row whose partition column is null has no folder to live in, so every engine
            # here files it under `<col>=__HIVE_DEFAULT_PARTITION__`. Read back as a plain
            # string that becomes the column's VALUE — and the fact that it was missing is
            # destroyed: a `not_null` rule downstream can never catch it, because the column
            # is now populated with something that looks real. Mapped back to None so a
            # missing value stays missing and the rule that exists to catch it can.
            if value in _HIVE_NULL_PARTITION_VALUES:
                out[key] = None  # type: ignore[assignment]
                continue
            out[key] = value
        return out

    def _declared_path_keys(self, file_paths: Sequence[str]) -> Tuple[str, ...]:
        """The `key=value` landing keys this contract DECLARES as model fields.

        A landing laid out as `country=GB/...` carries the country in the PATH, not in the
        files: every engine here read those folders and produced no `country` column, so a
        contract declaring the field logged "schema drift: missing=['country']" on every run
        and a `partition_by: [country]` was pruned at write time — the layout the data
        arrived in could not survive being read.

        Narrow on purpose. Only a key the contract already declares becomes a column, so a
        contract that says nothing about its folders reads exactly as it did before: no new
        columns, no new drift, nothing to re-approve.
        """
        model = getattr(self.contract, "model", None)
        declared = {
            str(getattr(f, "name", "")).lower()
            for f in (getattr(model, "fields", None) or [])
            if getattr(f, "name", None)
        }
        if not declared:
            return ()
        found: List[str] = []
        for fp in file_paths or []:
            for key in self._path_key_values(fp):
                if key.lower() in declared and key not in found:
                    found.append(key)
        return tuple(found)

    def run_source(
        self,
        source: Optional[Union[str, Path]] = None,
        *,
        reprocess_from: Optional[str] = None,
        reprocess_to: Optional[str] = None,
        reprocess_column: Optional[str] = None,
        reprocess_values: Optional[List[str]] = None,
        lookback_days: Optional[int] = None,
        reprocess_request: Optional[str] = None,
        _staged: bool = False,
    ) -> ValidationResult:
        """
        Loads data from a source file and runs the contract in one step.
        The data is loaded using the engine's optimized reader.

        Args:
            source: Optional file path to load. If None, uses path from contract.
            reprocess_from: Optional start date (YYYY-MM-DD) for date-range
                reprocessing.  When set, the incremental watermark is bypassed
                and only rows where the reprocess date column >= this value
                are kept.  The column is resolved from
                ``materialization.reprocess_date_column``; if not set, the
                first ``partition_by`` column is used.
            reprocess_to: Optional end date (YYYY-MM-DD) for date-range
                reprocessing.  Rows where the date column <= this value are
                kept.  Can be used alone or with ``reprocess_from``.
            reprocess_column: Optional column name for ID-based reprocessing.
            reprocess_values: Optional list of values for ID-based reprocessing.
            lookback_days: Optional runtime override for partition lookback_days.
                Overrides the contract's ``source.partition.lookback_days``.
            reprocess_request: Optional id of a request file in ``reprocess/`` to carry out now,
                including one with ``run: manual``. Without it, the first ``run: auto`` request
                this table has not done, whose upstream tables have, is carried out
                (core/reprocess_requests.py).

        Returns:
            ValidationResult object (unpacks to good_df, bad_df).
        """
        # A DataFrame handed to run_source is run as data, not read as a path: `source or …`
        # asked a Polars frame for its truth value and crashed ("the truth value of a
        # DataFrame is ambiguous", 2026-11-18). run(df) is the documented call for frames.
        if source is not None and not isinstance(source, (str, Path)) and hasattr(source, "columns"):
            return self.run(source)
        self._active_trace_steps = []
        self._run_log_already_written = False
        # False until the rows are read and handed to run(): a failure before that point is a
        # file that could not be read, which `post_ingestion.on_error` acts on.
        self._validation_started = False

        # A reprocess request file in reprocess/ beside contracts/ that lists this contract:
        # explicit dates win. Status comes from this environment's run log, never the file.
        self._reprocess_request = None
        self._period_column = None
        self._unread_marked = False
        _hold_request, self._hold_reprocess_request = getattr(self, "_hold_reprocess_request", False), False
        if not (reprocess_from or reprocess_to or reprocess_values or _hold_request):
            from lakelogic.core.reprocess_requests import pending

            # `lakelogic-driver --reprocess-request ID` (or a job setting the variable) names a
            # request for the whole run; only the contracts that request lists act on it.
            named = reprocess_request or os.environ.get("LAKELOGIC_REPROCESS_REQUEST") or None
            self._reprocess_request = pending(
                self.contract,
                engine_name=getattr(self, "engine_name", None),
                environment=getattr(self, "_resolved_environment", None),
                dataset=self._run_log_dataset(),
                data_layer=getattr(self, "_resolved_data_layer", None),
                named=named,
                contract_path=getattr(self, "_explicit_contract_path", None),
            )
            if reprocess_request and self._reprocess_request is None:
                raise ValueError(f"No reprocess request '{reprocess_request}' lists this contract.")
            if self._reprocess_request is None and not named:
                self._reprocess_request = self._follow_upstream_late_repair()
            if self._reprocess_request is not None:
                reprocess_from = self._reprocess_request.from_
                reprocess_to = self._reprocess_request.to
                if self._reprocess_request.only:
                    reprocess_values = list(self._reprocess_request.only["values"])
                    reprocess_column = self._reprocess_request.column
                # A table that adds up by period cannot be restated for a few days or records:
                # recompute the whole periods the window touches.
                from lakelogic.core import late_members as _lm

                _grain = _lm.period_of(self.contract)
                self._period_column = _lm.period_column(self.contract) if _grain else None
                if _grain:
                    reprocess_from, reprocess_to = _lm.widen(reprocess_from, reprocess_to or reprocess_from, _grain)
                    reprocess_values = None
                    logger.info(f"Adds up by {_grain}: reprocessing whole periods {reprocess_from} to {reprocess_to}.")
                    if not self._period_column:
                        logger.warning(
                            f"Adds up by {_grain} but has no DATE_TRUNC period column: whole periods are "
                            "recomputed and merged, but a group the fix emptied is not removed."
                        )
                logger.info(
                    f"Carrying out reprocess request '{self._reprocess_request.id}' for "
                    f"{self._reprocess_request.table} from {reprocess_from} to {reprocess_to or 'now'}"
                )
        elif reprocess_request:
            raise ValueError("Name a reprocess request, or give reprocess dates; not both.")
        if (reprocess_from or reprocess_to) and self._reprocess_request is None:
            # A window reprocess by dates: refuse a table it would damage (same rule as requests).
            from lakelogic.core.reprocess_requests import unsafe_write

            _unsafe = unsafe_write(self.contract)
            if _unsafe:
                raise ValueError(f"Reprocess not run: {_unsafe}.")
            if not reprocess_values:
                # The same window as a request listing this table counts towards it.
                from lakelogic.core.reprocess_requests import matching

                self._reprocess_request = matching(
                    self.contract,
                    reprocess_from,
                    reprocess_to,
                    contract_path=getattr(self, "_explicit_contract_path", None),
                )
                if self._reprocess_request is not None:
                    logger.info(f"Manual reprocess recorded against request '{self._reprocess_request.id}'.")

        # Store reprocess range for downstream use by materialize
        self._reprocess_from = reprocess_from
        self._reprocess_to = reprocess_to
        self._reprocess_values = reprocess_values

        # Per-contract reprocess_column: each layer can map to its own column name
        # (e.g. bronze=cus_id, silver=cus_ap_id, gold=cus_ss_id).
        # Falls back to the global reprocess_column parameter from the pipeline.
        mat = getattr(self.contract, "materialization", None)
        per_contract_col = getattr(mat, "reprocess_column", None) if mat else None
        resolved_reprocess_column = per_contract_col or reprocess_column
        self._reprocess_column = resolved_reprocess_column
        if per_contract_col and reprocess_column and per_contract_col != reprocess_column:
            logger.info(
                f"Using per-contract reprocess_column '{per_contract_col}' (overriding global '{reprocess_column}')"
            )

        _req = self._reprocess_request
        if _req is not None and _req.only:
            # The request names the column this table filters on; it wins over the contract's.
            resolved_reprocess_column = self._reprocess_column = _req.column
        elif reprocess_values:
            # Named records by hand: the same rule as a targeted request.
            from lakelogic.core.reprocess_requests import unsafe_targeted

            _unsafe = unsafe_targeted(self.contract, resolved_reprocess_column)
            if _unsafe:
                raise ValueError(f"Reprocess not run: {_unsafe}.")
        self._refuse_ignored_settings()
        self._is_reprocess = bool(reprocess_from or reprocess_to or (resolved_reprocess_column and reprocess_values))
        self._reloaded_files: List[Dict[str, Any]] = []
        self._reprocess_files: Optional[Dict[str, Any]] = None

        # ── a message broker declared in the contract (Kafka / Azure Event Hubs) ──
        if _stream_kind(self.contract.source):
            from .attempts import begin_write

            begin_write()  # a stream writes each batch as it reads: past its time limit, never start one
        if _stream_kind(self.contract.source) in KAFKA_STREAM_KINDS:
            return self._run_kafka_stream_source()
        # ── a cloud event service (Amazon Kinesis, Google Pub/Sub): Databricks' built-in source ──
        if _stream_kind(self.contract.source) in CLOUD_STREAM_KINDS:
            if self.engine_name != "spark":
                # Polars / DuckDB: a Python reader through StreamSink, position in LakeLogic's checkpoint.
                return self._run_cloud_stream_python()
            return self._run_cloud_stream_source()
        # ── a landing folder read as a stream (each new file once) ──
        if _stream_kind(self.contract.source) in FILE_STREAM_KINDS:
            if self.engine_name == "spark":
                return self._run_file_stream_source()
            # Spark keeps the files it has read in the stream checkpoint; here LakeLogic keeps
            # them at the same location (read_file_checkpoint), committed after the write.
            _fs_opts = dict(getattr(self.contract.source, "options", None) or {})
            self._file_stream_checkpoint = self._stream_checkpoint(
                _fs_opts, str(getattr(self.contract.source, "path", "") or "files")
            )
            self.contract.source = _file_stream_as_incremental_landing(self.contract.source)
        # ── a Delta table read as a stream (Silver over a streaming Bronze) ──
        if _stream_kind(self.contract.source) in TABLE_STREAM_KINDS:
            if self.engine_name == "spark":
                return self._run_delta_stream_source()
            # No Structured Streaming here (Polars / DuckDB): the same table, read incrementally.
            self.contract.source = _delta_stream_as_incremental_table(self.contract.source)

        # ── dedicated readers: dlt (API), database (SQL), sftp (remote files) ──
        # ``_staged``: a dedicated reader (SFTP) has fetched the files into a local folder and
        # hands that folder back, so they are read by the same engine reader as a landing.
        _reader = SOURCE_READERS.get(self.contract.source.type) if self.contract.source else None
        if _reader and not _staged:
            return getattr(self, _reader)()

        path_val = source if source is not None else (self.contract.source.path if self.contract.source else None)
        if not path_val:
            raise ValueError("No source path provided and no path found in contract.")
        _warn_engine_options_unused(self.contract.source, self.engine_name)
        path = self._resolve_source_path(path_val)

        # Resolve catalog table names (Unity Catalog, Fabric LakeDB, Synapse) to storage paths
        if self.engine_name != "spark":  # Spark handles catalogs natively
            from lakelogic.engines import catalog_resolver as _cr

            original_path = path
            # No catalog, a local table root: the table is a Delta folder (LAKELOGIC_TABLE_ROOT).
            _local = getattr(_cr, "local_table_path", lambda _p: None)(path)
            path = _local or _cr.resolve_catalog_path(path)
            if path != original_path:
                logger.info(f"Resolved catalog table: {original_path} -> {path}")

        logger.info(f"Loading source: {path} via {self.engine_name}")

        # ── Guard: validate watermark_strategy vs source type ─────────────────
        # pipeline_log  → the file time, or for a table the newest watermark read → any source
        # delta_version → reads Delta transaction log → only valid for table sources
        # Mismatches silently degrade to full reloads every run.
        _src_cfg = self.contract.source if self.contract.source else None
        _is_table = str(path).startswith("table:") or (
            _src_cfg and getattr(_src_cfg, "type", None) in ("table", "delta", "iceberg")
        )
        _wm_strategy = getattr(_src_cfg, "watermark_strategy", None) if _src_cfg else None
        _load_mode = getattr(_src_cfg, "load_mode", "full") if _src_cfg else "full"
        if not _is_table and _wm_strategy == "delta_version" and _load_mode in ("incremental",):
            raise ValueError(
                "Invalid configuration: file-based source cannot use "
                "watermark_strategy 'delta_version' (it relies on Delta transaction log "
                "versioning which doesn't exist for file sources). "
                "Valid strategies for file sources: "
                "(1) watermark_strategy: 'pipeline_log', "
                "(2) load_mode: 'cdc' with cdc_timestamp_field."
            )

        # ── Reprocessing mode: bypass incremental watermark ───────────────────
        _is_reprocess = bool(reprocess_from or reprocess_to or (resolved_reprocess_column and reprocess_values))
        if _is_reprocess:
            if resolved_reprocess_column and reprocess_values:
                logger.info(
                    f"Targeted reprocessing mode: filter on {resolved_reprocess_column} "
                    f"IN ({len(reprocess_values)} values) — incremental watermark bypassed"
                )
            else:
                logger.info(
                    f"Reprocessing mode: date range [{reprocess_from or '*'} .. "
                    f"{reprocess_to or '*'}] — incremental watermark bypassed"
                )

        # ── Date-partitioned landing: expand path into per-date globs ─────────
        partition_cfg = getattr(self.contract.source, "partition", None) if self.contract.source else None
        if partition_cfg and partition_cfg.format:
            # Auto-detect initial load: if no prior watermark exists, this is a
            # first run → skip lookback and scan ALL partitions via full glob.
            load_mode = getattr(self.contract.source, "load_mode", "full") if self.contract.source else "full"
            _is_initial_load = False
            watermark = None
            if load_mode == "incremental" and not _is_reprocess:
                watermark = self._get_last_source_watermark()
                if watermark is None:
                    _is_initial_load = True
                    # If lookback_days is explicitly set (runtime or contract),
                    # respect it even on initial load — this lets users limit
                    # the first ingest to X days instead of scanning everything.
                    _effective_lookback = lookback_days or getattr(partition_cfg, "lookback_days", None)
                    if _effective_lookback:
                        logger.info(
                            f"Initial load detected (no prior watermark) — "
                            f"using lookback_days={_effective_lookback} to limit partition scan"
                        )
                    else:
                        logger.info(
                            "Initial load detected (no prior watermark) — "
                            "scanning all partitions (set lookback_days to limit)"
                        )

            # Full mode with nothing that bounds the scan (no lookback, no start/end, no
            # reprocess range) reads every partition. It used to fall back to the last 30 days,
            # which silently dropped older history (LakeWell-Retail on Databricks, 2026-12-01:
            # 25 of ~4,800 member cards after a 2-year load).
            _full_unbounded = (
                load_mode != "incremental"
                and not _is_reprocess
                and not (lookback_days or getattr(partition_cfg, "lookback_days", None))
                and not getattr(partition_cfg, "start_date", None)
                and not getattr(partition_cfg, "end_date", None)
            )
            if _full_unbounded:
                logger.info("Full load of a partitioned source - scanning all partitions (set lookback_days to limit)")

            if _is_initial_load or _full_unbounded:
                _effective_lookback = lookback_days or getattr(partition_cfg, "lookback_days", None)
                if _effective_lookback:
                    # Use the partition scanner with the lookback constraint
                    effective_cfg = partition_cfg.model_copy(update={"lookback_days": _effective_lookback})
                    source_files = self._expand_partitioned_paths(path, effective_cfg)
                else:
                    # No lookback constraint — scan everything
                    source_files = self._matching_source_files(path + "/**/*")
                    if not source_files:
                        source_files = self._matching_source_files(path)
            else:
                # Apply runtime lookback_days override if provided
                effective_cfg = partition_cfg
                if lookback_days is not None:
                    effective_cfg = partition_cfg.model_copy(update={"lookback_days": lookback_days})

                eff_start = reprocess_from
                if not eff_start and watermark is not None:
                    from datetime import datetime, timezone

                    eff_start = datetime.fromtimestamp(watermark, tz=timezone.utc).date().isoformat()

                source_files = self._expand_partitioned_paths(
                    path,
                    effective_cfg,
                    override_start=eff_start,
                    override_end=reprocess_to,
                )

            # Guard: if partitioned expansion found zero files, return early
            # rather than letting the engine attempt to read an empty directory.
            if source_files is not None and len(source_files) == 0:
                logger.info("No source files found in partitioned path; skipping run.")
                self._write_empty_run_log("no_new_data")
                self._run_log_already_written = True
                return ValidationResult(self._empty_frame(), self._empty_frame(), self._empty_frame())
        else:
            # Force directory glob to calculate mtimes for incremental file reads
            # if a raw directory path was provided without an explicit glob.
            _is_table = str(path).startswith("table:") or (
                self.contract.source and self.contract.source.type in ("table", "delta", "iceberg")
            )
            if (
                self.contract.source
                and getattr(self.contract.source, "load_mode", "full") == "incremental"
                and not any(ch in str(path) for ch in ["*", "?", "["])
                and not _is_table
            ):
                source_files = self._matching_source_files(str(path).rstrip("/") + "/*")
                if not source_files:
                    source_files = self._matching_source_files(path)
            else:
                # For landing sources with a bare directory path (no glob),
                # auto-append /* so the file scanner discovers contents.
                _src_type = getattr(self.contract.source, "type", None) if self.contract.source else None
                _no_glob = not any(ch in str(path) for ch in ["*", "?", "["])
                _is_bare_dir = (
                    _no_glob
                    and not _is_table
                    and _src_type not in ("delta", "iceberg")
                    and not self._is_uri_path(str(path))
                    and Path(path).is_dir()
                    and not (Path(path) / "_delta_log").exists()
                    and not ((Path(path) / "metadata").exists() and (Path(path) / "data").exists())
                )
                # Cloud landing dirs (abfss/s3/gs) can't be probed with local
                # Path().is_dir(), so _is_bare_dir excludes URIs. Without a parallel
                # branch a wildcard-free cloud directory never gets glob-expanded —
                # the reader then hits a literal `<dir>/**/*.csv` object key and
                # 404s (only date-partitioned landing, which routes through
                # _expand_partitioned_paths, avoided this). Treat a wildcard-free
                # cloud path whose final segment has no file extension as a
                # directory and expand it via fsspec, which lists cloud storage fine.
                _last_seg = str(path).rstrip("/").rsplit("/", 1)[-1]
                _is_cloud_bare_dir = (
                    _no_glob
                    and not _is_table
                    and _src_type not in ("delta", "iceberg")
                    and self._is_uri_path(str(path))
                    and "." not in _last_seg
                )
                # A Databricks volume the driver cannot open fails is_dir() the same way.
                _is_volume_bare_dir = (
                    _no_glob
                    and not _is_table
                    and self.engine_name == "spark"
                    and str(path).startswith(("/Volumes/", "/dbfs/", "dbfs:/"))
                    and str(getattr(self.contract.source, "format", "")).lower() in self._DOCUMENT_SOURCE_FORMATS
                    and "." not in _last_seg
                )
                if _is_bare_dir or _is_cloud_bare_dir or _is_volume_bare_dir:
                    source_files = self._matching_source_files(str(path).rstrip("/") + "/**/*")
                    if not source_files:
                        source_files = self._matching_source_files(str(path).rstrip("/") + "/*")
                else:
                    source_files = self._matching_source_files(path)
        load_mode = getattr(self.contract.source, "load_mode", "full") if self.contract.source else "full"
        _fs_ckpt = getattr(self, "_file_stream_checkpoint", None)
        self._file_stream_pending = []
        if _fs_ckpt and not source_files and not any(ch in str(path) for ch in ["*", "?", "["]):
            # Spark's file stream looks in nested (partition) folders (recursiveFileLookup).
            source_files = self._matching_source_files(str(path).rstrip("/\\") + "/**/*")
        if _fs_ckpt and source_files and not _is_reprocess:
            # A file stream: each file once, by path (the checkpoint), not by mtime.
            _done = read_file_checkpoint(_fs_ckpt)
            source_files = [f for f in source_files if str(f.get("path")) not in _done]
            self._file_stream_pending = list(source_files)
            if not source_files:
                logger.info("No new files since the file stream checkpoint; skipping run.")
                self._write_empty_run_log("no_new_data")
                self._run_log_already_written = True
                return ValidationResult(self._empty_frame(), self._empty_frame(), self._empty_frame())
        elif _is_reprocess and load_mode == "incremental" and source_files:
            self._note_files_for_next_run(source_files, reprocess_from, reprocess_to)
        elif load_mode == "incremental" and source_files and not _is_reprocess:
            watermark = self._get_last_source_watermark()
            if watermark is not None:
                source_files = [f for f in source_files if f.get("mtime", 0) > watermark]
            self._reloaded_files = self._files_a_reprocess_loaded(source_files)
            if not source_files:
                logger.info("No new files detected for incremental load; skipping run.")
                self._write_empty_run_log("no_new_data")
                self._run_log_already_written = True
                return ValidationResult(self._empty_frame(), self._empty_frame(), self._empty_frame())

        # Files an earlier run READ but could not clean up (`post_ingestion`, remembered by
        # PipelineRunner): reading them again would load their rows twice.
        _orphans = getattr(self, "_orphaned_files", None)
        if _orphans and source_files:
            _kept = [f for f in source_files if str(f.get("path")) not in _orphans]
            if len(_kept) != len(source_files):
                logger.info(
                    f"Holding back {len(source_files) - len(_kept)} already-loaded file(s) "
                    f"whose cleanup is still pending."
                )
                source_files = _kept
                if not source_files:
                    self._write_empty_run_log("no_new_data")
                    self._run_log_already_written = True
                    return ValidationResult(self._empty_frame(), self._empty_frame(), self._empty_frame())
        self._source_files = source_files or []
        self._unreadable_files = []
        self._reader_failures = []
        # One named local file (no wildcard) is not expanded, so it was missing from the list and
        # its load had no retry key: a retried append doubled the rows. Fingerprint it too.
        self._fingerprint_files = list(self._source_files)
        if not self._fingerprint_files and path and not self._is_uri_path(str(path)):
            try:
                if Path(str(path)).is_file():
                    self._fingerprint_files = [{"path": str(path)}]
            except OSError:
                pass
        self._source_max_mtime = None
        # Cleared per source load: the file-provider branches below set it so the
        # EXTRACTION HOOK in run() does not extract a second time from rows that
        # are already the extracted output.
        self._file_extraction_applied = False
        if source_files:
            self._source_max_mtime = max(f.get("mtime", 0) for f in source_files)

        df = None
        file_paths = [f["path"] for f in source_files] if source_files else None

        # ── Compressed landing files (.gz / .zip) ────────────────────────────
        # Unpacked to a temp folder so every reader below (CSV, JSON, XML, Excel,
        # fixed-width, Avro) sees a plain file. Local paths only; removed after load.
        self._unpacked_origin: Dict[str, str] = {}
        self._fetched_copies: List[str] = []
        _orig_source_path = path
        if self.engine_name in ("polars", "duckdb"):
            _cands = file_paths or (
                [str(path)] if isinstance(path, str) and not self._is_uri_path(path) and os.path.isfile(path) else []
            )
            if (
                not _cands
                and file_paths is None
                and isinstance(path, str)
                and self._is_uri_path(path)
                and str(path).lower().endswith((".gz", ".zip"))
            ):
                _cands = [str(path)]
            if any(str(c).lower().endswith((".gz", ".zip")) for c in _cands):
                # Cloud archives are copied to a temp folder first (removed after the load).
                _cands, _fetched = self._localize_paths(_cands)
                file_paths, self._unpacked_origin = _decompress_local(
                    _cands,
                    getattr(getattr(self.contract, "source", None), "options", None),
                    getattr(getattr(self.contract, "source", None), "format", None),
                )
                self._unpacked_origin = {
                    k: (
                        _fetched.get(v.split("!", 1)[0], v.split("!", 1)[0])
                        + ("!" + v.split("!", 1)[1] if "!" in v else "")
                    )
                    for k, v in self._unpacked_origin.items()
                }
                self._fetched_copies = list(_fetched)
                _structure = _archive_structure_check(
                    file_paths,
                    self._unpacked_origin,
                    getattr(getattr(self.contract, "source", None), "format", None),
                    getattr(getattr(self.contract, "source", None), "options", None),
                )
                if _structure:
                    logger.warning(_structure)
                _folders = sorted(
                    {os.path.dirname(v.split("!", 1)[1]) or "." for v in self._unpacked_origin.values() if "!" in v}
                )
                if len(_folders) > 1:
                    logger.info(f"Archive members come from {len(_folders)} folders: {_folders}")
                # Downstream format detection looks at the path's extension: point it at
                # what is INSIDE (orders.csv.gz -> orders.csv; a zip -> its first member).
                if str(path).lower().endswith(".gz"):
                    path = str(path)[:-3]
                elif str(path).lower().endswith(".zip"):
                    path = file_paths[0]

        # Non-tabular sources (PDF, image, etc.) with zero matched files must
        # NOT fall through to pl.read_csv — Polars then throws a confusing
        # "csv: expanded paths were empty" error that masks the real cause.
        # Honour the empty-source policy explicitly so operators see "0 PDF
        # files matched" instead of a CSV reader complaint.
        _early_fmt = (
            (getattr(self.contract.source, "format", None) if getattr(self.contract, "source", None) else None) or ""
        ).lower()
        _early_ext_cfg = getattr(self.contract, "extraction", None)
        _early_ext_prov = str(getattr(_early_ext_cfg, "provider", "") or "").lower()
        # Mirror model.fields → extraction.output_schema HERE (before the engine
        # branch below), so file extractors see the per-field extraction hints on
        # EVERY read path — polars, duckdb, AND spark/UC. When authors put
        # extraction_task / extraction_examples on model.fields (the natural
        # "schema as contract" place) and leave extraction.output_schema empty, the
        # spark path previously skipped the mirror → pdfplumber returned empty rows
        # for every field → 100% silent quarantine.
        if _early_ext_cfg and _early_ext_prov in FILE_PROVIDERS and not getattr(_early_ext_cfg, "output_schema", None):
            _early_model = getattr(self.contract, "model", None)
            _early_model_fields = getattr(_early_model, "fields", None) if _early_model else None
            if _early_model_fields:
                try:
                    _early_ext_cfg.output_schema = list(_early_model_fields)
                    logger.info(
                        f"extraction.output_schema empty — mirrored {len(_early_model_fields)} "
                        f"model.fields so provider '{_early_ext_prov}' applies the extraction hints."
                    )
                except Exception as _early_mirror_exc:  # pragma: no cover - defensive
                    logger.warning(f"Could not mirror model.fields into extraction.output_schema: {_early_mirror_exc}")
        _is_non_tabular = _early_fmt in {"pdf", "image", "pptx", "docx", "html"} or _early_ext_prov in FILE_PROVIDERS
        if _is_non_tabular and not file_paths:
            _msg = f"0 {_early_fmt or 'extraction-source'} files matched glob: {path}"
            _empty_result = self._handle_empty_source(path, _msg)
            if _empty_result is not None:
                return _empty_result
            raise FileNotFoundError(_msg)

        # A MODEL reads the documents (openai / azure_openai / anthropic / google / bedrock):
        # each file becomes one row of its path + text, and run() sends the text to the model.
        # Without this a model contract on PDFs fell through to the tabular readers and failed
        # on every engine ("Failed to find the data source: pdf" on Spark, 2026-11-04).
        if _is_non_tabular and file_paths:
            from lakelogic.engines.llm import MODEL_EXTRACT_PROVIDERS

            if _early_ext_prov in MODEL_EXTRACT_PROVIDERS:
                with self.trace_step("Load Source", path=str(path)):
                    df = self._model_document_frame(file_paths, _early_fmt)
                return self._run_documents(df, path)

        with self.trace_step("Load Source", path=str(path)):
            if self.engine_name in ("polars", "duckdb"):
                import polars as pl

                if df is None:
                    source_fmt = (
                        (
                            getattr(self.contract.source, "format", None)
                            if getattr(self.contract, "source", None)
                            else None
                        )
                        or (
                            getattr(self.contract.materialization, "format", None)
                            if getattr(self.contract, "materialization", None)
                            else None
                        )
                        or (
                            getattr(self.contract.server, "format", None)
                            if getattr(self.contract, "server", None)
                            else None
                        )
                        or ""
                    ).lower()
                    # The file's own extension outranks the OUTPUT format. With no source block,
                    # `materialization.format: delta` made `run_source("orders.csv")` open the CSV
                    # as a Delta table (fresh-agent test, 2026-11-18). An explicit source.format
                    # still wins; a folder with no extension (a Delta table) still falls back.
                    _src_fmt_declared = (
                        getattr(self.contract.source, "format", None)
                        if getattr(self.contract, "source", None)
                        else None
                    )
                    _ext_fmt = _format_from_extension(str(path))
                    if not _src_fmt_declared and _ext_fmt:
                        source_fmt = _ext_fmt
                    # `jsonl` is NDJSON under its other name: every reader below keys on
                    # "ndjson", so a `format: jsonl` folder fell through to the CSV reader
                    # (Studio rehearsal, 2026-12-10).
                    if source_fmt == "jsonl":
                        source_fmt = "ndjson"

                    # Use scan_* (lazy) by default for formats that support it.
                    # This enables predicate/projection pushdown and query
                    # optimisation.  We .collect() before returning so the
                    # user always receives a regular DataFrame.
                    _scannable = source_fmt in ("parquet", "csv", "ndjson") or path.endswith(
                        (".parquet", ".csv", ".ndjson", ".jsonl")
                    )

                    if file_paths:
                        # Build storage_options for cloud paths (Polars uses
                        # its own object-store backend, not fsspec)
                        _pl_sopts = self._get_cloud_storage_options(path) if self._is_uri_path(path) else None
                        _scan_kw: dict = {}
                        if _pl_sopts:
                            _scan_kw["storage_options"] = _pl_sopts

                        # ── File-based extraction (PDFs, images) ─────────────
                        # If the contract has an `extraction:` block with a file
                        # provider (pdfplumber / easyocr), route each matched
                        # file through extract_file() instead of any tabular
                        # reader. Returns one or more dict rows per file.
                        _ext_cfg = getattr(self.contract, "extraction", None)
                        _ext_prov = str(getattr(_ext_cfg, "provider", "") or "").lower()
                        # If the contract author put extraction_task /
                        # extraction_examples on model.fields (the natural
                        # "schema as contract" place) rather than under
                        # extraction.output_schema, mirror them so the engine
                        # sees the metadata mapping. Without this, every
                        # extracted PDF row is empty {} → 100% quarantine.
                        if _ext_cfg and _ext_prov in FILE_PROVIDERS:
                            if not getattr(_ext_cfg, "output_schema", None):
                                _model = getattr(self.contract, "model", None)
                                _model_fields = getattr(_model, "fields", None) if _model else None
                                if _model_fields:
                                    try:
                                        _ext_cfg.output_schema = list(_model_fields)
                                        logger.info(
                                            f"extraction.output_schema empty — mirrored {len(_model_fields)} "
                                            f"field(s) from model.fields so {_ext_prov} sees the metadata mapping."
                                        )
                                    except Exception as _mirror_exc:
                                        logger.warning(
                                            "Could not mirror model.fields into "
                                            f"extraction.output_schema: {_mirror_exc}"
                                        )
                            _all_rows = self._read_document_files(None, file_paths, _ext_cfg)
                            df = pl.DataFrame(_all_rows, infer_schema_length=None) if _all_rows else pl.DataFrame()
                            self._file_extraction_applied = True
                        elif _scannable:
                            # Lazy: scan each file and concat lazily.
                            # Use diagonal_relaxed so type-inference differences
                            # across CSV files (e.g. Int64 vs Float64) are
                            # coerced to a common supertype automatically.
                            _concat_how = "diagonal_relaxed"
                            # On Windows, Polars' internal path resolver can
                            # mangle drive-letter paths (C:) even with
                            # glob=False.  For local file paths (non-URI),
                            # use eager read to bypass path handling entirely.
                            _is_local = not self._is_uri_path(path)
                            _scan_kw["glob"] = False
                            # Tag each file with its source path so
                            # _lakelogic_source shows actual filenames
                            # rather than just the parent directory.
                            _tag_source = len(file_paths) > 1
                            # A declared `key=value` folder becomes a real column. Reading
                            # per file is what makes it per ROW correct — one read across a
                            # multi-country glob cannot say which rows came from which folder.
                            self._path_key_fields = self._declared_path_keys(file_paths)
                            _tag_source = _tag_source or bool(self._path_key_fields or self._reloaded_files)

                            def _file_cols(_p: str) -> list:
                                """The literal columns carried by THIS file's own path."""
                                cols = [pl.lit(_p).alias("_source_file")]
                                _vals = self._path_key_values(_p)
                                cols += [pl.lit(_vals[k]).alias(k) for k in self._path_key_fields if k in _vals]
                                return cols

                            _read_opts = {"storage_options": _pl_sopts} if _pl_sopts else {}
                            if source_fmt == "parquet" or path.endswith(".parquet"):
                                if _tag_source:
                                    df = pl.concat(  # pragma: no cover
                                        [
                                            pl.read_parquet(p, **_read_opts).with_columns(_file_cols(p))
                                            for p in file_paths
                                        ],
                                        how=_concat_how,
                                    )
                                else:
                                    lf = pl.scan_parquet(file_paths[0], **_scan_kw)
                                    df = lf.collect()
                            elif source_fmt == "ndjson" or path.endswith((".ndjson", ".jsonl")):
                                if _tag_source:
                                    df = pl.concat(  # pragma: no cover
                                        [
                                            pl.read_ndjson(p, infer_schema_length=None, **_read_opts).with_columns(
                                                _file_cols(p)
                                            )
                                            for p in file_paths
                                        ],
                                        how=_concat_how,
                                    )
                                else:
                                    _ndjson_kw = _scan_kw.copy()
                                    _ndjson_kw.pop("glob", None)
                                    lf = pl.scan_ndjson(file_paths[0], infer_schema_length=None, **_ndjson_kw)
                                    df = lf.collect()
                            else:  # CSV
                                # Raw landing CSV is the bronze (raw) layer: read
                                # every column as a string so malformed values
                                # (e.g. "n/a" in an otherwise-numeric column) pass
                                # through intact and are quarantined at the typed
                                # cast downstream, instead of aborting the whole
                                # ingest with a Polars parse error. infer_schema_length=0
                                # makes Polars default all columns to Utf8.
                                _csv_read_opts = {
                                    **_read_opts,
                                    "infer_schema_length": 0,
                                    **_csv_read_kwargs(
                                        getattr(getattr(self.contract, "source", None), "options", None)
                                    ),
                                }
                                _csv_scan_kw = {
                                    **_scan_kw,
                                    "infer_schema_length": 0,
                                    **_csv_read_kwargs(
                                        getattr(getattr(self.contract, "source", None), "options", None), lazy=True
                                    ),
                                }
                                if _is_local:
                                    # Eager read — bypasses Polars' internal
                                    # path canonicalisation which breaks on
                                    # Windows drive-letter paths.
                                    if _tag_source:
                                        df = pl.concat(  # pragma: no cover
                                            [
                                                pl.read_csv(
                                                    p,
                                                    infer_schema_length=0,
                                                    **_csv_read_kwargs(
                                                        getattr(getattr(self.contract, "source", None), "options", None)
                                                    ),
                                                ).with_columns(_file_cols(p))
                                                for p in file_paths
                                            ],
                                            how=_concat_how,
                                        )
                                    else:
                                        df = pl.read_csv(
                                            file_paths[0],
                                            infer_schema_length=0,
                                            **_csv_read_kwargs(
                                                getattr(getattr(self.contract, "source", None), "options", None)
                                            ),
                                        )
                                else:
                                    if _tag_source:
                                        df = pl.concat(  # pragma: no cover
                                            [
                                                pl.read_csv(p, **_csv_read_opts).with_columns(_file_cols(p))
                                                for p in file_paths
                                            ],
                                            how=_concat_how,
                                        )
                                    else:
                                        lf = pl.scan_csv(file_paths[0], **_csv_scan_kw)
                                        df = lf.collect()
                        else:
                            # Eager fallback — JSON, XML, Excel (no scan_* support)
                            import json as _json

                            def _parse_json_text(text: str) -> Any:
                                """One JSON value, or one per line — whichever the file holds.

                                THE CONTRACT DECIDES WHEN IT SAYS SO. `source.options.multiline`
                                is the same field the Spark reader consumes, so a contract that
                                declares its shape gets the SAME answer from both engines. That
                                is the whole point: Spark hardcoded `multiLine=true`, polars
                                auto-detected, and one landing zone was therefore read as 200
                                rows locally and 10 rows on Fabric — from the same contract, with
                                the local dry-run passing.

                                Auto-detection stays the default, because it is strictly better
                                than a guess: absent a declaration, try the whole file and fall
                                back to line-by-line.
                                """
                                _o = getattr(getattr(self.contract, "source", None), "options", {}) or {}
                                _declared = _o.get("multiline")
                                if _declared is False:
                                    return [_json.loads(line) for line in text.strip().splitlines() if line.strip()]
                                try:
                                    return _json.loads(text)
                                except _json.JSONDecodeError:
                                    if _declared is True:
                                        # The contract SAID one value per file and the file is
                                        # not that. Coping silently would hide a contract that
                                        # no longer describes its data — the failure this whole
                                        # field exists to make visible.
                                        raise
                                    # NDJSON: one JSON object per line
                                    return [_json.loads(line) for line in text.strip().splitlines() if line.strip()]

                            def _read_json_flat(filepath: str) -> "pl.DataFrame":
                                """Read a .json file and cast any nested Struct/List columns
                                to JSON strings so they match a flat contract schema.
                                Supports cloud URIs (abfss://, s3://, gs://) via fsspec."""
                                import polars as pl

                                if self._is_uri_path(filepath):
                                    import fsspec

                                    _sopts = self._get_cloud_storage_options(filepath)
                                    with fsspec.open(filepath, "r", **_sopts) as f:
                                        text = f.read()
                                else:
                                    # The SAME parser as the cloud branch. This branch used to
                                    # call `json.loads` bare, with no line-by-line fallback, so a
                                    # LOCAL JSON Lines file raised while the identical file in
                                    # cloud storage read fine.
                                    text = Path(filepath).read_text(encoding="utf-8")
                                raw = _parse_json_text(text)
                                rows = [raw] if isinstance(raw, dict) else (raw if isinstance(raw, list) else [])
                                # Normalise nested objects to JSON strings
                                flat = [
                                    {
                                        k: (_json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list)) else v)
                                        for k, v in row.items()
                                    }
                                    for row in rows
                                ]
                                # Every row decides the types: from the first 100, a column that first had a
                                # value later failed the load, or was dropped without a word (2026-12-27).
                                return pl.DataFrame(flat, infer_schema_length=None)

                            if len(file_paths) == 1:
                                fp = file_paths[0]
                                if (
                                    fp.endswith(".avro")
                                    or str(getattr(getattr(self.contract, "source", None), "format", "") or "").lower()
                                    == "avro"
                                ):
                                    df = _read_avro_records(fp)
                                elif (
                                    str(getattr(getattr(self.contract, "source", None), "format", "") or "").lower()
                                    == "fixed_width"
                                ):
                                    df = self._read_fixed_width_source(fp)
                                elif fp.endswith(".xml"):
                                    df = _read_xml_records(
                                        fp, getattr(getattr(self.contract, "source", None), "options", None)
                                    )
                                elif fp.endswith((".xlsx", ".xls")):
                                    df = _read_excel_polars(
                                        fp, getattr(getattr(self.contract, "source", None), "options", None)
                                    )
                                elif fp.endswith((".json", ".jsonl", ".ndjson")):
                                    df = _read_json_flat(fp)
                                else:
                                    # raw landing CSV → read all-string (see note above)
                                    df = pl.read_csv(
                                        fp,
                                        infer_schema_length=0,
                                        **_csv_read_kwargs(
                                            getattr(getattr(self.contract, "source", None), "options", None)
                                        ),
                                    )
                            else:
                                frames = []
                                for fp in file_paths:
                                    if (
                                        fp.endswith(".avro")
                                        or str(
                                            getattr(getattr(self.contract, "source", None), "format", "") or ""
                                        ).lower()
                                        == "avro"
                                    ):
                                        frames.append(_read_avro_records(fp))
                                    elif (
                                        str(getattr(getattr(self.contract, "source", None), "format", "") or "").lower()
                                        == "fixed_width"
                                    ):
                                        frames.append(self._read_fixed_width_source(fp))
                                    elif fp.endswith(".xml"):
                                        frames.append(
                                            _read_xml_records(
                                                fp, getattr(getattr(self.contract, "source", None), "options", None)
                                            )
                                        )
                                    elif fp.endswith((".xlsx", ".xls")):
                                        frames.append(
                                            _read_excel_polars(
                                                fp, getattr(getattr(self.contract, "source", None), "options", None)
                                            )
                                        )
                                    elif fp.endswith((".json", ".jsonl", ".ndjson")):
                                        frames.append(_read_json_flat(fp))
                                    else:
                                        frames.append(
                                            pl.read_csv(
                                                fp,
                                                infer_schema_length=0,
                                                **_csv_read_kwargs(
                                                    getattr(getattr(self.contract, "source", None), "options", None)
                                                ),
                                            )
                                        )
                                if self._reloaded_files:
                                    frames = [
                                        f.with_columns(pl.lit(p).alias("_source_file"))
                                        for f, p in zip(frames, file_paths)
                                    ]
                                df = pl.concat(frames, how="diagonal_relaxed")  # coerce type conflicts across files

                    else:
                        # No glob expansion — single path or table directory
                        # ── Delta table directory ──────────────────────────
                        _is_delta_dir = False
                        source_fmt = (
                            (
                                getattr(self.contract.source, "format", None)
                                if getattr(self.contract, "source", None)
                                else None
                            )
                            or (
                                getattr(self.contract.materialization, "format", None)
                                if getattr(self.contract, "materialization", None)
                                else None
                            )
                            or (
                                getattr(self.contract.server, "format", None)
                                if getattr(self.contract, "server", None)
                                else None
                            )
                            or ""
                        ).lower()
                        # The file's extension outranks the output format (same rule as above).
                        if not _src_fmt_declared and _ext_fmt:
                            source_fmt = _ext_fmt
                        if source_fmt == "jsonl":  # NDJSON by its other name (see above)
                            source_fmt = "ndjson"

                        if not self._is_uri_path(path):
                            p_obj = Path(path)
                            _is_delta_dir = p_obj.is_dir() and (p_obj / "_delta_log").exists()

                        # Explicit check for delta format or table prefix
                        if not _is_delta_dir:
                            if path.startswith("table:") or source_fmt == "delta":
                                _is_delta_dir = True
                            elif getattr(getattr(self.contract, "source", None), "type", None) == "table":
                                _is_delta_dir = True

                        if _is_delta_dir or source_fmt.lower() == "delta":
                            _src_cfg = getattr(self.contract, "source", None)

                            # Use DeltaTable → Arrow → Polars to avoid
                            # deltalake/polars Schema iteration bug and
                            # pass cloud storage_options for ADLS auth.
                            from deltalake import DeltaTable as _DT

                            _dt_opts = self._get_cloud_storage_options(path) if self._is_uri_path(path) else None
                            _dt_src = _DT(path, storage_options=_dt_opts)
                            df = pl.from_arrow(_dt_src.to_pyarrow_table())

                            # Only the new rows, before flatten/rename. A reprocess re-reads rows
                            # already loaded, so the watermark must not drop them.
                            if (
                                getattr(_src_cfg, "load_mode", None) in ("incremental", "cdc")
                                and not _is_reprocess
                                and not os.environ.get("LAKELOGIC_SKIP_INCREMENTAL_CHECK")
                            ):
                                df = self._new_rows_polars(df, _src_cfg)

                            # How far the source was read, for the run log
                            if self._source_max_mtime is None and not df.is_empty():
                                _wm_col = self._watermark_columns(_src_cfg)[0]
                                if _wm_col in df.columns:
                                    try:
                                        from lakelogic.core.incremental import as_log_number

                                        self._source_max_mtime = as_log_number(df[_wm_col].max())
                                    except Exception as _cap_err:  # noqa: BLE001 - text that is no time
                                        logger.debug(f"Watermark capture failed: {_cap_err}")

                        elif _is_iceberg_table_dir(
                            path, getattr(getattr(self.contract, "source", None), "type", None), source_fmt
                        ):
                            df = _read_iceberg_table_dir(path)

                        elif _scannable:
                            fmt = (
                                self.contract.source.format.lower()
                                if getattr(self.contract.source, "format", None)
                                else ""
                            )
                            # Polars needs explicit glob if it's a directory
                            _supported_globs = ["csv", "parquet", "json", "jsonl", "ndjson"]
                            # A FILE is never a directory: `orders.tsv` / `export.txt` declared
                            # `format: csv` used to become `orders.tsv/**/*.csv` and load nothing
                            # ("Could not load data", found 2026-10-07).
                            _is_local_file = not self._is_uri_path(path) and os.path.isfile(path)
                            if (
                                fmt in _supported_globs
                                and not any(chr in path for chr in ["*", "?", "["])
                                and not path.endswith(f".{fmt}")
                                and not _is_local_file
                            ):
                                path = f"{path.rstrip('/')}/**/*.{fmt}"

                            # On Windows, Polars' internal glob misinterprets
                            # drive-letter colons (C:) as URI schemes, producing
                            # malformed paths like "*.csv://C:/.../data.csv".
                            # Pre-expand globs via Python's glob module and pass
                            # resolved file paths instead.
                            _needs_pre_glob = not self._is_uri_path(path) and any(ch in path for ch in ["*", "?", "["])
                            if _needs_pre_glob:
                                from glob import glob as _glob

                                _resolved = sorted(_glob(path, recursive=True))
                                _resolved = [f for f in _resolved if Path(f).is_file()]
                                if _resolved:
                                    if path.endswith(".parquet") or fmt == "parquet":
                                        lf = pl.scan_parquet(_resolved if len(_resolved) > 1 else _resolved[0])
                                        df = lf.collect()
                                    elif path.endswith((".ndjson", ".jsonl")):
                                        lf = pl.concat(
                                            [pl.scan_ndjson(p, infer_schema_length=None) for p in _resolved],
                                            how="diagonal_relaxed",
                                        )
                                        df = lf.collect()
                                    else:
                                        # CSV — use eager read for local paths
                                        # to bypass Polars' path canonicalisation
                                        # that breaks on Windows drive letters.
                                        if not self._is_uri_path(path):
                                            df = pl.concat(
                                                [
                                                    pl.read_csv(
                                                        p,
                                                        infer_schema_length=0,
                                                        **_csv_read_kwargs(
                                                            getattr(
                                                                getattr(self.contract, "source", None), "options", None
                                                            )
                                                        ),
                                                    )
                                                    for p in _resolved
                                                ],
                                                how="diagonal_relaxed",
                                            )
                                        else:
                                            lf = pl.concat(
                                                [
                                                    pl.scan_csv(
                                                        p,
                                                        glob=False,
                                                        infer_schema_length=0,
                                                        **_csv_read_kwargs(
                                                            getattr(
                                                                getattr(self.contract, "source", None), "options", None
                                                            ),
                                                            lazy=True,
                                                        ),
                                                    )
                                                    for p in _resolved
                                                ],
                                                how="diagonal_relaxed",
                                            )
                                            df = lf.collect()
                                else:
                                    # Glob resolved to zero files. By default this
                                    # is a benign no_new_data for incremental/cdc
                                    # contracts (scheduled hourly pipelines on
                                    # low-volume feeds will hit this often); set
                                    # source.empty_behavior: fail to override.
                                    _empty_result = self._handle_empty_source(path, "Glob pattern matched 0 files")
                                    if _empty_result is not None:
                                        return _empty_result
                                    # Fall through to the df-is-None ValueError
                                    # below — operator opted into hard-fail.
                            else:
                                try:
                                    if path.endswith(".parquet") or fmt == "parquet":
                                        lf = pl.scan_parquet(path)
                                        df = lf.collect()
                                    elif path.endswith((".ndjson", ".jsonl")):
                                        lf = pl.scan_ndjson(path, infer_schema_length=None)
                                        df = lf.collect()
                                    else:
                                        if not self._is_uri_path(path):
                                            df = pl.read_csv(
                                                path,
                                                infer_schema_length=0,
                                                **_csv_read_kwargs(
                                                    getattr(getattr(self.contract, "source", None), "options", None)
                                                ),
                                            )
                                        else:
                                            lf = pl.scan_csv(
                                                path,
                                                glob=False,
                                                infer_schema_length=0,
                                                **_csv_read_kwargs(
                                                    getattr(getattr(self.contract, "source", None), "options", None),
                                                    lazy=True,
                                                ),
                                            )
                                            df = lf.collect()
                                except Exception as e:
                                    if (
                                        "404 Not Found" in str(e)
                                        or "not found" in str(e).lower()
                                        or "no matching files" in str(e).lower()
                                    ):
                                        # Path not reachable / zero matches.
                                        # Same policy as the glob-empty branch
                                        # above: skip by default, fail on opt-in.
                                        _empty_result = self._handle_empty_source(
                                            path, "Source path not found or matched 0 files (Polars/DuckDB)"
                                        )
                                        if _empty_result is not None:
                                            return _empty_result
                                        raise e
                                    else:
                                        raise e
                        else:
                            import json as _json

                            if path.endswith(".json"):
                                if self._is_uri_path(path):
                                    # Cloud URI — read via fsspec (pl.read_json doesn't support cloud URIs)
                                    import fsspec

                                    _sopts = self._get_cloud_storage_options(path)
                                    with fsspec.open(path, "r", **_sopts) as f:
                                        text = f.read()
                                    try:
                                        raw = _json.loads(text)
                                    except _json.JSONDecodeError:
                                        # NDJSON: one JSON object per line
                                        raw = [_json.loads(line) for line in text.strip().splitlines() if line.strip()]
                                    rows = [raw] if isinstance(raw, dict) else (raw if isinstance(raw, list) else [])
                                    flat = [
                                        {
                                            k: (
                                                _json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list)) else v
                                            )
                                            for k, v in r.items()
                                        }
                                        for r in rows
                                    ]
                                    df = pl.DataFrame(flat, infer_schema_length=None)
                                else:
                                    raw = _json.loads(Path(path).read_text(encoding="utf-8"))
                                    rows = [raw] if isinstance(raw, dict) else (raw if isinstance(raw, list) else [])
                                    flat = [
                                        {
                                            k: (
                                                _json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list)) else v
                                            )
                                            for k, v in r.items()
                                        }
                                        for r in rows
                                    ]
                                    df = pl.DataFrame(flat, infer_schema_length=None)
                            elif (
                                path.endswith(".avro")
                                or str(getattr(getattr(self.contract, "source", None), "format", "") or "").lower()
                                == "avro"
                            ):
                                df = _read_avro_records(path)
                            elif (
                                str(getattr(getattr(self.contract, "source", None), "format", "") or "").lower()
                                == "fixed_width"
                            ):
                                df = self._read_fixed_width_source(path)
                            elif path.endswith(".xml"):
                                df = _read_xml_records(
                                    path, getattr(getattr(self.contract, "source", None), "options", None)
                                )
                            elif path.endswith((".xlsx", ".xls")):
                                df = _read_excel_polars(
                                    path, getattr(getattr(self.contract, "source", None), "options", None)
                                )
                            else:
                                # Raw landing CSV → all Utf8 (infer_schema_length=0),
                                # consistent with the primary CSV path above: malformed
                                # values pass through and are quarantined at the typed
                                # cast downstream instead of aborting the read.
                                df = pl.read_csv(
                                    path,
                                    infer_schema_length=0,
                                    **_csv_read_kwargs(
                                        getattr(getattr(self.contract, "source", None), "options", None)
                                    ),
                                )

            elif self.engine_name == "spark":  # pragma: no cover
                from pyspark.sql import SparkSession

                spark = SparkSession.builder.getOrCreate()
                # ── Format detection ──────────────────────────────────────────
                # Check source.format first, then materialization.format,
                # then server.format; fall back to file extension or parquet.
                fmt = (
                    (getattr(self.contract.source, "format", None) if getattr(self.contract, "source", None) else None)
                    or (
                        getattr(self.contract.materialization, "format", None)
                        if getattr(self.contract, "materialization", None)
                        else None
                    )
                    or (
                        getattr(self.contract.server, "format", None)
                        if getattr(self.contract, "server", None)
                        else None
                    )
                    or (
                        "json"
                        if path.endswith(".json")
                        else "csv"
                        if path.endswith(".csv")
                        else "excel"
                        if path.endswith((".xlsx", ".xls"))
                        else "parquet"
                    )
                ).lower()

                # Pre-calculate source overrides for incremental loads
                _src_overrides = {}
                _src_cfg = getattr(self.contract, "source", None)
                if (
                    _src_cfg
                    and getattr(_src_cfg, "load_mode", None) in ("incremental", "cdc")
                    and not os.environ.get("LAKELOGIC_SKIP_INCREMENTAL_CHECK")
                ):
                    _wm_strategy = getattr(_src_cfg, "watermark_strategy", None)
                    _info = getattr(self.contract, "info", None)
                    _meta = getattr(self.contract, "metadata", None) or {}
                    _load_mode = getattr(_src_cfg, "load_mode", None)

                    # CDC table sources should default to pipeline_log, not max_target.
                    # max_target queries the SILVER table's timestamps which differ from
                    # the BRONZE timestamps we need to compare against.
                    # pipeline_log uses max_source_mtime from _run_logs — the correct
                    # upstream boundary.
                    if _load_mode == "cdc" and _wm_strategy is None:
                        _wm_strategy = "pipeline_log"
                        _src_overrides["watermark_strategy"] = "pipeline_log"

                    # Resolve dataset identically to how report logging resolves it
                    _dataset = None
                    if _mat := getattr(self.contract, "materialization", None):
                        _tp = getattr(_mat, "target_path", "") or getattr(_mat, "path", "") or ""
                        if str(_tp).startswith("table:"):
                            _tbl_full = str(_tp)[len("table:") :]
                            _dataset = _tbl_full.split(".")[-1] if "." in _tbl_full else _tbl_full

                    if not _dataset:
                        _dataset = (
                            _meta.get("dataset")
                            or getattr(self.contract, "dataset", None)
                            or (getattr(_info, "title", None) if _info else None)
                        )

                    _data_layer = _meta.get("data_layer") or (getattr(_info, "target_layer", None) if _info else None)
                    _domain = _meta.get("domain") or (getattr(_info, "domain", None) if _info else None)
                    _system = _meta.get("system") or (getattr(_info, "system", None) if _info else None)
                    _log_table = _meta.get("run_log_table")

                    if _dataset:
                        _src_overrides["dataset"] = _dataset
                    if _data_layer:
                        _src_overrides["data_layer"] = _data_layer
                    if _domain:
                        _src_overrides["domain"] = _domain
                    if _system:
                        _src_overrides["system"] = _system
                    if _log_table:
                        _src_overrides["pipeline_log_table"] = _log_table

                    # The target may keep the watermark under its upstream name (lineage.preserve_upstream).
                    _src_overrides["target_watermark_field"] = self._watermark_columns(_src_cfg)[1]

                    if _wm_strategy in (None, "max_target", "delta_version"):
                        if getattr(_src_cfg, "target_path", None) is None:
                            _mat = getattr(self.contract, "materialization", None)
                            _target = getattr(_mat, "target", None) if _mat else None
                            # The table this contract writes, when it names one: a medallion layout
                            # puts bronze and silver in DIFFERENT schemas, so a target guessed
                            # "beside the source" (bronze schema + silver table name) does not
                            # exist, max_target fell back to its 90-day window and every Spark
                            # silver re-read all of bronze (LakeConform, 2026-12-10).
                            _tp_mat = str(getattr(_mat, "target_path", "") or "") if _mat else ""
                            if not _target and _tp_mat.startswith("table:"):
                                _target = _tp_mat
                            if not _target and _wm_strategy != "delta_version" and ("/" in _tp_mat or "\\" in _tp_mat):
                                _src_overrides["target_path"] = _tp_mat  # a Delta folder, read as one
                            if not _target and "target_path" not in _src_overrides:
                                _tbl = getattr(_info, "table_name", None) if _info else None
                                if _tbl:
                                    _src_path = getattr(_src_cfg, "path", "") or ""
                                    # The target sits beside the source: same catalog AND schema.
                                    # `split(".")[0]` kept only the catalog, so
                                    # `table:cat.marketplace.bronze_x` gave `cat.silver_x` - a table
                                    # that does not exist - and max_target silently fell back to a
                                    # 90-day window: every "incremental" silver re-read all of bronze.
                                    _catalog = _src_path.rsplit(".", 1)[0] if "." in _src_path else ""
                                    _target = f"{_catalog}.{_tbl}" if _catalog else _tbl
                            if _target:
                                _src_overrides["target_path"] = (
                                    _target if _target.startswith("table:") else f"table:{_target}"
                                )

                if df is None:
                    if path.startswith("table:"):
                        df = spark.table(path[6:])

                        # ── Incremental watermark for Spark table sources ─────
                        if _src_overrides or getattr(_src_cfg, "load_mode", None) in ("incremental", "cdc"):
                            from lakelogic.core.incremental import IncrementalBoundary

                            try:
                                if _src_overrides:
                                    boundary = IncrementalBoundary.from_source_config(_src_cfg, **_src_overrides)
                                else:
                                    boundary = IncrementalBoundary.from_source_config(_src_cfg)

                                if _is_reprocess:
                                    # The window is read from ALL of the source: the "only new
                                    # rows" filter here made a reprocess re-read nothing it had
                                    # already loaded, and record it as done (Fabric, 2026-12-24).
                                    df = self._mark_unread_rows(df, boundary, _src_cfg, reprocess_from, reprocess_to)
                                    if df is None:
                                        raise _WaitOneRun
                                elif boundary.strategy == "delta_version":
                                    fv = boundary.metadata.get("from_version")
                                    tv = boundary.metadata.get("to_version")
                                    skip = boundary.metadata.get("skip_sync", False)

                                    # Store metadata so materialization can write back the version
                                    self._incremental_metadata = boundary.metadata
                                    table_name = path[6:] if path.startswith("table:") else path

                                    if skip:
                                        logger.info(
                                            f"Incremental load (Delta Versions): "
                                            f"Source version is unchanged ({tv}). Skipping read."
                                        )
                                        df = spark.table(table_name).filter("1 = 0")
                                    else:
                                        logger.info(f"Incremental load (Delta Versions): {fv} -> {tv}")
                                        # Reload with version options
                                        df = (
                                            spark.read.format("delta")
                                            .option("readChangeFeed", "true")
                                            .option("startingVersion", fv)
                                            .option("endingVersion", tv)
                                            .table(table_name)
                                        )
                                else:
                                    df = self._new_rows_spark(df, boundary, _src_cfg)

                                if not _is_reprocess:
                                    self._incremental_metadata = dict(boundary.metadata)
                                    self._incremental_metadata["strategy"] = boundary.strategy

                                if boundary.strategy == "delta_version" and not _is_reprocess:
                                    _tv = boundary.metadata.get("to_version")
                                    if _tv is not None:
                                        self._incremental_metadata["max_watermark_value"] = str(_tv)

                                # ── Capture max source timestamp for table sources ──
                                # For file sources, _source_max_mtime is set from file
                                # mtimes. For table sources we derive it from the
                                # upstream _lakelogic_processed_at so the run_log entry
                                # reflects the latest consumed source record.
                                if self._source_max_mtime is None and _is_reprocess:
                                    try:
                                        from pyspark.sql import functions as F

                                        _ts_col = "_lakelogic_processed_at"
                                        if _ts_col in df.columns:
                                            _max_ts = df.select(
                                                F.max(F.unix_timestamp(F.col(_ts_col))).alias("mx")
                                            ).collect()[0]["mx"]
                                            if _max_ts is not None:
                                                self._source_max_mtime = float(_max_ts)
                                                logger.debug(
                                                    f"Captured table source max mtime: {self._source_max_mtime}"
                                                )
                                    except Exception as _mtime_err:
                                        logger.debug(f"Failed to capture table source mtime: {_mtime_err}")

                            except _WaitOneRun:
                                self._hold_reprocess_request = True
                            except Exception as _wm_err:
                                # WARNING, not debug: a silent fallback to a FULL read made every
                                # append-strategy gold fact re-append all of silver each run
                                # (9,556 rows for 2,558 trips on Databricks, 2026-09-30).
                                logger.warning(
                                    f"Incremental boundary resolution failed for "
                                    f"{getattr(getattr(self.contract, 'info', None), 'title', '?')} "
                                    f"(falling back to a FULL read): {type(_wm_err).__name__}: {_wm_err}"
                                )
                            if self._hold_reprocess_request:
                                return self.run_source(source, lookback_days=lookback_days, _staged=_staged)

                    else:
                        # File path or explicit format
                        _src_cfg = getattr(self.contract, "source", None)
                        if (
                            _src_cfg
                            and getattr(_src_cfg, "load_mode", None) in ("incremental", "cdc")
                            and fmt == "delta"
                            and not _is_reprocess  # its window is read from the whole table, not the change feed
                        ):
                            from lakelogic.core.incremental import IncrementalBoundary

                            try:
                                if _src_overrides:
                                    boundary = IncrementalBoundary.from_source_config(_src_cfg, **_src_overrides)
                                else:
                                    boundary = IncrementalBoundary.from_source_config(_src_cfg)
                                if boundary.strategy == "delta_version":
                                    fv = boundary.metadata.get("from_version")
                                    tv = boundary.metadata.get("to_version")
                                    skip = boundary.metadata.get("skip_sync", False)

                                    if skip:
                                        logger.info(
                                            f"Incremental load (Delta Versions): "
                                            f"Source version is unchanged ({tv}). Skipping read."
                                        )
                                        df = spark.read.format("delta").load(path).filter("1 = 0")
                                    else:
                                        logger.info(f"Incremental load (Delta Versions): {fv} -> {tv}")
                                        df = (
                                            spark.read.format("delta")
                                            .option("readChangeFeed", "true")
                                            .option("startingVersion", fv)
                                            .option("endingVersion", tv)
                                            .load(path)
                                        )

                                    self._incremental_metadata = dict(boundary.metadata)
                                    self._incremental_metadata["strategy"] = boundary.strategy
                                    if tv is not None:
                                        self._incremental_metadata["max_watermark_value"] = str(tv)
                                    # If using CDF, we don't need a normal load
                                    return self.run(df, source_path=path, reset_trace=False)
                                # A Delta FOLDER was read in full on every run, so an append doubled.
                                # Same rule as a table source.
                                _folder = self._new_rows_spark(
                                    spark.read.format("delta").load(path), boundary, _src_cfg
                                )
                            except Exception as _cdf_err:
                                _folder = None
                                logger.warning(
                                    f"Incremental boundary resolution failed for {path} (falling back to a "
                                    f"FULL read): {type(_cdf_err).__name__}: {_cdf_err}"
                                )
                            if _folder is not None:
                                self._incremental_metadata = {**boundary.metadata, "strategy": boundary.strategy}
                                return self.run(_folder, source_path=path, reset_trace=False)

                        # ── File-based extraction (PDFs, images) ─────────────
                        # Mirrors the polars branch above: if the contract has an
                        # `extraction:` block with a file provider (pdfplumber /
                        # easyocr), route each matched file through extract_file()
                        # and build a Spark DataFrame from the resulting rows.
                        _ext_cfg = getattr(self.contract, "extraction", None)
                        _ext_prov = str(getattr(_ext_cfg, "provider", "") or "").lower()
                        if _ext_cfg and _ext_prov in FILE_PROVIDERS and file_paths:
                            _all_rows = self._read_document_files(spark, file_paths, _ext_cfg)
                            self._file_extraction_applied = True
                            if _all_rows:
                                # Build an EXPLICIT schema. Bare
                                # spark.createDataFrame(rows) infers types from
                                # the data, which fails with CANNOT_DETERMINE_TYPE
                                # on Spark Connect / serverless when any column is
                                # all-null — e.g. `file_path` (populated later) or
                                # an optional metadata field whose regex matched no
                                # PDF. That silently 0-rows the whole contract.
                                # All-null columns default to StringType.
                                _schema, _keys = self._spark_schema_for_extracted_rows(_all_rows)
                                _tuples = [tuple(r.get(k) for k in _keys) for r in _all_rows]
                                df = spark.createDataFrame(_tuples, _schema)
                            else:
                                df = spark.createDataFrame([], schema="value string").limit(0)
                            # Skip the regular tabular reader path below
                            return self._run_documents(df, path)

                        # Formats and settings Spark has no reader for are read with the
                        # shared readers (driver side) so every engine gives one answer.
                        df = self._spark_read_file_source(spark, fmt, file_paths, path)
                        if df is None:
                            # Spark has no "jsonl" / "ndjson" reader: one value per line is its
                            # "json" reader with multiLine off. Naming the format the contract
                            # standard names failed with DATA_SOURCE_NOT_FOUND.
                            _json_lines = str(fmt).lower() in ("jsonl", "ndjson")
                            if _json_lines:
                                fmt = "json"
                            reader = spark.read.format(fmt)
                            reader = _apply_spark_engine_options(reader, self.contract.source)
                            if fmt == "csv":
                                _csv_o = getattr(self.contract.source, "options", None) or {}
                                reader = reader.option(
                                    "header", "false" if _csv_o.get("has_header") is False else "true"
                                )
                                for _k, _v in _spark_csv_options(_csv_o).items():
                                    reader = reader.option(_k, _v)
                            elif fmt == "json":
                                # WHETHER A JSON FILE HOLDS ONE VALUE OR ONE PER LINE IS A
                                # PROPERTY OF THE DATA, so the contract decides it.
                                #
                                # This was hardcoded to `true`, which tells Spark to parse each
                                # FILE as a single JSON value. Against JSON Lines — the ordinary
                                # landing-zone shape, and Spark's own default — that reads the
                                # first object and silently discards the rest. Live: a landing
                                # zone holding 200 rows across ten `batch_NN_*.json` files was
                                # ingested as TEN rows. No error, no warning; bronze reported
                                # success, and 190 rows were simply gone.
                                #
                                # An estate that lands JSON Lines can say so outright:
                                #   source:
                                #     options:
                                #       multiline: false
                                #
                                # ABSENT A DECLARATION, SNIFF — the same answer the polars reader
                                # has always given. Polars tries the whole file and falls back to
                                # line-by-line, so it read the landing zone correctly while Spark
                                # truncated it. One contract, two engines, two answers, and the
                                # local dry run (polars) passed: conformance case OLC-S-003
                                # reproduces exactly that in fourteen seconds.
                                #
                                # The sniff is one character of one file. A JSON array starts `[`;
                                # anything else is one value per line.
                                _json_opts = getattr(self.contract.source, "options", {}) or {}
                                _multiline = _json_opts.get("multiline")
                                if _json_lines:
                                    _multiline = False
                                elif _multiline is None:
                                    _multiline = self._json_is_one_value_per_file(file_paths, path)
                                reader = reader.option("multiLine", "true" if _multiline else "false")
                            # When reading a directory (no explicit file list), enable
                            # recursive scanning so Spark finds files in partition
                            # subdirectories (e.g. y_2026/m_03/d_21/data.csv).
                            if not file_paths:
                                reader = reader.option("recursiveFileLookup", "true")

                            # ── Contract-driven schema ────────────────────────────
                            # Build a Spark StructType from the contract's model
                            # fields so CSV/JSON reads don't need to infer schema
                            # (which fails on empty dirs or Volumes FUSE paths).
                            _contract_type = type(self.contract).__name__
                            logger.debug(
                                f"Spark read: fmt={fmt}, "
                                f"file_paths={len(file_paths) if file_paths else 'None'}, "
                                f"contract_type={_contract_type}"
                            )

                            _model = getattr(self.contract, "model", None)
                            _fields_list = getattr(_model, "fields", None) if _model else None
                            if not _fields_list and isinstance(self.contract, dict):
                                _fields_list = self.contract.get("model", {}).get("fields", [])

                            logger.debug(
                                f"Spark schema: model={_model is not None}, "
                                f"fields_list={len(_fields_list) if _fields_list else 'None'}"
                            )

                            # `flatten_nested` means the contract describes the schema AFTER
                            # flattening (payload_a, payload_b), while the FILE still holds
                            # the nested column (payload). Forcing the contract schema onto
                            # the reader therefore asks Spark for columns the file does not
                            # have: they come back NULL, `payload` is never read at all, and
                            # the flattening then has nothing to work on — the rows land
                            # accepted and empty. Let Spark infer here; validation still
                            # enforces the contract after the flattening step.
                            _flatten = getattr(getattr(self.contract, "source", None), "flatten_nested", False)
                            if _flatten and _fields_list:
                                logger.info(
                                    "Contract schema NOT applied to the Spark reader: "
                                    "source.flatten_nested is set, so the file's own (nested) "
                                    "schema is read and flattened before validation."
                                )
                            # A format that carries its own column types is read WITH those types;
                            # the engine then converts each column to the contract's type, as it
                            # does on Polars and DuckDB. Handing the contract's types to the reader
                            # made Spark refuse the file outright when they differed (a Parquet
                            # INT64 column under a text or 32-bit contract column).
                            _self_describing = ("delta", "iceberg", "hudi", "parquet", "avro", "orc")
                            if _fields_list and not _flatten and str(fmt).lower() not in _self_describing:
                                from pyspark.sql.types import (
                                    ArrayType,
                                    MapType,
                                    StructType,
                                    StructField,
                                    StringType,
                                )

                                from lakelogic.core.schema_alignment import _lands_as_text

                                # Resolved through lakelogic.core.types so the reader
                                # schema matches the CAST and the CREATE TABLE.
                                from lakelogic.core import types as _types

                                _as_text = _lands_as_text(self.contract)
                                spark_fields = []
                                for f in _fields_list:
                                    fname = f.get("name") if isinstance(f, dict) else getattr(f, "name", None)
                                    ftype = (
                                        f.get("type", "string") if isinstance(f, dict) else getattr(f, "type", "string")
                                    )
                                    if isinstance(f, dict):
                                        freq = f.get("required", False)
                                    else:
                                        freq = getattr(f, "required", False)
                                    nullable = not freq
                                    _t = (ftype or "string").lower()
                                    spark_type = (
                                        _types.spark_type_object(_t) if _types.is_known(_t) else None
                                    ) or StringType()
                                    if str(fmt).lower() == "csv":
                                        # Landing CSV is TEXT, as on Polars and DuckDB: the engine's
                                        # try_cast then QUARANTINES "n/a" in a number column. A typed
                                        # reader schema turned it into NULL silently (found 2026-10-07).
                                        spark_type = StringType()
                                    elif _as_text and not isinstance(spark_type, (ArrayType, MapType, StructType)):
                                        # Raw Bronze keeps what was sent. A typed JSON reader turned
                                        # "TBC" in a number field into NULL before it could be kept
                                        # as text (found on Fabric, 2026-12-24).
                                        spark_type = StringType()
                                    if fname:
                                        spark_fields.append(StructField(fname, spark_type, nullable))
                                if spark_fields:
                                    schema = StructType(spark_fields)
                                    reader = reader.schema(schema)
                                    logger.info(
                                        f"✅ Applied contract schema ({len(spark_fields)} fields) to Spark reader"
                                    )
                                else:
                                    logger.warning("⚠ Contract model.fields found but produced 0 Spark fields")
                            elif _fields_list:
                                logger.info(
                                    f"✅ Contract schema exists but bypassed for native '{fmt}' "
                                    "format schema inference."
                                )
                            else:
                                logger.warning("⚠ No contract model.fields found — Spark will infer schema")

                            _load_target = file_paths if file_paths else path
                            if isinstance(_load_target, list):
                                logger.info(f"Spark loading {len(_load_target)} file(s)")
                            else:
                                logger.info(f"Spark loading: {_load_target}")
                            df = reader.load(_load_target)

                            # Capture per-row file path from Spark's hidden
                            # _metadata column before transformations strip it.
                            # This enables per-row source traceability in
                            # _lakelogic_source (vs. a single directory path).
                            _source_captured = False
                            try:
                                from pyspark.sql import functions as F

                                # Strategy 1: _metadata.file_path (full path — preferred)
                                df = df.select("*", F.col("_metadata.file_path").alias("_source_file"))
                                _source_captured = True
                            except Exception:
                                try:
                                    from pyspark.sql import functions as F

                                    # Strategy 2: _metadata.file_name (just filename)
                                    df = df.select("*", F.col("_metadata.file_name").alias("_source_file"))
                                    _source_captured = True
                                except Exception:
                                    try:
                                        from pyspark.sql import functions as F

                                        # Strategy 3: input_file_name() (works for non-UC file reads)
                                        ifn = F.input_file_name()
                                        df = df.withColumn(
                                            "_source_file", F.when(ifn != F.lit(""), ifn).otherwise(F.lit(path))
                                        )
                                        _source_captured = True
                                    except Exception as exc:
                                        logger.debug(f"input_file_name() fallback failed: {exc}")
                            if not _source_captured:
                                logger.debug(
                                    f"Could not capture per-row source file path"
                                    f" for {path} — lineage will use directory path"
                                )

            elif self.engine_name in ["snowflake", "bigquery"]:
                table_name = path[6:] if path.startswith("table:") else path
                return self.run(table_name, source_path=table_name, reset_trace=False)

        if df is None:
            raise ValueError(f"Could not load data from {path} using engine {self.engine_name}")

        # ── Target Reprocessing filter ─────────────────────────────────────────
        # Apply strict targeted reprocessing (if supplied). We apply this here
        # so Polars/Spark lazy logic can push the predicate all the way down.
        # Uses resolved_reprocess_column which may come from the contract's
        # materialization.reprocess_column or the global pipeline parameter.
        if resolved_reprocess_column and reprocess_values:
            if self.engine_name == "polars":
                import polars as pl

                # Cast the array values to Utf8 to safely match
                string_vals = [str(x) for x in reprocess_values]
                df = df.filter(pl.col(resolved_reprocess_column).cast(pl.Utf8).is_in(string_vals))
            elif self.engine_name == "spark":  # pragma: no cover
                from pyspark.sql.functions import col

                string_vals = [str(x) for x in reprocess_values]
                _named = col(resolved_reprocess_column).cast("string").isin(string_vals)
                df = df.filter(_named | col(_UNREAD) if self._unread_marked else _named)
            elif self.engine_name == "pandas":
                # Pandas is eager, but we filter to save ram on transform
                string_vals = [str(x) for x in reprocess_values]
                df = df[df[resolved_reprocess_column].astype(str).isin(string_vals)]
            elif self.engine_name == "duckdb":
                import duckdb

                # Need to run a query to enforce it
                string_vals = ", ".join([f"'{str(x).replace(chr(39), chr(39) * 2)}'" for x in reprocess_values])
                query = f"SELECT * FROM df WHERE {resolved_reprocess_column} IN ({string_vals})"
                df = duckdb.sql(query).fetchdf()

            logger.info(f"Targeted reprocessing filter pushdown applied on {resolved_reprocess_column}")

        # ── JSON-string flattening (source.flatten_nested) ────────────────────
        # When a bronze table stores nested objects as JSON strings we need to
        # expand them into flat parent_child columns so they match the silver
        # schema before validation runs.
        flatten_nested = getattr(getattr(self.contract, "source", None), "flatten_nested", False)
        if flatten_nested:
            df = self._flatten_json_df(df, flatten_nested)

        # ── Date-range reprocessing filter ────────────────────────────────────
        # When reprocess_from / reprocess_to are set, filter the loaded DataFrame
        # to only include rows within the requested date range.  The date column
        # is resolved from materialization.reprocess_date_column (explicit) or
        # the first partition_by column (implicit fallback).
        if _is_reprocess and (reprocess_from or reprocess_to):
            df = self._apply_reprocess_date_filter(df, reprocess_from, reprocess_to)
        elif self._reloaded_files:
            df = self._without_reprocessed_rows(df)
        if self._unread_marked and _UNREAD in df.columns:
            df = df.drop(_UNREAD)

        # ── Pre-validation upstream rename (lineage.preserve_upstream) ────────
        # Schema validation runs inside self.run() BEFORE inject_lineage is
        # called.  If the contract declares preserve_upstream, the upstream
        # columns must be renamed NOW (before validation) so the schema checker
        # sees the correct _upstream_lakelogic_* names rather than marking them
        # as "missing" and the raw _lakelogic_* as "unknown".
        #
        # inject_lineage's own _preserve_upstream_lineage call is then a no-op
        # (destination already exists) and just stamps fresh _lakelogic_* values.
        lineage_cfg = getattr(self.contract, "lineage", None)
        if lineage_cfg and getattr(lineage_cfg, "enabled", False):
            preserve_cols = list(getattr(lineage_cfg, "preserve_upstream", []) or [])
            if preserve_cols:
                from lakelogic.core.lineage import _preserve_upstream_lineage

                prefix = getattr(lineage_cfg, "upstream_prefix", "_upstream") or "_upstream"
                df = _preserve_upstream_lineage(df, preserve_cols, prefix, self.engine_name)

        if self.engine_name in ("polars", "duckdb", "spark"):
            df = _apply_landing_text_options(df, self.contract, self.engine_name)
        if self._unpacked_origin:
            path = _orig_source_path
            if df is not None and hasattr(df, "columns") and "_source_file" in df.columns:
                try:
                    import polars as pl

                    if isinstance(df, pl.DataFrame):
                        df = df.with_columns(pl.col("_source_file").replace(self._unpacked_origin))
                except Exception:  # pragma: no cover - provenance is best effort
                    pass
            import shutil as _shutil

            for _tmp_dir in {
                os.path.dirname(t) for t in list(self._unpacked_origin) + getattr(self, "_fetched_copies", [])
            }:
                _shutil.rmtree(_tmp_dir, ignore_errors=True)
        result = self.run(df, source_path=path, reset_trace=False)

        self._clean_up_landing(path)
        return result

    def _run_documents(self, df: Any, path: Any) -> ValidationResult:
        """Documents read by a model, or on Spark: the run, then the same landing cleanup a table
        file gets. They returned before it, so their files always stayed in landing (2026-12-12).
        ``PipelineRunner`` cleans up itself, AFTER it has committed the rows."""
        result = self.run(df, source_path=path, reset_trace=False)
        if not getattr(self, "_landing_entity", None):
            self._clean_up_landing(path)
        return result

    def _clean_up_landing(self, path: Any) -> None:
        # ── Post-ingestion cleanup (source-level) ────────────────────────
        # When source.post_ingestion.action is set, clean up landing files
        # after a successful run.  This mirrors PipelineRunner's server-level
        # cleanup but works for standalone DataProcessor.run_source() calls.
        _src_cfg = self.contract.source if self.contract.source else None
        _pi = getattr(_src_cfg, "post_ingestion", None) if _src_cfg else None
        if getattr(self, "batch_quarantined", None):
            # A failed dataset rule set this batch aside: its files are NOT cleaned up as a
            # success. With on_error: move they go to <archive>/<table>/error/ so the next run
            # does not read and reject them again; otherwise they stay in landing (2026-11-18).
            self._move_quarantined_batch_files(_src_cfg, str(path))
        else:
            self._set_unreadable_files_aside(_src_cfg, str(path))
        if not getattr(self, "batch_quarantined", None) and _pi and getattr(_pi, "action", "retain") != "retain":
            _action = _pi.action
            _source_path = str(path)
            _archive_path = getattr(_pi, "archive_path", None)
            _blocking = getattr(_pi, "cleanup_is_blocking", False)
            try:
                self._post_ingestion_cleanup(_source_path, _action, archive_path=_archive_path)
            except Exception as _cleanup_exc:
                if _blocking:
                    raise RuntimeError(f"Post-ingestion cleanup ({_action}) failed: {_cleanup_exc}") from _cleanup_exc
                else:
                    logger.warning(
                        f"Post-ingestion cleanup ({_action}) failed: {_cleanup_exc}. "
                        f"Pipeline continues (cleanup_is_blocking=false)."
                    )

    def _set_unreadable_files_aside(self, source_cfg: Any, source_path: str) -> None:
        """A standalone run's documents that could not be read: to the error folder, or left in
        landing (``on_error``). ``PipelineRunner`` does this itself after its commit."""
        from lakelogic.pipeline import landing_lifecycle as _ll

        if not self._unreadable_files or getattr(self, "_landing_entity", None):
            return
        try:
            src_dict = source_cfg.model_dump() if hasattr(source_cfg, "model_dump") else dict(source_cfg or {})
            server = getattr(self.contract, "server", None)
            server_dict = server.model_dump() if hasattr(server, "model_dump") else server
            _ll.set_unreadable_aside(
                [str(f["path"]) for f in (self._source_files or []) if f.get("path")],
                self._unreadable_files,
                _ll.resolve_policy(src_dict, server_dict, None),
                entity=self._landing_entity_name(),
                landing_path=source_path,
            )
        except Exception as exc:  # noqa: BLE001 - the rows are already in quarantine
            logger.warning(f"Could not set the unreadable documents aside: {exc}")

    def _move_quarantined_batch_files(self, source_cfg: Any, source_path: str) -> None:
        """Send a quarantined batch's landing files to the error folder (``on_error: move``),
        or leave them in landing. Never raises: the batch is already in quarantine."""
        from pathlib import Path as _Path

        from lakelogic.pipeline import landing_lifecycle as _ll

        files = [f["path"] for f in (self._source_files or []) if "path" in f and _Path(f["path"]).exists()]
        if not files:
            return
        try:
            src_dict = source_cfg.model_dump() if hasattr(source_cfg, "model_dump") else dict(source_cfg or {})
            server = getattr(self.contract, "server", None)
            server_dict = server.model_dump() if hasattr(server, "model_dump") else server
            policy = _ll.resolve_policy(src_dict, server_dict, None)
            if policy.on_error != "move":
                logger.warning(
                    f"The quarantined batch's {len(files)} file(s) stay in landing "
                    "(set source.post_ingestion.on_error: move to set them aside)."
                )
                return
            entity = self.contract.dataset or (
                getattr(self.contract.info, "table_name", None) if self.contract.info else None
            )
            moved = _ll.move_failed(files, policy, entity=entity or "table", landing_path=source_path)
            if moved:
                logger.warning(f"Moved the quarantined batch's {moved} file(s) to the error folder.")
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"Could not move the quarantined batch's files: {exc}")

    def _post_ingestion_cleanup(self, source_path: str, action: str, *, archive_path: Optional[str] = None) -> None:
        """Clean up landing zone files after a successful run.

        Only cleans up files that were actually ingested in this run
        (tracked in self._source_files).  This prevents accidental
        deletion of archive subdirectories or other unrelated files.

        Supports local filesystem paths.  For cloud paths, this is
        handled by PipelineRunner which has access to fsspec/dbutils.
        """
        from pathlib import Path as _Path

        # Use the tracked source files from this run, filtered to only
        # include direct children of the source directory.  This prevents
        # accidental deletion of archive subdirectories or other managed
        # directories within the landing zone.
        src = _Path(source_path).resolve()
        ingested_files = [
            _Path(f["path"])
            for f in (self._source_files or [])
            if "path" in f and _Path(f["path"]).exists() and _Path(f["path"]).resolve().parent == src
        ]
        from lakelogic.pipeline.landing_lifecycle import readable

        _keep = set(readable([str(f) for f in ingested_files], getattr(self, "_unreadable_files", ())))
        ingested_files = [f for f in ingested_files if str(f) in _keep]

        if not ingested_files:
            logger.debug(f"Post-ingestion: no ingested files to clean up in {source_path}")
            return

        from lakelogic.pipeline import landing_lifecycle as _ll

        if action == "delete":
            mode = "delete"
        elif action == "archive":
            if not archive_path:
                raise ValueError(
                    "post_ingestion.action is 'archive' but no archive_path was provided. "
                    "Set archive_path in source.post_ingestion or use PipelineRunner "
                    "with storage.archive_path in _system.yaml."
                )
            mode = "move"
        else:
            logger.warning(f"Post-ingestion: unknown action '{action}', skipping cleanup")
            return

        done, failed = _ll.apply(
            [str(f) for f in ingested_files],
            action=mode,
            landing_path=source_path,
            entity=self._landing_entity_name(),
            outcome=_ll.SUCCESS,
            archive_root=archive_path,
        )
        if failed:
            raise RuntimeError(f"{len(failed)} landing file(s) could not be cleaned up: {failed[:3]}")
        where = f" to {archive_path}" if mode == "move" else ""
        logger.info(f"Post-ingestion: {action}d {done} ingested file(s) from {source_path}{where}")

    def _landing_entity_name(self) -> str:
        """The table folder under the archive root: ``PipelineRunner`` sets the contract's table name."""
        named = getattr(self, "_landing_entity", None)
        if named:
            return str(named)
        path = getattr(self, "_explicit_contract_path", None)
        if path:
            return Path(str(path)).stem
        c = self.contract
        table = str(getattr(getattr(c, "info", None), "table_name", None) or "")
        if table and "{" not in table:
            return table.rsplit(".", 1)[-1].strip("`")
        return str(getattr(c, "dataset", None) or getattr(getattr(c, "info", None), "title", None) or "unnamed")

    def _run_log_dataset(self) -> Optional[str]:
        """The run log's ``dataset``: the target table's name, else the contract's dataset or title."""
        info = getattr(self.contract, "info", None)
        mat_obj = getattr(self.contract, "materialization", None)
        _target_path = ""
        if mat_obj:
            _target_path = getattr(mat_obj, "target_path", "") or getattr(mat_obj, "path", "") or ""
        if str(_target_path).startswith("table:"):
            _table_full = str(_target_path)[len("table:") :]
            return _table_full.split(".")[-1] if "." in _table_full else _table_full
        _info_table = getattr(info, "table_name", None) if info else None
        title = getattr(info, "title", None) if info else None
        return _info_table or getattr(self.contract, "dataset", None) or title

    def _delete_targeted_records(self, empty: Optional[bool] = None) -> None:
        """A targeted reprocess request: delete its named records' rows in the window before the
        rewrite, so rows the fix removed do not linger (a merge only updates and inserts)."""
        req = getattr(self, "_reprocess_request", None)
        period_col = getattr(self, "_period_column", None)
        if req is not None and (period_col or req.only) and empty is not False:
            # Never delete what the rewrite will not put back: a read that found nothing (or could
            # not be checked) leaves the table as it is.
            logger.warning(
                f"Reprocess '{req.id}': the rewrite read no rows"
                f"{'' if empty else ' (or could not be checked)'}; nothing deleted."
            )
            report = self.last_report if isinstance(self.last_report, dict) else None
            inc = report.setdefault("incremental_metadata", {}) if report is not None else None
            if isinstance(inc, dict):
                inc["reprocess_delete_skipped"] = "the rewrite read no rows"
            return
        if req is not None and period_col:
            # A table that adds up by period: delete the whole periods, so a group the fix emptied
            # (say "Unknown customer, November") does not linger after the merge.
            from lakelogic.core.reprocess_requests import delete_targeted

            spark = None
            if self.engine_name == "spark":  # pragma: no cover - needs a Spark session
                from pyspark.sql import SparkSession

                spark = SparkSession.getActiveSession()
            n = delete_targeted(
                self.contract,
                None,
                None,
                date_col=period_col,
                reprocess_from=getattr(self, "_reprocess_from", None),
                reprocess_to=getattr(self, "_reprocess_to", None),
                spark=spark,
            )
            logger.info(
                f"Reprocess '{req.id}': removed {n if n is not None else 'the'} rows of whole periods "
                f"before recomputing them."
            )
            report = self.last_report if isinstance(self.last_report, dict) else None
            inc = report.setdefault("incremental_metadata", {}) if report is not None else None
            if isinstance(inc, dict):
                inc["reprocess_periods"] = {
                    "column": period_col,
                    "from": self._reprocess_from,
                    "to": self._reprocess_to,
                    "deleted": n,
                }
            return
        if req is None or not req.only or not getattr(self, "_reprocess_column", None):
            return
        from lakelogic.core.reprocess_requests import delete_targeted

        try:
            date_col = self._resolve_reprocess_date_column(ignore_target_column=True)
        except ValueError:
            date_col = None
        spark = None
        if self.engine_name == "spark":  # pragma: no cover - needs a Spark session
            from pyspark.sql import SparkSession

            spark = SparkSession.getActiveSession()
        n = delete_targeted(
            self.contract,
            self._reprocess_column,
            req.only["values"],
            date_col=date_col,
            reprocess_from=getattr(self, "_reprocess_from", None),
            reprocess_to=getattr(self, "_reprocess_to", None),
            spark=spark,
        )
        logger.info(
            f"Reprocess request '{req.id}': removed {n if n is not None else 'the'} rows of "
            f"{len(req.only['values'])} named records before rewriting them."
        )
        inc = self.last_report.setdefault("incremental_metadata", {}) if isinstance(self.last_report, dict) else None
        if isinstance(inc, dict):
            inc["reprocess_only"] = {"column": self._reprocess_column, "values": list(req.only["values"]), "deleted": n}

    def _attach_reprocess_checks(self, good_df: Any) -> None:
        """Counts that prove a reprocess (spec step 6): the window in the target before this run
        writes, and what this run writes. Counts only; a count that cannot be taken is absent,
        and LakeLogic shows it as not measured. Never fails the run."""
        try:
            from lakelogic.core.reprocess_requests import target_window_profile, window_profile

            try:
                date_col = self._resolve_reprocess_date_column(ignore_target_column=True)
            except ValueError:
                date_col = None
            keys = list(getattr(self.contract, "primary_key", None) or [])
            frm, to = getattr(self, "_reprocess_from", None), getattr(self, "_reprocess_to", None)
            req = getattr(self, "_reprocess_request", None)
            only = None
            if req is not None and req.only and getattr(self, "_reprocess_column", None):
                only = {"column": self._reprocess_column, "values": list(req.only["values"])}
            if getattr(self, "_unread_marked", False) and date_col:
                # New rows loaded in the same run are not part of the window being proved.
                good_df = good_df.filter(self._spark_window(date_col, frm, to))
                if only:
                    from pyspark.sql.functions import col

                    good_df = good_df.filter(col(only["column"]).cast("string").isin([str(v) for v in only["values"]]))
            checks = {
                "date_column": date_col,
                "keys": keys,
                "before": target_window_profile(
                    self.contract,
                    date_col,
                    keys,
                    frm,
                    to,
                    only=only,
                    spark=_active_spark() if self.engine_name == "spark" else None,
                ),
                "after": window_profile(good_df, date_col, keys),
            }
            if only:
                checks["only"] = only
            inc = self.last_report.setdefault("incremental_metadata", {})
            if isinstance(inc, dict):
                inc["reprocess_checks"] = checks
        except Exception as exc:  # pragma: no cover - proof is advisory to the run
            logger.warning(f"Reprocess checks not attached: {exc}")

    def _run_log_incremental_metadata(self, is_reprocess: bool) -> Dict[str, Any]:
        """``incremental_metadata`` for the run log; a reprocess run adds its window and request."""
        meta = dict(getattr(self, "_incremental_metadata", None) or {})
        if is_reprocess:
            from lakelogic.core.reprocess_requests import run_log_fields

            meta.update(
                run_log_fields(
                    getattr(self, "_reprocess_request", None),
                    getattr(self, "_reprocess_from", None),
                    getattr(self, "_reprocess_to", None),
                )
            )
        return meta

    def _resolve_reprocess_date_column(self, *, ignore_target_column: bool = False) -> str:
        """Resolve which column to use for date-range reprocessing.

        Resolution order:
          1. Runtime parameter ``self._reprocess_column``
          2. ``materialization.reprocess_date_column`` (explicit YAML config)
          3. First entry in ``materialization.partition_by``
          4. Raise ValueError with guidance
        """
        if getattr(self, "_reprocess_column", None) and not ignore_target_column:
            return self._reprocess_column

        mat = getattr(self.contract, "materialization", None)
        if mat:
            explicit = getattr(mat, "reprocess_date_column", None)
            if explicit:
                return explicit
            partition_by = getattr(mat, "partition_by", []) or []
            if partition_by:
                col = partition_by[0]
                logger.info(
                    f"reprocess_date_column not set — using first partition_by column '{col}' for date-range filtering"
                )
                return col
        raise ValueError(
            "Cannot apply date-range reprocessing: no reprocess_date_column "
            "configured in materialization and partition_by is empty.  Add "
            "one of:\n"
            "  materialization:\n"
            "    reprocess_date_column: event_date\n"
            "  # OR\n"
            "  materialization:\n"
            "    partition_by: [event_date]\n"
        )

    @staticmethod
    def _spark_window(date_col, reprocess_from, reprocess_to):
        from pyspark.sql import functions as F

        window = F.lit(True)
        if reprocess_from:
            window = window & (F.col(date_col) >= F.lit(reprocess_from))
        if reprocess_to:
            from datetime import date, timedelta

            text = str(reprocess_to).strip()
            if len(text) == 10:
                # The whole day: "up to 23:59:59" left out that last second's fractions.
                window = window & (F.col(date_col) < F.lit(str(date.fromisoformat(text) + timedelta(days=1))))
            else:
                window = window & (F.col(date_col) <= F.lit(text))
        return window

    def _mark_unread_rows(self, df, boundary, src_cfg, reprocess_from, reprocess_to):
        """The whole source for a reprocess, with the rows this table has never loaded marked, so
        they are loaded in the same run.

        Under ``max_target`` the next run starts from the newest row in the target, and a reprocess
        writes rows stamped now: a new row dated outside the window would never be read. The other
        strategies start from the run log, which leaves a reprocess out, so they need nothing.

        A merge table takes the extra rows safely. Another kind would replace or repeat a partition
        with them, so a request waits one run (None is returned) while new rows load as normal; a
        reprocess asked for by date runs and says so."""
        from pyspark.sql import functions as F

        if boundary.strategy != "max_target":
            return df
        field = self._watermark_columns(src_cfg)[0]
        if field not in df.columns:
            return df
        self._boundary_from_run_log(boundary)
        unread = F.coalesce(F.expr(boundary.new_rows_sql(field, dict(df.dtypes)[field])), F.lit(False))
        strategy = str(getattr(getattr(self.contract, "materialization", None), "strategy", "") or "").lower()
        if strategy == "merge" and not self._period_column:
            self._unread_marked = True
            return df.withColumn(_UNREAD, unread)
        outside = unread
        if reprocess_from or reprocess_to:
            window = self._spark_window(
                self._resolve_reprocess_date_column(ignore_target_column=True), reprocess_from, reprocess_to
            )
            outside = unread & ~F.coalesce(window, F.lit(False))
        if df.filter(outside).limit(1).count() == 0:
            return df
        if self._reprocess_request is not None:
            logger.warning(
                f"Reprocess request '{self._reprocess_request.id}' waits one run: new rows outside "
                "its window have not been loaded yet, and are loaded first."
            )
            return None
        logger.warning(
            "This table has new rows outside the reprocess window that are not loaded by this run. "
            "Load them with a normal run before reprocessing, or the next run may start after them."
        )
        return df

    def _apply_reprocess_date_filter(self, df, reprocess_from, reprocess_to, date_col=None):
        """Filter *df* to rows within [reprocess_from, reprocess_to].

        Supports Polars, Pandas, and Spark DataFrames.  Dates are compared
        as strings (YYYY-MM-DD) for string columns, or cast to date for
        typed columns.
        """
        date_col = date_col or self._resolve_reprocess_date_column(ignore_target_column=True)

        # ── Polars ────────────────────────────────────────────────────────────
        try:
            import polars as pl

            if isinstance(df, pl.DataFrame):
                if date_col not in df.columns:
                    raise ValueError(
                        f"Reprocess date column '{date_col}' not found in DataFrame.  Available: {df.columns}. "
                        "It is read from the source: when the contract works the date out itself, set "
                        "materialization.reprocess_date_column to the source column it comes from."
                    )
                pre_count = len(df)
                if df.schema[date_col] in (pl.Date, pl.Datetime):
                    # As dates and times: as text "09:00" on the day came before "T08:00".
                    from lakelogic.core.incremental import IncrementalBoundary

                    df = IncrementalBoundary.from_date_range(
                        reprocess_from or "0001-01-01", reprocess_to or "9999-12-30"
                    ).new_rows_polars(df, date_col)
                else:
                    if reprocess_from:
                        df = df.filter(pl.col(date_col) >= pl.lit(reprocess_from))
                    if reprocess_to:
                        end = reprocess_to if "T" in reprocess_to else reprocess_to + "T23:59:59.999999Z"
                        df = df.filter(pl.col(date_col) <= pl.lit(end))
                post_count = len(df)
                logger.info(
                    f"Reprocess filter ({date_col}): {pre_count} → {post_count} rows "
                    f"[{reprocess_from or '*'} .. {reprocess_to or '*'}]"
                )
                return df
        except ImportError:
            pass

        # ── Spark ─────────────────────────────────────────────────────────────
        if hasattr(df, "sparkSession"):
            from pyspark.sql import functions as F

            pre_count = df.count()
            window = self._spark_window(date_col, reprocess_from, reprocess_to)
            if getattr(self, "_unread_marked", False) and _UNREAD in df.columns:
                window = F.coalesce(window, F.lit(False)) | F.col(_UNREAD)
            df = df.filter(window)
            post_count = df.count()
            logger.info(
                f"Reprocess filter ({date_col}): {pre_count} → {post_count} rows "
                f"[{reprocess_from or '*'} .. {reprocess_to or '*'}]"
            )
            return df

        logger.warning("Reprocess date filter: unsupported DataFrame type — skipping filter")
        return df

    def _flatten_json_spark(self, df, target_cols: set):
        """Flatten JSON-string columns on Spark, in Catalyst.

        Keys are discovered from a bounded sample (the JSON shape is not in the
        schema), then each becomes ``get_json_object(col, '$.key') AS col_key`` and
        the original column is dropped — matching the polars/pandas behaviour of
        ``_flatten_json_df``.

        The sample is the one unavoidable compromise: a key appearing only outside it
        is not projected. That is bounded and reported, unlike the previous behaviour
        of dropping the whole operation without a word.
        """

        from pyspark.sql import functions as F

        _SAMPLE = 50
        # Spark's JSON/Avro/Parquet readers give STRUCT and ARRAY columns, not JSON text; this
        # flattened only text columns, so a nested JSON file on Spark kept `customer` whole and
        # every `customer_name` came out NULL (found 2026-10-07). Nested columns become JSON
        # text first — the shape Polars and DuckDB flatten — then flattening repeats level by
        # level (customer -> customer_address -> customer_address_city), up to 5 levels.
        nested = [
            f.name
            for f in df.schema.fields
            if f.dataType.typeName() in ("struct", "array", "map") and (not target_cols or f.name in target_cols)
        ]
        for c in nested:
            df = df.withColumn(c, F.to_json(F.col(c)))
        out = df
        flattened: list[str] = []
        for _level in range(5):
            before = len(flattened)
            out = self._flatten_json_spark_level(out, target_cols if _level == 0 else set(), flattened, _SAMPLE)
            if len(flattened) == before:
                break
        if flattened:
            logger.info(f"flatten_nested applied on Spark to: {', '.join(flattened)}")
        return out

    def _flatten_json_spark_level(self, df, target_cols: set, flattened: list, _SAMPLE: int):
        """One level of ``_flatten_json_spark``: JSON-object text columns -> ``col_key`` columns."""
        import json as _json

        from pyspark.sql import functions as F

        string_cols = [f.name for f in df.schema.fields if f.dataType.simpleString() == "string"]
        candidates = [c for c in string_cols if (not target_cols or c in target_cols) and c not in flattened]
        if not candidates:
            return df

        sample = df.select(*candidates).limit(_SAMPLE).collect()  # bounded, not the batch
        out = df
        for col in candidates:
            keys: list[str] = []
            for row in sample:
                val = row[col]
                if not isinstance(val, str) or val.strip()[:1] != "{":
                    continue
                try:
                    parsed = _json.loads(val)
                except Exception:
                    continue  # a malformed document must not abort the flattening
                if isinstance(parsed, dict):
                    for k in parsed:
                        if k not in keys:
                            keys.append(k)
            if not keys:
                continue
            for k in keys:
                out = out.withColumn(f"{col}_{k}", F.get_json_object(F.col(col), f"$.{k}"))
            out = out.drop(col)
            flattened.append(col)
        return out

    def _flatten_json_df(self, df, flatten_nested):
        """
        Flatten JSON-string columns in *df* into ``parent_child`` columns.

        Mirrors the pre-pass logic in ``ContractInferrer._flatten_df`` so that
        a silver/gold processor reading a bronze Delta table (where nested
        objects are stored as JSON strings) gets a flat schema that matches
        the inferred silver contract.

        Parameters
        ----------
        df:
            Polars / Pandas DataFrame loaded from the source table.
        flatten_nested:
            - ``True``           — flatten every JSON-string column
            - ``list[str]``      — flatten only the named columns
        """
        import json as _json

        try:
            import polars as pl

            _is_polars = isinstance(df, pl.DataFrame)
        except Exception:
            _is_polars = False

        target_cols: set
        if isinstance(flatten_nested, list):
            target_cols = set(flatten_nested)
        else:
            target_cols = set()  # empty = all

        def _try_parse(val):
            if not isinstance(val, str):
                return val
            s = val.strip()
            if s[:1] not in ("{", "["):
                return val
            try:
                return _json.loads(s)
            except Exception:
                return val

        def _is_json_col(rows, col, sample=20):
            hits = 0
            checked = 0
            for row in rows[:sample]:
                v = row.get(col)
                if v is None:
                    continue
                checked += 1
                if isinstance(_try_parse(v), (dict, list)):
                    hits += 1
            return checked > 0 and hits / checked >= 0.5

        # ── Spark: flatten natively, never via Python rows ──────────────────
        # A Spark DataFrame has no .to_dict, so it used to hit the bare `except:
        # return df` below and flatten_nested became a SILENT no-op: the declared
        # payload_a/payload_b columns arrived NULL and the rows were ACCEPTED, so a
        # document source landing into bronze reported a clean run with empty data.
        # (Conformance case OLC-S-001.) Collecting it to Python would also defeat the
        # one engine where per-row Python actually hurts, so this stays in Catalyst.
        if getattr(self, "engine_name", None) == "spark" and hasattr(df, "sparkSession"):
            return self._flatten_json_spark(df, target_cols)

        # ── Convert to row-dict form ───────────────────────────────────────
        if _is_polars:
            rows = df.to_dicts()
        else:
            try:
                rows = df.to_dict(orient="records")
            except Exception:
                # Loud, not silent: the contract asked for flattening and it is not
                # happening, which downstream shows up as a confusing "missing column
                # payload_a" rather than as the unsupported frame type it really is.
                logger.warning(
                    f"source.flatten_nested was NOT applied: unsupported frame type "
                    f"{type(df).__name__}. The declared flat columns will be absent or "
                    "null. Supported: polars, pandas, spark."
                )
                return df

        if not rows:
            # Empty DataFrame — no actual data to flatten, but we still need to
            # produce the correct OUTPUT schema (flat parent_child columns) so
            # that downstream schema validation sees the right column names.
            #
            # Strategy: for each target column that exists in the df, drop it
            # and add `parent_child` null columns using the silver contract's
            # declared field names (target_cols list).  We can't introspect
            # the JSON values (there are none), so we use the contract fields.
            if _is_polars and target_cols:
                import polars as pl

                cols_present = set(df.columns)
                cols_to_drop = [c for c in target_cols if c in cols_present]
                # Identify which flat columns the contract expects for these parents
                lin_fields = []
                contract_fields = getattr(getattr(self.contract, "model", None), "fields", None) or []
                for field in contract_fields:
                    fname = getattr(field, "name", None) or (field.get("name") if isinstance(field, dict) else None)
                    if fname and any(fname.startswith(f"{p}_") for p in target_cols):
                        lin_fields.append(fname)
                # Build new schema: remove parent cols, add flat children as Utf8 nulls
                new_df = df.drop(cols_to_drop)
                for flat_col in lin_fields:
                    if flat_col not in new_df.columns:
                        new_df = new_df.with_columns(pl.lit(None).cast(pl.Utf8).alias(flat_col))
                return new_df
            return df

        # ── Identify which columns to flatten ────────────────────────────────
        if target_cols:
            # Only flatten explicitly named columns (regardless of JSON check)
            json_cols = [c for c in target_cols if c in rows[0]]
        else:
            # Auto-detect: any string column whose values are mostly JSON
            json_cols = [col for col in rows[0] if isinstance(rows[0].get(col), str) and _is_json_col(rows, col)]

        if not json_cols:
            return df  # nothing to flatten

        # ── Deserialise targeted columns ───────────────────────────────────
        rows = [
            {
                **{k: v for k, v in row.items() if k not in json_cols},
                **{c: _try_parse(row.get(c)) for c in json_cols},
            }
            for row in rows
        ]

        def _explode(rows, col):
            """Expand a dict/list column into ``col_key`` child columns."""
            all_keys = {}
            for row in rows:
                val = row.get(col)
                if isinstance(val, dict):
                    all_keys.update({k: v for k, v in val.items() if k not in all_keys})
            if not all_keys:
                return rows
            out = []
            for row in rows:
                new = {k: v for k, v in row.items() if k != col}
                val = row.get(col)
                if isinstance(val, dict):
                    for key in all_keys:
                        child = val.get(key)
                        new[f"{col}_{key}"] = (
                            _json.dumps(child, ensure_ascii=False) if isinstance(child, (dict, list)) else child
                        )
                elif isinstance(val, list):
                    new[col] = val  # an array is kept whole, for `explode`
                else:
                    for key in all_keys:
                        new[f"{col}_{key}"] = None
                out.append(new)
            return out

        # ── Expand: iterate until no nested dicts remain (max 5 levels) ───────
        changed = True
        depth = 0
        while changed and depth < 5:
            changed = False
            depth += 1

            # Re-detect JSON-string columns each iteration: child columns that
            # were serialised back to JSON strings (e.g. location_coordinates
            # after location was exploded) need another deserialise pass so the
            # dict/list check below can catch and further explode them.
            if rows:
                json_cols_iter = [
                    col for col in rows[0] if isinstance(rows[0].get(col), str) and _is_json_col(rows, col)
                ]
                if json_cols_iter:
                    rows = [
                        {
                            **{k: v for k, v in row.items() if k not in json_cols_iter},
                            **{c: _try_parse(row.get(c)) for c in json_cols_iter},
                        }
                        for row in rows
                    ]

            # Only OBJECTS expand into parent_child columns. An array stays one column,
            # under its own name, as JSON text — `explode` turns it into rows. (Arrays
            # used to become `<col>_values` and, re-detected each pass, were re-wrapped
            # until `items_values_values_values_values_values`: found 2026-10-07.)
            to_explode = [col for col in list(rows[0].keys()) if any(isinstance(row.get(col), dict) for row in rows)]
            for col in to_explode:
                rows = _explode(rows, col)
                changed = True

        rows = [
            {k: (_json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list)) else v) for k, v in row.items()}
            for row in rows
        ]

        # ── Rebuild DataFrame ─────────────────────────────────────────────────
        try:
            if _is_polars:
                return pl.from_dicts(rows)
            else:
                import pandas as pd

                return pd.DataFrame(rows)
        except Exception:
            return df  # reconstruction failed — return original

    def _watermark_columns(self, src_cfg: Any) -> tuple:
        """``(source column, target column)`` that say what is new, on every engine: the declared
        ``watermark_field``, else the change timestamp, else when the layer below wrote the row."""
        field = (
            getattr(src_cfg, "watermark_field", None)
            or getattr(src_cfg, "cdc_timestamp_field", None)
            or getattr(getattr(self.contract, "lineage", None), "timestamp_column_name", None)
            or "_lakelogic_processed_at"
        )
        return self._resolve_watermark_columns(field)

    def _boundary_from_run_log(self, boundary: Any) -> None:
        """The target cannot say how far the source was read (it does not keep the column, or keeps
        only the day): the run log can."""
        if not boundary.metadata.pop("use_run_log", False):
            return
        logged = self._get_last_source_watermark()
        if logged is not None:
            boundary.after = logged
            boundary.metadata["watermark_value"] = f"run log: {logged}"
        elif boundary.after is None:
            boundary.metadata["first_load"] = True
            logger.warning(
                "Incremental load: the table does not keep the watermark column and no earlier run is "
                "logged, so all of the source is read. Set metadata.run_log_table or run_log_dir."
            )

    def _new_rows_polars(self, df: Any, src_cfg: Any) -> Any:
        """The source rows this table has not loaded yet (Polars and DuckDB)."""
        from datetime import date, datetime, timezone

        from lakelogic.core.incremental import (
            DATE_PARTS_COLUMN,
            Boundary,
            IncrementalBoundary,
            _kind,
            as_log_number,
            date_parts_of,
            parts_day_polars,
        )

        source_col, target_col = self._watermark_columns(src_cfg)
        parts = None if getattr(src_cfg, "watermark_field", None) else date_parts_of(src_cfg)
        if parts and set(parts) <= set(df.columns):
            source_col = target_col = DATE_PARTS_COLUMN
            df = df.with_columns(parts_day_polars(parts))
        if source_col not in df.columns:
            logger.warning(f"Watermark column '{source_col}' not found in source: falling back to full load")
            return df
        strategy = getattr(src_cfg, "watermark_strategy", None) or (
            "pipeline_log" if getattr(src_cfg, "load_mode", None) == "cdc" else "max_target"
        )
        if strategy in ("lookback", "date_range", "manifest") or getattr(src_cfg, "lookback", None):
            boundary = IncrementalBoundary.from_source_config(src_cfg)
        else:
            now = datetime.now(timezone.utc)
            boundary = Boundary(now, now, strategy, dict(getattr(src_cfg, "partition_filters", None) or {}))
            if strategy == "pipeline_log":
                boundary.after = self._get_last_source_watermark()
                boundary.metadata["first_load"] = boundary.after is None
            else:
                self._after_from_target(boundary, target_col, parts)
                if (
                    isinstance(boundary.after, date)
                    and not isinstance(boundary.after, datetime)
                    and _kind(str(df.schema[source_col])) in ("instant", "local")
                ):
                    boundary.after = datetime.combine(boundary.after, datetime.max.time())
                    boundary.metadata["use_run_log"] = True
                self._boundary_from_run_log(boundary)
        read = df.height
        df = boundary.new_rows_polars(df, source_col)
        logger.info(
            f"Incremental load: {df.height} of {read} source row(s) are new by '{source_col}' "
            f"({boundary.strategy}, after {boundary.after!r})"
        )
        if source_col == DATE_PARTS_COLUMN:
            self._source_max_mtime = as_log_number(df[source_col].max())
            df = df.drop(source_col)
        return df

    def _after_from_target(self, boundary: Any, column: str, parts: Optional[List[str]] = None) -> None:
        """The newest ``column`` in the target Delta table, into ``boundary``."""
        mat = getattr(self.contract, "materialization", None)
        target = getattr(mat, "target_path", None)
        # A catalog target (`table:cat.schema.t`) has no folder of its own off Spark: resolve it the
        # way the write does (location, else the Delta folder under LAKELOGIC_TABLE_ROOT), or the
        # target is never found and every incremental run re-reads the whole source.
        if target and str(target).startswith("table:"):
            from lakelogic.engines.catalog_resolver import local_table_path

            target = getattr(mat, "location", None) or local_table_path(str(target)) or target
        remote = bool(target) and self._is_uri_path(str(target))
        if not target or not (remote or (Path(target) / "_delta_log").exists()):
            boundary.metadata["first_load"] = True
            return
        import pyarrow.compute as pc
        from deltalake import DeltaTable
        from deltalake.exceptions import TableNotFoundError

        try:
            table = DeltaTable(
                str(target), storage_options=self._get_cloud_storage_options(str(target)) if remote else None
            )
        except TableNotFoundError:
            boundary.metadata["first_load"] = True
            return
        data = table.to_pyarrow_dataset()
        if parts and set(parts) <= set(data.schema.names):
            import polars as pl

            from lakelogic.core.incremental import parts_day_polars

            days = pl.from_arrow(data.to_table(columns=parts)).select(parts_day_polars(parts)).to_series()
            boundary.after = days.max()
            boundary.metadata["first_load"] = boundary.after is None
        elif column in data.schema.names:
            boundary.after = pc.max(data.to_table(columns=[column]).column(column)).as_py()
            boundary.metadata["first_load"] = boundary.after is None
        elif data.count_rows():
            boundary.metadata["use_run_log"] = True
        else:
            boundary.metadata["first_load"] = True

    def _new_rows_spark(self, df: Any, boundary: Any, src_cfg: Any) -> Any:
        """The source rows this table has not loaded yet (Spark), by the same rule."""
        from datetime import date, datetime

        from lakelogic.core.incremental import (
            DATE_PARTS_COLUMN,
            _kind,
            as_log_number,
            date_parts_of,
            parts_day_sql,
            spark_newest,
        )

        field = self._watermark_columns(src_cfg)[0]
        parts = None if getattr(src_cfg, "watermark_field", None) else date_parts_of(src_cfg)
        if parts and set(parts) <= set(df.columns):
            field = DATE_PARTS_COLUMN
            df = df.selectExpr("*", f"{parts_day_sql(parts)} AS {field}")
        types = dict(df.dtypes)
        if field not in types:
            logger.warning(f"Watermark column '{field}' not found in source: falling back to full load")
            return df
        if (
            boundary.strategy == "max_target"
            and isinstance(boundary.after, date)
            and not isinstance(boundary.after, datetime)
            and _kind(types[field]) in ("instant", "local")
        ):
            boundary.after = datetime.combine(boundary.after, datetime.max.time())
            boundary.metadata["use_run_log"] = True
        if boundary.strategy == "pipeline_log" and boundary.metadata.get("first_load"):
            # No Spark table holds the log: it may be JSON files, DuckDB or a database.
            boundary.after = self._get_last_source_watermark()
            boundary.metadata["first_load"] = boundary.after is None
        self._boundary_from_run_log(boundary)
        condition = boundary.new_rows_sql(field, types[field])
        logger.info(f"Incremental load (Spark, {boundary.strategy}): {condition}")
        df = df.filter(condition)
        if self._source_max_mtime is None:
            # How far the source was read, for the run log: the next run may start from it.
            try:
                newest = spark_newest(df, field)
                self._source_max_mtime = as_log_number(newest)
                if newest is not None and boundary.strategy == "pipeline_log":
                    boundary.metadata["max_watermark_value"] = str(newest)
            except Exception as exc:  # noqa: BLE001 - text that is no time
                logger.debug(f"Watermark capture failed: {exc}")
        return df.drop(DATE_PARTS_COLUMN)

    def _resolve_watermark_columns(self, wm_field: str) -> tuple:
        """
        Resolve watermark column names for source filtering and target querying.

        The watermark_field in a contract can be specified as either:
          - the *source* column name (e.g. ``_lakelogic_processed_at``)
          - the *target/renamed* column name (e.g. ``_upstream_lakelogic_processed_at``)

        When ``lineage.preserve_upstream`` is configured, LakeLogic renames
        source lineage columns (e.g. ``_lakelogic_processed_at`` →
        ``_upstream_lakelogic_processed_at``).  The source DataFrame still has
        the original name whereas the target table has the renamed name.

        Returns:
            (source_col, target_col) — the column name to use for filtering
            the source DataFrame and the column name to query MAX() from the
            target table.
        """
        _lin = getattr(self.contract, "lineage", None)
        _pres = list(getattr(_lin, "preserve_upstream", []) or []) if _lin else []
        _pfx = getattr(_lin, "upstream_prefix", "_upstream") or "_upstream" if _lin else "_upstream"

        def _to_renamed(col: str) -> str:
            """Compute the preserve_upstream renamed name for a source column."""
            if col.startswith("_lakelogic_"):
                return f"{_pfx}{col}"  # _upstream_lakelogic_processed_at
            return f"{_pfx}_{col.lstrip('_')}"

        def _to_original(renamed: str) -> str:
            """Reverse a preserve_upstream rename back to the source column name."""
            for src in _pres:
                if _to_renamed(src) == renamed:
                    return src
            return renamed  # not a renamed column — return as-is

        # Case 1: wm_field is a source column that will be renamed
        if wm_field in _pres:
            return wm_field, _to_renamed(wm_field)

        # Case 2: wm_field is already the renamed (target) name
        original = _to_original(wm_field)
        if original != wm_field:
            return original, wm_field

        # Case 3: no preserve_upstream mapping — same column on both sides
        return wm_field, wm_field

    @staticmethod
    def _spark_schema_for_extracted_rows(rows: List[Dict[str, Any]]):
        """
        Build an explicit Spark ``StructType`` for a list of extracted row dicts.

        Column type is taken from the first non-null value seen for that key;
        columns that are null in every row default to ``StringType`` (rather than
        an un-inferrable NullType). Returns ``(StructType, ordered_keys)`` so the
        caller can project each row into a tuple in the same order.

        Prevents ``spark.createDataFrame(rows)`` from raising
        ``[CANNOT_DETERMINE_TYPE]`` on Spark Connect when a file extractor emits an
        all-null column (e.g. ``file_path`` or an unmatched metadata field).
        """
        from pyspark.sql.types import (
            BooleanType,
            DoubleType,
            LongType,
            StringType,
            StructField,
            StructType,
        )

        keys: List[str] = []
        for r in rows:
            for k in r.keys():
                if k not in keys:
                    keys.append(k)

        def _type_for(key: str):
            for r in rows:
                v = r.get(key)
                if v is not None:
                    if isinstance(v, bool):
                        return BooleanType()
                    if isinstance(v, int):
                        return LongType()
                    if isinstance(v, float):
                        return DoubleType()
                    return StringType()
            return StringType()  # all-null → string, never NullType

        schema = StructType([StructField(k, _type_for(k), True) for k in keys])
        return schema, keys

    def _json_is_one_value_per_file(self, file_paths, path) -> bool:
        """Does this JSON source hold one value per FILE (an array), or one per line?

        Read from the data, because it is a property of the data. The polars reader has
        always worked this out — it tries the whole file and falls back to line-by-line —
        while Spark was told `multiLine=true` unconditionally and truncated a JSON Lines
        landing zone to one row per file. Same contract, same bytes, two answers, and the
        local dry run (polars) passed. See conformance case OLC-S-003.

        One character of one file: a JSON array starts `[`. Anything else is JSON Lines.
        A file we cannot open falls back to `True`, the previous behaviour — a sniff that
        cannot read must not quietly change how every existing estate is parsed.
        """
        candidate = None
        if file_paths:
            candidate = file_paths[0]
        elif path and "*" not in str(path):
            candidate = str(path)
        if not candidate:
            return True
        try:
            # A FOLDER is the ordinary full load, and it cannot be opened: the sniff failed and
            # fell back to one value per file, so Fabric kept 1 customer of 6 and reported success
            # (2026-12-25). Look at its first JSON file instead.
            candidate = self._first_json_file(candidate)
            if self._is_uri_path(candidate):
                import fsspec

                with fsspec.open(candidate, "r", **self._get_cloud_storage_options(candidate)) as f:
                    head = f.read(512)
            else:
                with open(candidate, "r", encoding="utf-8") as f:
                    head = f.read(512)
        except Exception as exc:
            logger.debug(f"JSON shape sniff failed for {candidate}: {exc}; assuming multiLine")
            return True
        stripped = (head or "").lstrip()
        one_per_file = stripped.startswith("[")
        logger.info(
            f"JSON shape: {'one value per file (array)' if one_per_file else 'one value per line'} "
            f"— inferred from {candidate}"
        )
        return one_per_file

    def _first_json_file(self, path: str) -> str:
        """``path`` as this process can open it; for a folder, its first JSON file (else ``path``)."""

        def _is_data(name: str) -> bool:
            low = name.replace("\\", "/").lower()
            hidden = any(part.startswith(("_", ".")) for part in low.rsplit("/", 1)[-1:])
            return not hidden and low.endswith((".json", ".jsonl", ".ndjson", ".json.gz"))

        if self._is_uri_path(path):
            import fsspec

            fs, inner = fsspec.core.url_to_fs(path, **self._get_cloud_storage_options(path))
            if not fs.isdir(inner):
                return path
            found = sorted(f for f in fs.find(inner) if _is_data(str(f)))
            return fs.unstrip_protocol(found[0]) if found else path
        local = self._mounted(path) or path
        if not os.path.isdir(local):
            return local
        found = sorted(
            os.path.join(folder, name) for folder, _dirs, names in os.walk(local) for name in names if _is_data(name)
        )
        return found[0] if found else local

    def _local_mount_prefix(self) -> Optional[str]:
        """The prefix that makes an engine-relative storage path readable by THIS process.

        Some platforms address one location two ways: the engine resolves a storage-relative
        path against the attached catalog, while Python sees the same bytes only through a
        local mount. On Microsoft Fabric, Spark reads ``Files/landing/...`` and CANNOT read
        ``/lakehouse/default/Files/landing/...``; the local filesystem is the exact opposite.
        Neither form works for both, so a single string cannot serve the enumerator and the
        reader — it has to be translated at the boundary.

        Derived from the contract's OWN location rather than a per-platform constant: the
        contract was loaded through the local mount, so everything before its storage root
        IS the prefix. ``/lakehouse/default/Files/_contracts/d/s/c.yaml`` yields
        ``/lakehouse/default``. Returns None when nothing needs translating — an absolute
        path, a URI, or a platform whose two views already agree — which is every platform
        except this case.
        """
        # The caller's answer first: a pipeline hands the processor a DICT, so the contract
        # cannot carry where it came from. Relying on `_contract_path` alone meant this
        # returned None on every pipeline run — the fix was in place and did nothing.
        raw = getattr(self, "_explicit_contract_path", None) or getattr(self.contract, "_contract_path", None)
        if not raw:
            return None
        text = str(raw).replace("\\", "/")
        marker = "/Files/"
        if marker not in text:
            return None
        prefix = text.split(marker, 1)[0]
        return prefix or None

    def _mounted(self, path: str) -> Optional[str]:
        """``path`` as this process can open it, or None when no translation applies."""
        if not path or self._is_uri_path(path) or os.path.isabs(path):
            return None
        prefix = self._local_mount_prefix()
        if not prefix:
            return None
        candidate = f"{prefix}/{str(path).lstrip('/')}"
        return candidate if candidate != path else None

    #: Formats read one document per file, where a file of another kind is not data.
    _DOCUMENT_SOURCE_FORMATS = ("pdf", "image", "docx", "pptx")

    def _matching_source_files(self, path: str) -> Optional[List[Dict[str, Any]]]:
        """The files a source pattern names, as ``[{path, mtime}]``, or None.

        Documents match by KIND, whatever the case: storage is case-sensitive, so ``*.pdf`` missed
        the ``SCAN.PDF`` a scanner wrote, and one ``*.png`` missed every ``.jpg`` in a folder of
        photos. ``**/*`` reads every extension of ``source.format``; ``**/*.pdf`` reads that one.
        A pattern naming part of a file name (``INV-*.pdf``) is used exactly as written.
        """
        src_fmt = str(getattr(getattr(self.contract, "source", None), "format", None) or "").lower()
        folder, _, last = path.replace("\\", "/").rpartition("/")
        if src_fmt not in self._DOCUMENT_SOURCE_FORMATS or not folder or not re.fullmatch(r"\*(\.\w+)?", last):
            return self._expand_source_files(path)
        exts = (last[2:].lower(),) if len(last) > 1 else self._PARTITION_FORMAT_EXTENSIONS[src_fmt]
        listed = self._expand_source_files(f"{folder}/*", exts) or []
        kept = [f for f in listed if str(f["path"]).lower().endswith(tuple(f".{e}" for e in exts))]
        if listed and not kept:
            logger.warning(
                f"{len(listed)} file(s) under {folder} but none end in "
                f"{', '.join('.' + e for e in exts)}. Nothing was loaded."
            )
        return kept or None

    @staticmethod
    def _volume_files(pattern: str, exts: Sequence[str] = ()) -> Optional[List[Dict[str, Any]]]:
        """List Databricks documents without relying on the driver's FUSE mount.

        ``exts`` are the endings a bare ``*`` stands for. Spark filters by them while it lists, so
        only the names that can match reach the driver. A folder that is not there yet has no files."""
        from fnmatch import fnmatchcase
        from glob import has_magic

        spark = _active_spark()
        if spark is None:
            raise RuntimeError(f"An active Spark session is required to list {pattern}")

        parts = pattern.split("/")
        first = next(i for i, part in enumerate(parts) if has_magic(part))
        root = "/".join(parts[:first])
        base = root.removeprefix("dbfs:")
        if pattern.startswith("/dbfs/"):
            base = root.removeprefix("/dbfs")
        location = root if pattern.startswith("/Volumes/") else "dbfs:" + (base or "/")

        def matches(names, segments):
            if not segments:
                return not names
            if segments[0] == "**":
                return matches(names, segments[1:]) or (bool(names) and matches(names[1:], segments))
            return bool(names) and fnmatchcase(names[0], segments[0]) and matches(names[1:], segments[1:])

        reader = spark.read.format("binaryFile").option("recursiveFileLookup", "true")
        if parts[-1] == "*" and exts:
            # Spark's filter is case-sensitive: [pP][dD][fF] finds SCAN.PDF too.
            either = ("".join(f"[{c.lower()}{c.upper()}]" if c.isalpha() else c for c in e) for e in exts)
            reader = reader.option("pathGlobFilter", "*.{" + ",".join(either) + "}")
        # Project metadata only. Any other listing error propagates, including access denied.
        try:
            rows = reader.load(location).select("path", "modificationTime").collect()
        except Exception as exc:
            if "PATH_NOT_FOUND" not in str(exc):
                raise
            logger.warning(f"The folder {location} does not exist, so there are no files to load.")
            return None
        files = []
        for row in rows:
            # As Spark gives it: it does not encode names, so decoding turned a%20b.pdf into a b.pdf.
            path = row.path.removeprefix("dbfs:")
            if not path.startswith(base + "/"):
                raise ValueError(f"Unexpected Spark path {row.path} under {location}")
            relative = path[len(base) + 1 :]
            if matches(relative.split("/"), parts[first:]):
                files.append({"path": f"{root}/{relative}", "mtime": row.modificationTime.timestamp()})
        if not files:
            logger.warning(f"No files matched Databricks pattern {pattern}")
        return sorted(files, key=lambda f: f["path"]) or None

    def _expand_source_files(self, path: str, exts: Sequence[str] = ()) -> Optional[List[Dict[str, Any]]]:
        """
        Expand file patterns into concrete file paths and mtimes.
        Supports both local globs and cloud URI globs (abfss://, s3://, gs://) via fsspec.
        """
        if path.startswith("table:"):
            return None
        if self._is_uri_path(path):
            # Cloud URI — expand globs via fsspec if pattern contains wildcards
            if not any(ch in path for ch in ["*", "?", "["]):
                return None  # no glob — let the reader handle it directly
            try:
                import fsspec

                _sopts = self._get_cloud_storage_options(path)
                fs, _ = fsspec.core.url_to_fs(path, **(_sopts or {}))
                # detail=True returns each match's metadata from the listing itself. A separate
                # fs.info per file cost one storage round trip per file (2026-12-10).
                matched = fs.glob(path, detail=True)
                if not isinstance(matched, dict):  # a filesystem that ignores detail
                    matched = {p: fs.info(p) for p in matched}
                results = []
                parsed_uri_parts = path.split("://", 1)
                protocol = parsed_uri_parts[0]
                original_authority = parsed_uri_parts[1].split("/", 1)[0]

                for p in sorted(matched):
                    info = matched[p] or {}
                    if info.get("type") == "directory":
                        continue
                    # Reconstruct the full URI for each matched file
                    # adlfs drops the @account suffix from paths. If original URI had it, put it back.
                    if "@" in original_authority and p.startswith(original_authority.split("@")[0]):
                        container = original_authority.split("@")[0]
                        reconstructed_path = p[len(container) :]
                        if not reconstructed_path.startswith("/"):
                            reconstructed_path = "/" + reconstructed_path
                        full_uri = f"{protocol}://{original_authority}{reconstructed_path}"
                    else:
                        full_uri = f"{protocol}://{p}"
                    mtime = (
                        info.get("last_modified")
                        or info.get("LastModified")
                        or info.get("mtime")
                        or info.get("updated")
                        or 0
                    )
                    if isinstance(mtime, str):  # gcsfs reports ISO text
                        try:
                            mtime = datetime.fromisoformat(mtime.replace("Z", "+00:00"))
                        except ValueError:
                            mtime = 0
                    if hasattr(mtime, "timestamp"):
                        mtime = mtime.timestamp()
                    results.append({"path": full_uri, "mtime": mtime})
                return results or None
            except FileNotFoundError:
                # Path genuinely does not exist — no files to process
                return None
            except ImportError:
                logger.warning(
                    "Cloud glob requires 'fsspec' and a provider package (e.g. adlfs). "
                    "Install with: pip install fsspec adlfs"
                )
                return None
            except Exception as e:
                err_msg = str(e).lower()
                # Detect auth / permission / connectivity errors and let them
                # propagate so the pipeline fails loudly instead of silently
                # reporting "no new rows".
                _fatal_keywords = (
                    "forbidden",
                    "unauthorized",
                    "403",
                    "401",
                    "permission",
                    "access denied",
                    "authentication",
                    "account_name",
                    "account_key",
                    "credential",
                    "name or service not known",
                    "connection",
                    "multiple values",
                )
                if any(kw in err_msg for kw in _fatal_keywords):
                    raise RuntimeError(f"Cloud storage access failed for {path}: {e}") from e
                # For anything else (e.g. empty glob, transient issues),
                # log a warning and let the caller decide.
                logger.warning(f"Cloud glob expansion failed for {path}: {e}")
                return None
        # Delta table directories (and other table formats) — no glob expansion.
        source = getattr(self.contract, "source", None)
        if getattr(source, "type", None) == "table":
            return None
        p = Path(path)
        if p.is_dir():
            if (p / "_delta_log").exists():
                return None  # Delta table directory
            if (p / "metadata").exists() and (p / "data").exists():
                return None  # Iceberg table directory
        if not any(ch in path for ch in ["*", "?", "["]):
            return None

        from glob import glob

        # Source patterns are STORAGE paths — resolved by the registry from
        # {landing_root}/{bronze_path}/etc placeholders. Don't anchor them on
        # the contract YAML's directory; same separation as materialization,
        # quarantine, run_log, and the engine link resolvers.
        pattern = path
        files = [f for f in glob(pattern, recursive=True) if Path(f).is_file()]

        if (
            not files
            and pattern.startswith(("/Volumes/", "/dbfs/", "dbfs:/"))
            and getattr(self, "engine_name", None) == "spark"
            and getattr(source, "type", None) not in ("delta", "iceberg")
            and str(getattr(source, "format", "")).lower() in self._DOCUMENT_SOURCE_FORMATS
        ):
            fmt = str(source.format).lower()
            return self._volume_files(path, exts or self._PARTITION_FORMAT_EXTENSIONS[fmt])

        # ENUMERATE THROUGH THE LOCAL MOUNT, READ THROUGH THE ENGINE'S PATH.
        #
        # A storage-relative pattern is resolved by `glob` against the PROCESS CWD, which on
        # a cluster is a container scratch directory and never the data root. It therefore
        # matched nothing, and a partitioned source reported `no_new_data` over a directory
        # holding ten files — indistinguishable from a genuinely empty zone.
        #
        # Retry through the local mount, then hand the results back in the ENGINE's address
        # space: the paths returned here are read afterwards, and on Fabric the engine cannot
        # open the mounted form at all (`400 Bad Request`). Translating one way and not the
        # other just moves the failure downstream.
        mounted = None
        if not files:
            mounted = self._mounted(pattern)
            if mounted:
                files = [f for f in glob(mounted, recursive=True) if Path(f).is_file()]

        results = []
        for file in sorted(files):
            try:
                resolved = str(Path(file).resolve())
                if mounted:
                    prefix = self._local_mount_prefix()
                    normalised = resolved.replace("\\", "/")
                    if prefix and normalised.startswith(prefix):
                        resolved = normalised[len(prefix) :].lstrip("/")
                results.append({"path": resolved, "mtime": Path(file).stat().st_mtime})
            except Exception:
                continue
        return results or None

    #: File extensions per source.format, for a partitioned path that names no file glob. A
    #: format's name is not always its extension: NDJSON lands as .jsonl, fixed-width as .txt or
    #: .dat, images as .jpg/.png. Formats not listed here match every file in the partition.
    _PARTITION_FORMAT_EXTENSIONS = {
        "csv": ("csv", "tsv", "txt"),
        "json": ("json", "jsonl", "ndjson"),
        "ndjson": ("ndjson", "jsonl", "json"),
        "jsonl": ("jsonl", "ndjson", "json"),
        "parquet": ("parquet",),
        "avro": ("avro",),
        "orc": ("orc",),
        "xml": ("xml",),
        "excel": ("xlsx", "xlsm", "xls"),
        "xlsx": ("xlsx", "xlsm"),
        "xls": ("xls",),
        "pdf": ("pdf",),
        "docx": ("docx",),
        "pptx": ("pptx",),
        "image": ("jpg", "jpeg", "png", "tif", "tiff", "bmp", "gif", "webp"),
    }

    def _partition_file_globs(self) -> List[str]:
        """The file globs to scan in each partition when neither partition.file_pattern nor the
        path names one. "*.<format>" alone missed .jsonl NDJSON and .txt fixed-width files on
        every incremental run (2026-12-07)."""
        src_fmt = getattr(getattr(self.contract, "source", None), "format", None)
        exts = self._PARTITION_FORMAT_EXTENSIONS.get(str(src_fmt).lower()) if src_fmt else None
        if exts and str(src_fmt).lower() in self._DOCUMENT_SOURCE_FORMATS:
            exts = (*exts, *(e.upper() for e in exts))  # cameras and scanners write .JPG and .PDF
        return [f"*.{e}" for e in exts] if exts else ["*"]

    def _unmatched_partition_files(self, base: str, partition_dirs, patterns: List[str]) -> Optional[str]:
        """When a partitioned scan matched nothing, say so if the partitions DO hold files.

        Files present but not matched mean the source's glob or format does not describe what
        lands (".jsonl" under format ndjson, ".jpg" under a "*.image" pattern). That run used
        to log a quiet no_new_data forever (LakeBank on Fabric, 2026-12-07). One recursive
        listing, and only on a run that found nothing, so a healthy run pays nothing.
        Returns the warning text (also logged), or None.
        """
        try:
            listed = self._expand_source_files(f"{base}/**/*") or []
        except Exception as e:  # a check must never break an ingest
            logger.debug(f"Could not list {base} to check for unmatched files: {e}")
            return None
        dirs = {str(d).strip("/") for d in partition_dirs}
        unmatched = []
        for item in listed:
            # fsspec may return paths without the scheme, so match the partition folder by
            # containment rather than by prefix.
            path = "/" + str(item.get("path", "")).replace("\\", "/").lstrip("/")
            if any(f"/{d}/" in path for d in dirs):
                unmatched.append(path.lstrip("/"))
        if not unmatched:
            return None
        names = [u.rsplit("/", 1)[-1] for u in unmatched]
        exts = sorted({("." + n.rsplit(".", 1)[-1]) if "." in n else "(no extension)" for n in names})
        msg = (
            f"Source discrepancy: {len(unmatched)} file(s) landed in the scanned partitions but none "
            f"match {', '.join(patterns)} (found {', '.join(exts)}; e.g. {unmatched[0]}). Nothing was "
            f"loaded. Set source.partition.file_pattern, or end source.path with the glob the files "
            f"land as."
        )
        logger.warning(msg)
        return msg

    def _files_by_partition(
        self, base: str, slot_keys: List[str], patterns: List[str]
    ) -> Dict[str, List[Dict[str, Any]]]:
        """List the window's files ONCE and assign each to its partition slot in memory.

        The listing root is the base plus the folder segments every slot shares (".../2026/12"
        for a December window), so one recursive listing covers the window and little else.
        A file belongs to a slot when its folder segments equal the slot key exactly, so
        "claims/claim" never picks up "claims/claim_photo". Patterns match the file name
        within that folder, as the per-slot glob did; a pattern holding "/" matches the path
        below the slot.
        """
        from fnmatch import fnmatch

        if not slot_keys:
            return {}
        sep_base = str(base).replace("\\", "/").rstrip("/")
        first, last = slot_keys[0].strip("/").split("/"), slot_keys[-1].strip("/").split("/")
        shared: List[str] = []
        for a, b in zip(first[:-1], last[:-1]):
            if a != b:
                break
            shared.append(a)
        root = "/".join([sep_base] + shared)
        listed = self._expand_source_files(f"{root}/**/*") or []

        keys = {k.strip("/"): k for k in slot_keys}
        depth = len(first)
        out: Dict[str, List[Dict[str, Any]]] = {}
        for item in listed:
            path = str(item.get("path", "")).replace("\\", "/")
            parts = path.split("/")
            for i in range(len(parts) - 1, depth - 1, -1):
                # Try each folder depth from the deepest, so a pattern holding "/" still finds
                # its slot; a plain file-name pattern matches at the first (deepest) try.
                key = "/".join(parts[i - depth : i])
                if key in keys:
                    rest = "/".join(parts[i:])
                    ok = any(fnmatch(rest, p) if "/" in p else ("/" not in rest and fnmatch(rest, p)) for p in patterns)
                    if ok:
                        out.setdefault(keys[key], []).append(item)
                    break
        for files in out.values():
            files.sort(key=lambda f: str(f.get("path", "")))
        return out

    def _expand_partitioned_paths(
        self,
        base_path: str,
        partition_cfg,
        *,
        override_start: Optional[str] = None,
        override_end: Optional[str] = None,
    ) -> Optional[List[Dict[str, Any]]]:
        """
        Expand a base landing path into date-partitioned sub-paths using strftime.

        Instead of globbing the entire landing directory, only scans the
        directories for [today - lookback_days ... today] (or start_date..end_date).

        Supports sub-daily partitions (hourly via ``%H``, minute via ``%M``).
        When the format string contains ``%H`` or ``%M``, iteration switches
        from ``date`` to ``datetime`` with the appropriate step size so every
        partition slot is enumerated.

        Args:
            base_path: Base source path (e.g. "/Volumes/.../events").
            partition_cfg: SourcePartition config with format, lookback_days, etc.
            override_start: Reprocessing start date (YYYY-MM-DD) — overrides partition config.
            override_end: Reprocessing end date (YYYY-MM-DD) — overrides partition config.

        Returns:
            List of {path, mtime} dicts for all files found across partitions.
        """
        from datetime import date, datetime, timedelta

        # Reprocessing dates take precedence over partition config dates
        eff_start = override_start or partition_cfg.start_date
        eff_end = override_end or partition_cfg.end_date

        fmt = partition_cfg.format

        # Detect sub-daily partition granularity from the format string.
        # %H → hourly, %M → minute-level.  When present we iterate with
        # datetime objects instead of date objects so strftime resolves
        # the hour/minute tokens correctly.
        _has_hour = "%H" in fmt
        _has_minute = "%M" in fmt
        _sub_daily = _has_hour or _has_minute

        if _sub_daily:
            # Use datetime for sub-daily iteration
            if _has_minute:
                step = timedelta(minutes=1)
            else:
                step = timedelta(hours=1)

            if eff_start and eff_end:
                start_dt = datetime.fromisoformat(eff_start)
                end_dt = datetime.fromisoformat(eff_end)
            elif eff_start:
                start_dt = datetime.fromisoformat(eff_start)
                end_dt = datetime.now(timezone.utc).replace(tzinfo=None)
            elif eff_end:
                end_dt = datetime.fromisoformat(eff_end)
                start_dt = end_dt - timedelta(days=partition_cfg.lookback_days or 30)
            else:
                end_dt = datetime.now(timezone.utc).replace(tzinfo=None)
                start_dt = end_dt - timedelta(days=partition_cfg.lookback_days or 30)

            # Ensure we cover the full day range: snap start to midnight,
            # snap end to end-of-day (23:59) so all hours are scanned.
            start_dt = start_dt.replace(hour=0, minute=0, second=0, microsecond=0)
            end_dt = end_dt.replace(hour=23, minute=59, second=59, microsecond=0)
        else:
            step = timedelta(days=1)
            # Day-level iteration uses date objects
            if eff_start and eff_end:
                start_dt = datetime.combine(date.fromisoformat(eff_start), datetime.min.time())
                end_dt = datetime.combine(date.fromisoformat(eff_end), datetime.min.time())
            elif eff_start:
                start_dt = datetime.combine(date.fromisoformat(eff_start), datetime.min.time())
                end_dt = datetime.combine(datetime.now(timezone.utc).date(), datetime.min.time())
            elif eff_end:
                end_dt = datetime.combine(date.fromisoformat(eff_end), datetime.min.time())
                start_dt = end_dt - timedelta(days=partition_cfg.lookback_days or 30)
            else:
                end_dt = datetime.combine(datetime.now(timezone.utc).date(), datetime.min.time())
                start_dt = end_dt - timedelta(days=partition_cfg.lookback_days or 30)

        # The partition directories go between the base and the file glob, so strip every
        # trailing glob segment from the path: ".../events/*.json" and ".../events/**/*.json"
        # both give base ".../events". A `**` left in the base scanned ".../events/**/y_2026/..."
        # and matched nothing (LakeBank on Fabric, 2026-12-07).
        # Split on either separator: a local Windows path arrives with backslashes.
        base_clean = str(base_path).rstrip("/\\")
        path_glob = None
        while True:
            cut = max(base_clean.rfind("/"), base_clean.rfind("\\"))
            seg = base_clean[cut + 1 :]
            if cut <= 0 or not any(ch in seg for ch in "*?["):
                break
            base_clean = base_clean[:cut]
            if path_glob is None and seg != "**":
                path_glob = seg  # the last segment: the file glob, e.g. "*.jpg"

        # File pattern: partition.file_pattern, else the path's own glob, else one derived from
        # source.format. The path's glob must win over the derived one: format `image` derives
        # "*.image", which never matches the ".jpg" files the path names.
        # A document path ending in a bare "*" names no file type either: the format does.
        _src_fmt = str(getattr(getattr(self.contract, "source", None), "format", None) or "").lower()
        if path_glob == "*" and _src_fmt in self._DOCUMENT_SOURCE_FORMATS:
            path_glob = None
        file_pattern = partition_cfg.file_pattern or path_glob
        file_patterns = [file_pattern] if file_pattern else self._partition_file_globs()

        all_files: List[Dict[str, Any]] = []
        seen_dirs: set = set()  # Deduplicate when step < 1 day but format has no hour token
        # Partition-presence bookkeeping — populated from the SAME enumeration
        # and the SAME glob results used for ingestion. No second traversal of
        # storage happens for telemetry.
        present_keys: List[str] = []
        missing_keys: List[str] = []
        # ONE storage listing for the whole window, then every partition slot is matched in memory.
        # Listing slot by slot cost one call per hour (per MINUTE for %M) from the watermark to
        # now: an incremental hourly run on GCS ran past Dataproc's 1-hour batch limit, while the
        # first (full) load, one recursive listing, took minutes (LakeWell, 2026-12-10).
        slot_keys: List[str] = []
        current = start_dt
        while current <= end_dt:
            key = current.strftime(fmt)
            if key not in seen_dirs:
                seen_dirs.add(key)
                slot_keys.append(key)
            current += step
        files_by_slot = self._files_by_partition(base_clean, slot_keys, file_patterns)

        for partition_dir in slot_keys:
            files = files_by_slot.get(partition_dir, [])
            if files:
                all_files.extend(files)
                present_keys.append(partition_dir)
            else:
                # A partition directory that EXISTS but contains no matching
                # files counts as MISSING for presence purposes: an empty
                # folder is not a delivery, and it is indistinguishable from
                # an absent one to every downstream consumer.
                # (The spec flags "present but empty" as an open question at
                # the *dataset* level — §9. At the *partition* level we take
                # the decision here and state it: no files == absent.)
                missing_keys.append(partition_dir)

        _range_days = (end_dt - start_dt).days + 1
        if all_files:
            logger.info(
                f"Date-partitioned scan: {len(all_files)} files found "
                f"across {len(seen_dirs)} partitions ({start_dt.date()} to {end_dt.date()})"
            )
        else:
            logger.info(
                f"Date-partitioned scan: no files found in "
                f"{len(seen_dirs)} partitions ({start_dt.date()} to {end_dt.date()})"
            )
            self._source_discrepancy = self._unmatched_partition_files(base_clean, seen_dirs, file_patterns)

        # ── Partition-presence telemetry ────────────────────────────────────
        # Non-essential observability: it must never break an ingest. Same
        # degradation precedent as execution-context capture in _build_report()
        # ("never let context capture break the pipeline") — swallow, degrade to
        # emitting nothing, and carry on.
        try:
            self._partition_presence = self._build_partition_presence(
                fmt=fmt,
                grain=("minute" if _has_minute else "hour" if _has_hour else "day"),
                window_start=start_dt,
                window_end=end_dt,
                present_keys=present_keys,
                missing_keys=missing_keys,
            )
        except Exception as e:
            self._partition_presence = None
            logger.debug(f"Partition-presence telemetry skipped: {e}")

        return all_files if all_files else []

    # Cap for the partition key lists carried in telemetry. A year of missing
    # hours is 8,760 keys; `missing_count` always reports the true total and
    # `missing_truncated` says whether the list itself was cut.
    _PARTITION_KEY_LIST_CAP = 100

    def _build_partition_presence(
        self,
        *,
        fmt: str,
        grain: str,
        window_start,
        window_end,
        present_keys: List[str],
        missing_keys: List[str],
    ) -> Dict[str, Any]:
        """Assemble the partition-presence telemetry payload.

        Keys are the rendered partition paths RELATIVE to the landing root —
        no absolute path, no host, no credentials.
        """
        cap = self._PARTITION_KEY_LIST_CAP
        missing_total = len(missing_keys)
        return {
            "grain": grain,
            "format": fmt,
            "window_start": window_start.isoformat(),
            "window_end": window_end.isoformat(),
            "expected_count": len(present_keys) + missing_total,
            "present_keys": list(present_keys[:cap]),
            "missing_keys": list(missing_keys[:cap]),
            "missing_count": missing_total,
            "missing_truncated": missing_total > cap,
        }

    def _reprocess_skips_row_count(self) -> bool:
        """A reprocess longer than ``row_count.skip_reprocess_days`` is not one run's volume."""
        if not getattr(self, "_is_reprocess", False):
            return False
        cfg = getattr(getattr(self.contract, "service_levels", None), "row_count", None)
        try:
            start = datetime.fromisoformat(str(self._reprocess_from)[:10])
            end = datetime.fromisoformat(str(self._reprocess_to)[:10]) if self._reprocess_to else datetime.now()
            return (end - start).days + 1 > int(getattr(cfg, "skip_reprocess_days", 3))
        except (AttributeError, TypeError, ValueError):
            return True

    def _refuse_ignored_settings(self) -> None:
        """Stop before reading when the contract has a setting a run would ignore: a check that
        never runs, or a value that is never masked. ``LAKELOGIC_ON_CONTRACT_MISTAKE=warn``
        reports it and carries on, as every release before 2026-12-26 did without saying so.
        ``strict`` also stops on a key OLC does not define, which is otherwise a warning."""
        if getattr(self, "_settings_checked", False):
            return
        self._settings_checked = True
        from lakelogic.core.contract_mistakes import alerts_never_sent, as_authored, contract_mistakes, unknown_keys

        try:
            # As written: the parsed contract has already dropped the keys it does not know.
            raw = getattr(self, "_contract_as_written", None)
            found = contract_mistakes(raw or self.contract.model_dump(exclude_unset=True, by_alias=True))
        except AttributeError:  # a stand-in contract, not a model
            return
        mode = os.environ.get("LAKELOGIC_ON_CONTRACT_MISTAKE", "fail").strip().lower()
        unknown = unknown_keys(as_authored(raw))
        if mode == "strict":
            found, unknown = [*found, *unknown], []
        self._contract_warnings = [*(found if mode == "warn" else []), *unknown]
        if unknown:
            more = f" (and {len(unknown) - 5} more)" if len(unknown) > 5 else ""
            logger.warning(
                f"The contract has {len(unknown)} key(s) that OLC does not define. `lakelogic validate` refuses them:\n"
                + "\n".join(f"  - {e}" for e in unknown[:5])
                + more
            )
        silent = alerts_never_sent(raw or self.contract.model_dump(exclude_unset=True, by_alias=True))
        if silent:
            self._contract_warnings += silent
            logger.warning("An alert in the contract would never be sent:\n" + "\n".join(f"  - {s}" for s in silent))
        names = self._undefined_concepts(raw)
        if names:
            self._contract_warnings += names
            logger.warning(
                "The contract names a concept that nothing defines:\n" + "\n".join(f"  - {n}" for n in names)
            )
        if not found:
            return
        text = "The contract has settings that would be ignored:\n" + "\n".join(f"  - {e}" for e in found)
        if mode == "warn":
            logger.warning(text)
            return
        raise ValueError(text)

    def _undefined_concepts(self, raw: Any) -> List[str]:
        """Concept names no ``_domain.yaml`` defines. Told, never refused, in every mode."""
        from lakelogic.core.concept_names import warnings_for

        path = (
            getattr(self, "_explicit_contract_path", None)
            or (raw.get("__file__") if isinstance(raw, dict) else None)
            or getattr(self.contract, "_contract_path", None)
        )
        return warnings_for(raw, path)

    @staticmethod
    def _without_file_tag(df: Any) -> Any:
        """``df`` without the internal ``_source_file`` column, on any engine."""
        if df is None or "_source_file" not in _column_names(df):
            return df
        if type(df).__module__.startswith("duckdb"):
            return df.project("* EXCLUDE (_source_file)")
        if type(df).__module__.startswith("pandas"):
            return df.drop(columns=["_source_file"])
        return df.drop("_source_file")

    def _appends(self) -> bool:
        mat = getattr(self.contract, "materialization", None)
        return bool(mat) and str(getattr(mat, "strategy", "") or "append").lower() == "append"

    def _note_files_for_next_run(self, source_files, reprocess_from, reprocess_to) -> None:
        """Log the files this reprocess read that no ordinary run has loaded yet, with its window.

        A corrected file is newer than the last load, so the next ordinary run reads it too, and
        an append table got the reprocessed days twice (7 rows became 10, 2026-12-26)."""
        if not self._appends() or not (reprocess_from or reprocess_to):
            return
        watermark = self._get_last_source_watermark()
        files = [
            [str(f["path"]), f.get("mtime") or 0]
            for f in source_files
            if f.get("path") and (watermark is None or (f.get("mtime") or 0) > watermark)
        ]
        if files:
            self._reprocess_files = {
                "files": files,
                "from": str(reprocess_from) if reprocess_from else None,
                "to": str(reprocess_to) if reprocess_to else None,
                "column": self._resolve_reprocess_date_column(ignore_target_column=True),
            }

    def _files_a_reprocess_loaded(self, source_files) -> List[Dict[str, Any]]:
        """The reprocess windows that already took rows from files this ordinary run is to read."""
        if not source_files or not self._appends():
            return []
        from lakelogic.core.run_log import recent_reprocess_files

        now = {_same_file(f.get("path")): f.get("mtime") or 0 for f in source_files}
        found = []
        for entry in recent_reprocess_files(
            self.contract, self._run_log_dataset(), self._resolved_data_layer, self.engine_name
        ):
            # Changed since the reprocess: a newer correction, which this run must load.
            same = [p for p, m in entry.get("files") or [] if abs(now.get(_same_file(p), -9) - float(m)) < 0.001]
            if same:
                found.append({**entry, "files": same})
        return found

    def _without_reprocessed_rows(self, df: Any) -> Any:
        """``df`` without the rows a reprocess has already loaded from the same files."""
        columns = list(df.columns)
        if "_source_file" not in columns:
            logger.warning(
                "Files loaded by an earlier reprocess are read again by this run, and this format does not say "
                "which row came from which file: check the reprocessed days for repeated rows."
            )
            return df
        for entry in self._reloaded_files:
            if entry["column"] not in columns:
                continue
            known = {_same_file(p) for p in entry["files"]}
            origin = self._unpacked_origin
            if hasattr(df, "sparkSession"):
                from pyspark.sql import functions as F

                tags = [r[0] for r in df.select("_source_file").distinct().collect()]
                tags = [t for t in tags if t and _same_file(t) in known]
                window = self._spark_window(entry["column"], entry.get("from"), entry.get("to"))
                taken = F.col("_source_file").isin(tags) & window
                df = df.filter(~F.coalesce(taken, F.lit(False)))
                continue
            import polars as pl

            tags = [t for t in df["_source_file"].unique().to_list() if _same_file(origin.get(t, t)) in known]
            numbered = df.with_row_index("__ll_row")
            taken = self._apply_reprocess_date_filter(
                numbered.filter(pl.col("_source_file").is_in(tags)), entry.get("from"), entry.get("to"), entry["column"]
            )
            df = numbered.join(taken.select("__ll_row"), on="__ll_row", how="anti").sort("__ll_row").drop("__ll_row")
        return df

    def _get_last_source_watermark(self) -> Optional[float]:
        """
        Fetch the last max_source_mtime for this contract/stage from run logs.
        Uses dataset (target table name) + data_layer for precise filtering.
        """
        try:
            from lakelogic.core.run_log import get_last_run_watermark
        except Exception:
            return None
        contract_title = self.contract.info.title if self.contract.info else (self.contract.dataset or "unknown")
        stage = self.stage or "default"

        # Resolve dataset (target table name) and data_layer for precise filtering
        mat = getattr(self.contract, "materialization", None)
        _target_path = ""
        if mat:
            _target_path = getattr(mat, "target_path", "") or getattr(mat, "path", "") or ""
        dataset = None
        getattr(self.contract, "metadata", {}) or {}
        info = getattr(self.contract, "info", None)

        if str(_target_path).startswith("table:"):
            _table_full = str(_target_path)[len("table:") :]
            dataset = _table_full.split(".")[-1] if "." in _table_full else _table_full
        else:
            _info_table = getattr(info, "table_name", None) if info else None
            dataset = _info_table or getattr(self.contract, "dataset", None) or (info.title if info else None)
        data_layer = self._resolved_data_layer

        watermark = get_last_run_watermark(
            self.contract,
            contract_title,
            stage,
            engine_name=self.engine_name,
            dataset=dataset,
            data_layer=data_layer,
        )
        # A stored 0 (1970-01-01) is an unreported file time, not a watermark: older Core
        # recorded it on S3 and the next run listed every hourly folder since 1970.
        if watermark is not None and watermark <= 0:
            return None
        return watermark

    def _resolve_empty_source_behavior(self) -> str:
        """Decide whether an empty source resolves to a benign skip or a hard fail.

        Default policy:
          - load_mode in {incremental, cdc} → skip   (empty ticks are normal)
          - load_mode == full / one-shot    → fail   (empty reload is anomalous)

        A contract may override either way via `source.empty_behavior: skip|fail`.
        Sustained absence is the freshness-SLO check's responsibility, not the
        per-run executor's — failing here just generates noise that Zeus has to
        re-diagnose every tick.
        """
        src = getattr(self.contract, "source", None)
        override = getattr(src, "empty_behavior", None) if src else None
        if override in ("skip", "fail"):
            return override
        load_mode = (getattr(src, "load_mode", "full") or "full").lower()
        return "skip" if load_mode in ("incremental", "cdc") else "fail"

    def _handle_empty_source(self, path: str, reason: str) -> Optional["ValidationResult"]:
        """Apply the empty-source policy and return an empty ValidationResult
        when the policy is `skip`, or None when the caller should raise.

        `reason` is included in the INFO log for operator context (e.g.
        "Glob pattern matched 0 files", "Path not found").
        """
        behavior = self._resolve_empty_source_behavior()
        if behavior == "fail":
            return None
        logger.info(
            f"📭 {reason}: {path}. Treating as no_new_data "
            f"(source.empty_behavior={behavior}, load_mode="
            f"{getattr(self.contract.source, 'load_mode', 'full')}). "
            "Run log will record status=no_new_data; freshness SLO catches "
            "prolonged absence."
        )
        self._write_empty_run_log("no_new_data")
        self._run_log_already_written = True
        return ValidationResult(self._empty_frame(), self._empty_frame(), self._empty_frame())

    def _quarantine_row_count(self) -> Optional[int]:
        """Rows in this contract's quarantine table now, or None when it cannot be counted."""
        try:
            q = getattr(self.contract, "quarantine", None)
            target = str(getattr(q, "target", "") or "")
            if not target:
                return None
            from pyspark.sql import SparkSession

            name = target.removeprefix("table:").strip()
            return SparkSession.builder.getOrCreate().table(name).count()
        except Exception:  # noqa: BLE001 - a table not created yet, or not a table target
            return 0 if getattr(getattr(self.contract, "quarantine", None), "target", None) else None

    def _pin_stream_run_id(self) -> None:
        """One run id for the whole stream run, set on the DRIVER before the query starts.

        ``run()`` keeps a preset id, and foreachBatch carries this processor (and the id) to
        the micro-batch, so every row the run writes is stamped with an id the driver knows.
        Without it each micro-batch made its own id in its own process (serverless), and the
        driver could not find the run's rows to count them (Databricks, 2026-10-27).
        """
        from uuid import uuid4 as _uuid4

        self.last_run_id = str(_uuid4())

    def _rows_with_run_id(self, target: Any) -> Optional[int]:
        """Rows in ``target`` (``table:<name>`` or a Delta path) stamped with this run's id, or
        None when not countable."""
        target = str(target or "").strip()
        if not target or not self.last_run_id:
            return None
        try:
            from pyspark.sql import SparkSession
            from pyspark.sql import functions as F

            from lakelogic.core.constants import META_RUN_ID

            spark = SparkSession.builder.getOrCreate()
            if target.startswith("table:"):
                df = spark.table(target.removeprefix("table:").strip())
            elif "/" in target or "\\" in target:
                df = spark.read.format("delta").load(target)
            else:
                df = spark.table(target)
            if META_RUN_ID not in df.columns:
                return None
            return df.where(F.col(META_RUN_ID) == self.last_run_id).count()
        except Exception:  # noqa: BLE001 - not created (nothing written) or not a table target
            return None

    def _stamped_stream_counts(self) -> Optional[Dict[str, Any]]:
        """The run's totals counted in the tables it wrote, by run id — the same on every compute.

        Good = target rows with this run's id (a merge's updated rows carry the new id too);
        bad = quarantine rows with it. None when the target cannot be counted this way.
        """
        # Where the run wrote: the same resolution the write itself uses (target_path, else the
        # environment's server path), not a `target` field contracts do not carry (2026-10-27).
        try:
            from lakelogic.core.materialization import _resolve_target

            resolved, _fmt = _resolve_target(self.contract)
        except Exception:  # noqa: BLE001
            resolved = None
        good = self._rows_with_run_id(resolved)
        if good is None:
            return None
        q = getattr(self.contract, "quarantine", None)
        q_target = getattr(q, "target", None)
        bad = self._rows_with_run_id(q_target) if q_target else 0
        bad = bad or 0
        return {
            "batches": 1 if (good or bad) else 0,
            "source_count": good + bad,
            "good_count": good,
            "bad_count": bad,
            "superseded_count": None,
            "counted_by": "run_id",
        }

    def _spark_stream_summary(self, sink: Any, query: Any, q_before: Optional[int]) -> Optional[Dict[str, Any]]:
        """The run's totals measured on the DRIVER, when the sink could not keep them.

        On serverless (Spark Connect) foreachBatch runs in a separate Python process, so the
        sink's per-batch tallies stay there and the driver read 0 batches: a stream that loaded
        288 rows reported none (Databricks, 2026-10-27). The query's progress carries each
        micro-batch's input rows; the quarantine table's growth carries the bad ones. Rows a
        merge superseded are not observable here, so that count is left unknown, not 0.
        """
        if getattr(sink, "batches", None):
            return None  # the sink kept its own tallies (classic compute, local Spark)
        recorded = sink.driver_totals() if hasattr(sink, "driver_totals") else None
        if recorded and recorded.get("batches"):
            return recorded  # each micro-batch wrote its counts beside the checkpoint
        # The batch-counts file can be missing (the micro-batch's write failed where the job
        # cannot show it: a run loaded 8 rows and logged 0, 2026-10-27). Count what the run
        # wrote instead, by its run id.
        stamped = self._stamped_stream_counts()
        if stamped and stamped["source_count"]:
            return stamped
        try:
            progress = [p for p in (query.recentProgress or []) if p]
        except Exception:  # noqa: BLE001
            return None

        def _input_rows(p: Any) -> int:
            # Spark Connect hands progress back as JSON TEXT; classic Spark as dicts or objects.
            if isinstance(p, str):
                import json as _json

                try:
                    p = _json.loads(p)
                except ValueError:
                    return 0
            if isinstance(p, dict):
                return int(p.get("numInputRows") or 0)
            return int(getattr(p, "numInputRows", 0) or 0)

        rows = [_input_rows(p) for p in progress]
        source = sum(rows)
        q_after = self._quarantine_row_count()
        bad = (q_after - q_before) if (q_after is not None and q_before is not None) else None
        return {
            "batches": sum(1 for n in rows if n),
            "source_count": source,
            # Quarantine growth beyond the rows read means the progress missed rows: unknown.
            "good_count": (source - bad) if (bad is not None and bad <= source) else None,
            "bad_count": bad,
            "superseded_count": None,
        }

    def _write_stream_run_log(self, summary: Dict[str, Any]) -> None:
        """One run-log row for a stream run, with its totals.

        Each micro-batch is validated and written inside the sink, so the batch path that writes
        the run log was never reached: a streaming bronze or silver loaded and quarantined rows
        and the run log said nothing, so freshness and quarantine could not be seen (Databricks,
        2026-10-27). A run that found no new events is ``no_new_data``, as for files.
        """
        # The runner writes a row of its own unless told this one is it (it wrote a second,
        # all-zero "succeeded" row beside every stream run, 2026-10-27).
        self._run_log_already_written = True
        source = int(summary.get("source_count") or 0)
        if not summary.get("batches") or source == 0:
            self._write_empty_run_log("no_new_data")
            return
        try:
            title = self.contract.info.title if self.contract.info else (self.contract.dataset or "unknown")

            def _n(key):
                v = summary.get(key)
                return None if v is None else int(v)

            good, bad, dup = _n("good_count"), _n("bad_count"), _n("superseded_count")
            total = (good + bad) if good is not None and bad is not None else source
            counts = {
                "source": source,
                "total": total,
                "good": good,
                "quarantined": bad,
                "deduplicated": dup,  # None = not observable on this compute, never a false 0
                "quarantine_ratio": (bad / total) if (bad is not None and total) else None,
            }
            report = self._build_report(title, counts)
            # The status a batch run gets for the same counts: every row kept, or some quarantined
            # (stream rows were written with no status at all, 2026-10-27).
            report["status"] = "partial" if (bad or 0) > 0 else "succeeded"
            report.setdefault("stage", "succeeded")
            self.last_report = report
            write_run_log(report, self.contract, engine_name=self.engine_name, run_log_mode=self._run_log_mode)
        except Exception as e:  # noqa: BLE001 - reporting never fails the load that already happened
            logger.warning(f"Could not write the stream run log: {e}")

    def _mask_quarantine(self, engine: Any, bad_df: Any, user_groups: Any, pii_fields: list) -> Any:
        """Mask quarantined rows as the good rows are masked.

        Quarantine kept the raw values of every field the contract declared personal, so a
        `masking` rule protected the table and leaked through the rejects (fresh-agent test,
        2026-11-18). A rejected row can hold a value the strategy cannot take (it failed its
        type), so when masking the rejects fails, those columns are BLANKED rather than
        written raw - fail closed, the rule the good rows already follow."""
        if bad_df is None or not self._compute_counts_safe_len(bad_df):
            return bad_df
        try:
            return engine.apply(bad_df, user_groups=user_groups)
        except Exception as exc:
            names = [f.name for f in pii_fields if f.name in list(getattr(bad_df, "columns", []))]
            logger.warning(f"Masking quarantined rows failed ({exc}); blanking {', '.join(names)} in quarantine.")
            try:
                import polars as pl

                if isinstance(bad_df, pl.DataFrame):
                    return bad_df.with_columns([pl.lit(None, dtype=pl.Utf8).alias(n) for n in names])
            except ImportError:
                pass
            if hasattr(bad_df, "withColumn"):  # Spark
                from pyspark.sql import functions as F

                for n in names:
                    bad_df = bad_df.withColumn(n, F.lit(None).cast("string"))
                return bad_df
            if hasattr(bad_df, "assign"):  # pandas
                return bad_df.assign(**{n: None for n in names})
            raise RuntimeError(
                f"Could not mask or blank personal fields in quarantined rows: {', '.join(names)}"
            ) from exc

    @staticmethod
    def _compute_counts_safe_len(df: Any) -> int:
        """Row count of a frame, 1 when it cannot be counted cheaply (so it is still masked)."""
        try:
            if hasattr(df, "sparkSession"):
                return 1
            return len(df)
        except Exception:
            return 1

    def _without_absent_columns_for_merge(self, good_df: Any) -> Any:
        """A ``format: database`` merge updates every column it is given. A declared column the
        batch did not carry is filled with NULL during validation, so the merge overwrote the
        stored values with NULL (data loss, 2026-11-19). Leave those columns out of the merge:
        matched rows keep their values and new rows get NULL, as an insert would."""
        mat = getattr(self.contract, "materialization", None)
        if (getattr(mat, "format", None) or "").lower() not in ("database", "delta"):
            return good_df
        if (getattr(mat, "strategy", None) or "").lower() not in ("merge", "upsert"):
            return good_df
        last = getattr(self, "last_result", None)
        if last is None or good_df is not last.good:
            return good_df  # a frame the caller built: its columns are what the caller means
        drift = getattr(self.adapter, "schema_drift", None) or {}
        keys = {str(k) for k in (self.contract.primary_key or [])}
        columns = getattr(good_df, "columns", [])
        absent = [c for c in drift.get("missing_fields") or [] if c not in keys and c in columns]
        if absent:
            logger.warning(f"The batch has no {absent}: the merge leaves those columns as they are in the table.")
        absent += [c for c in getattr(self, "_soft_delete_absent", []) if c in columns and c not in absent]
        if not absent:
            return good_df
        return good_df.drop(*absent) if hasattr(good_df, "sparkSession") else good_df.drop(absent)

    def _with_row_keys(self, frame: Any) -> Tuple[Any, Optional[str]]:
        """Key each rejected row by its own content, for a batch with no file fingerprint and no
        caller ``batch_key`` (a DataFrame run): a re-sent reject replaces itself instead of
        piling up (SYM0042: 13, 26, 39 rows), even when the rest of the reject set changed
        (one key for the whole set appended it again; 2026-11-19). Ignores the columns that
        differ per run (LakeLogic's own and lineage stamps). Quarantine only: two identical
        TARGET batches may both be wanted, two identical rejects are one.
        Returns ``(frame, batch_key)``; ``(frame, None)`` when it cannot key the rows."""
        try:
            import hashlib

            import polars as pl

            from lakelogic.core.db_writer import BATCH_KEY_COLUMN, ROW_KEYS

            if not isinstance(frame, pl.DataFrame) or not frame.height:
                return frame, None
            skip = set(self.adapter._lineage_columns()) if hasattr(self.adapter, "_lineage_columns") else set()
            cols = [
                c
                for c in frame.columns
                if not c.startswith("_lakelogic")
                and c not in skip
                and c not in ("quarantine_state", "quarantine_reprocessed")
            ]
            if not cols:
                return frame, None
            # Not Polars' hash_rows: its values change between Polars versions, and these are stored.
            names = repr(cols)
            keys = [
                "row-" + hashlib.sha256((names + repr(row)).encode("utf-8", "surrogatepass")).hexdigest()[:24]
                for row in frame.select(cols).iter_rows()
            ]
            return frame.with_columns(pl.Series(BATCH_KEY_COLUMN, keys, dtype=pl.Utf8)), ROW_KEYS
        except Exception as exc:  # noqa: BLE001 - no key just means a plain append
            logger.warning(f"Could not key the rejected rows; a re-run may save them again: {exc}")
            return frame, None

    def _batch_fingerprint(self) -> Optional[str]:
        """A stable key for the files this run read (path, size, modified time), or None when it
        read no files (a DataFrame passed in). Same files -> same key on a retry."""
        import hashlib
        import os as _os

        parts = []
        files = getattr(self, "_source_files", None) or []
        if not files and getattr(self, "_fingerprint_files", None):
            files = self._fingerprint_files
        for f in files:
            path = f.get("path") if isinstance(f, dict) else None
            if not path:
                continue
            try:
                st = _os.stat(path)
                parts.append(f"{path}|{st.st_size}|{int(st.st_mtime)}")
            except OSError:
                parts.append(str(path))
        if not parts:
            return None
        return hashlib.sha256("|".join(sorted(parts)).encode()).hexdigest()[:24]

    def _configures_run_log(self) -> bool:
        """Whether the contract names somewhere for a run log (a file, a folder or a table)."""
        metadata = getattr(self.contract, "metadata", None) or {}
        return any(metadata.get(k) for k in ("run_log_path", "run_log_dir", "run_log_table"))

    def write_run_log(self) -> Optional[Any]:
        """Write the last run's log where the contract's ``metadata`` says (a JSON folder/file, a
        table, or a database via ``run_log_backend: dlt``). Returns where it went, or None when
        the contract configures no run log.

        Explicit, not automatic: a batch ``run()`` never wrote one (fresh-agent test,
        2026-11-18), but generated pipelines call ``write_run_log`` themselves after ``run()``,
        so writing inside ``run()`` logged every run twice. ``lakelogic run`` calls this."""
        if self.last_report is None or not self._configures_run_log():
            return None
        return write_run_log(
            self.last_report, self.contract, engine_name=self.engine_name, run_log_mode=self._run_log_mode
        )

    def _write_empty_run_log(self, stage: str = "no_new_data") -> None:
        """Write a minimal run log entry for runs that found no new data.

        This ensures the run_log table always has a record of the pipeline
        attempt, even when there were no new files to process.
        """
        try:
            contract_title = self.contract.info.title if self.contract.info else (self.contract.dataset or "unknown")
            empty_counts = {"source": 0, "total": 0, "good": 0, "quarantined": 0, "quarantine_ratio": None}
            report = self._build_report(contract_title, empty_counts)
            # Override stage to indicate no new data (don't affect watermark)
            report["stage"] = stage
            report["status"] = stage  # e.g. "no_new_data"
            report["max_source_mtime"] = None
            # Files landed but the source's glob matched none of them: still no_new_data (the
            # watermark must not move), but the reason is recorded where the run log is read.
            _discrepancy = getattr(self, "_source_discrepancy", None)
            if _discrepancy:
                report["error_message"] = _discrepancy
            self.last_report = report
            write_run_log(report, self.contract, engine_name=self.engine_name, run_log_mode=self._run_log_mode)
        except Exception as e:
            logger.debug(f"Could not write empty run log: {e}")

    def _empty_frame(self) -> Any:
        """
        Return an empty frame suitable for the current engine.
        """
        if self.engine_name in ("polars", "duckdb"):
            # DuckDB runs return Polars frames (DuckDBAdapter._to_output_df), so its "no new data"
            # result must too — it was a bare list, which broke callers only when nothing was new.
            try:
                import polars as pl

                return pl.DataFrame()
            except Exception:
                return []
        if self.engine_name == "spark":  # pragma: no cover
            try:
                from pyspark.sql import SparkSession
                from pyspark.sql.types import StructType

                return SparkSession.builder.getOrCreate().createDataFrame([], schema=StructType([]))
            except Exception:
                return []
        return []

    def _is_uri_path(self, path: str) -> bool:
        r"""
        Check if a path is a URI (abfss://, s3://, gs://, file://, etc.).
        Also handles URIs that have been Windows-formatted (abfss:\) by pathlib.Path.
        """
        # Delegates to centralized lakelogic.core.paths module
        from lakelogic.core.paths import is_uri_path

        return is_uri_path(str(path))

    def _spark_read_file_source(self, spark: Any, fmt: str, file_paths: Optional[List[str]], path: str) -> Any:
        """The Spark read for landing formats Spark cannot read natively, else None.

        * ``fixed_width`` — native and distributed (``read.text`` + ``substring``), including the
          record-length check and per-file header/trailer skipping. Non-UTF-8 encodings and
          files with no line breaks are read on the driver.
        * ``avro`` — native ``format("avro")``; without the spark-avro package, the driver.
        * ``xml``, Excel, ``.zip`` and CSV settings Spark has no option for (``skip_rows``,
          several ``null_values``) — read on the DRIVER with the shared readers, then turned
          into a Spark DataFrame. Right for landing files of normal size; a multi-GB XML or
          zip is better landed as Parquet first.
        ``.gz`` CSV/JSON/text is left to Spark, which decompresses it natively.
        """
        src = getattr(self.contract, "source", None)
        opts = dict(getattr(src, "options", None) or {})
        fields = getattr(getattr(self.contract, "model", None), "fields", None) or []
        paths = list(file_paths or [path])
        low = [str(p).lower() for p in paths]
        fmt = (fmt or "").lower()

        if (fmt == "iceberg" or getattr(src, "type", None) == "iceberg") and _is_iceberg_table_dir(path):
            # Spark reads Iceberg only with the Iceberg runtime on its classpath (Databricks has
            # it; a local or plain Spark does not, and failed with DATA_SOURCE_NOT_FOUND). A local
            # table directory is then read on the driver with the reader Polars and DuckDB use.
            try:
                return spark.read.format("iceberg").load(path)
            except Exception as exc:  # noqa: BLE001 - only the missing reader is expected here
                logger.info(f"Spark has no Iceberg reader ({type(exc).__name__}); reading {path} on the driver")
                return spark.createDataFrame(_read_iceberg_table_dir(path).to_pandas())

        driver = (
            any(p.endswith(".zip") for p in low)
            or fmt in ("xml", "xlsx", "xls", "excel")
            or any(p.endswith((".xml", ".xlsx", ".xls", ".xml.gz", ".avro.gz")) for p in low)
            or (fmt == "csv" and (opts.get("skip_rows") or len(opts.get("null_values") or []) > 1))
            or (fmt == "fixed_width" and not self._spark_fixed_width_native(paths, opts))
        )
        if driver:
            return self._spark_read_on_driver(spark, fmt, paths, opts, fields)
        for gz in [p for p in paths if str(p).lower().endswith(".gz")][:1]:
            # Spark decompresses .gz lazily and fails at collect time with a bare Java error;
            # check the gzip header up front so the message says what is wrong.
            try:
                if self._is_uri_path(str(gz)):
                    import fsspec

                    with fsspec.open(gz, "rb", **self._get_cloud_storage_options(gz)) as fh:
                        magic = fh.read(2)
                else:
                    with open(gz, "rb") as fh:
                        magic = fh.read(2)
            except Exception:
                magic = _GZIP_MAGIC
            if magic != _GZIP_MAGIC:
                raise ValueError(f"{gz} is named .gz but is not a gzip file (it does not start with the gzip header).")
        if fmt in ("csv", "fixed_width") and not any(p.endswith(".gz") for p in low):
            probe = str(paths[0])
            opener = None
            if self._is_uri_path(probe):
                import fsspec

                opener = lambda p: fsspec.open(p, "rb", **self._get_cloud_storage_options(p))  # noqa: E731
            bad = _first_bytes_are_text(probe, str(opts.get("encoding") or "utf-8"), opener)
            if bad:
                raise ValueError(bad)
        if fmt == "fixed_width":
            return self._spark_read_fixed_width(spark, paths, opts, fields)
        if fmt == "avro":
            try:
                return spark.read.format("avro").load(paths)
            except Exception as exc:  # spark-avro is not on the classpath of every Spark
                if "avro" not in str(exc).lower():
                    raise
                logger.warning(
                    "Spark has no Avro reader here (add org.apache.spark:spark-avro); reading the "
                    f"{len(paths)} Avro file(s) on the driver instead."
                )
                return self._spark_read_on_driver(spark, fmt, paths, opts, fields)
        return None

    def _spark_fixed_width_native(self, paths: List[str], opts: Dict[str, Any]) -> bool:
        """Whether Spark's text reader can read these fixed-width files as they are."""
        enc = str(opts.get("encoding") or "utf-8").lower().replace("-", "").replace("_", "")
        if enc not in ("utf8", "ascii", "usascii"):
            return False  # Spark's text reader decodes UTF-8 only (EBCDIC, Latin-1: driver)
        rl = opts.get("record_length")
        if not rl:
            return True
        probe = str(paths[0])
        try:
            if self._is_uri_path(probe):
                import fsspec

                with fsspec.open(probe, "rb", **self._get_cloud_storage_options(probe)) as fh:
                    head = fh.read(int(rl) + 2)
            else:
                with open(probe, "rb") as fh:
                    head = fh.read(int(rl) + 2)
        except Exception:
            return True
        # No line break within the first record: mainframe fixed-length records, split on the driver.
        return b"\n" in head or b"\r" in head or len(head) <= int(rl)

    def _spark_read_fixed_width(self, spark: Any, paths: List[str], opts: Dict[str, Any], fields: List[Any]) -> Any:
        """Fixed-width on Spark: distributed ``substring`` slicing over ``read.text``."""
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        layout = _fixed_width_layout(opts, fields)
        rl = opts.get("record_length")
        # `_metadata.file_path`, not `input_file_name()`: Unity Catalog refuses the latter
        # (UC_COMMAND_NOT_SUPPORTED), which failed every fixed-width bronze on Databricks
        # (LakeAir scheduled_flight, LakeSignal number_port, 2026-12-09).
        df = spark.read.text(paths).select("*", F.col("_metadata.file_path").alias("_source_file"))
        skip_rows, skip_footer = int(opts.get("skip_rows") or 0), int(opts.get("skip_footer") or 0)
        if skip_rows or skip_footer:
            # Header/trailer records are per FILE; line order within a file is the read order.
            df = df.withColumn("__mid", F.monotonically_increasing_id())
            w = Window.partitionBy("_source_file").orderBy("__mid")
            df = df.withColumn("__rn", F.row_number().over(w)).withColumn(
                "__cnt", F.count(F.lit(1)).over(Window.partitionBy("_source_file"))
            )
            df = df.filter((F.col("__rn") > skip_rows) & (F.col("__rn") <= F.col("__cnt") - skip_footer))
        df = df.filter(F.trim(F.col("value")) != "")
        cols = []
        for name, start, width in layout:
            e = F.substring(F.col("value"), start + 1, width)
            if opts.get("strip", True):
                e = F.trim(e)
            cols.append(F.when(F.length(e) == 0, F.lit(None)).otherwise(e).alias(name))
        if rl:
            length = F.length(F.col("value"))
            cols.append(
                F.when(
                    length != int(rl),
                    F.concat(F.lit(f"Line length mismatch: expected {int(rl)}, got "), length.cast("string")),
                )
                .otherwise(F.lit(None))
                .alias(RECORD_ERROR_COLUMN)
            )
        return df.select(*cols, "_source_file")

    def _spark_read_on_driver(
        self, spark: Any, fmt: str, paths: List[str], opts: Dict[str, Any], fields: List[Any]
    ) -> Any:
        """Read on the driver with the shared Polars readers; return a Spark DataFrame."""
        import shutil as _shutil

        import polars as pl

        local, origin = self._localize_paths(paths)
        unpacked: Dict[str, str] = {}
        try:
            if any(str(p).lower().endswith((".gz", ".zip")) for p in local):
                local, unpacked = _decompress_local(local, opts, fmt)
                structure = _archive_structure_check(local, unpacked, fmt, opts)
                if structure:
                    logger.warning(structure)
            frames = []
            for fp in local:
                frame = _polars_read_local_file(fp, fmt, opts, fields)
                where = unpacked.get(fp, fp)
                where = origin.get(where, where)
                frames.append(frame.with_columns(pl.lit(where).alias("_source_file")))
            df = pl.concat(frames, how="diagonal_relaxed") if frames else pl.DataFrame()
            logger.info(f"Spark: read {len(frames)} {fmt or 'file'} file(s) on the driver ({len(df)} rows)")
            return _polars_to_spark(spark, df)
        finally:
            for d in {os.path.dirname(t) for t in list(unpacked) + [k for k in origin]}:
                if os.path.basename(d).startswith("lakelogic_"):
                    _shutil.rmtree(d, ignore_errors=True)

    def _localize_paths(self, paths: List[str]) -> Tuple[List[str], Dict[str, str]]:
        """Cloud objects (abfss/s3/gs) copied to a temp folder; local paths unchanged.

        Returns the local paths and ``{local_copy: cloud_path}`` for provenance. Used where a
        reader needs a real file (archives, Excel, XML) — the copy is removed after the read.
        """
        import shutil as _shutil
        import tempfile

        out: List[str] = []
        origin: Dict[str, str] = {}
        tmp = None
        for p in paths:
            if not self._is_uri_path(str(p)):
                from lakelogic.pipeline.landing_lifecycle import mounted

                out.append(mounted(str(p)))
                continue
            import fsspec

            tmp = tmp or tempfile.mkdtemp(prefix="lakelogic_fetch_")
            target = os.path.join(tmp, f"{len(out):04d}_{os.path.basename(str(p).rstrip('/'))}")
            with fsspec.open(p, "rb", **self._get_cloud_storage_options(p)) as src, open(target, "wb") as dst:
                _shutil.copyfileobj(src, dst)
            out.append(target)
            origin[target] = str(p)
        return out, origin

    def _read_fixed_width_source(self, path: str) -> Any:
        """``_read_fixed_width`` with this contract's settings, for a local or cloud file.

        The settings may sit on ``source`` itself (``record_length``, ``encoding``, as most
        layout specs write them) or under ``source.options``; ``options`` wins. Cloud paths
        (abfss/s3/gs) are read through fsspec with the same credentials as other sources.
        """
        src = getattr(self.contract, "source", None)
        # Fixed-width settings live only under source.options (OLC 0.21 typed options).
        opts: Dict[str, Any] = dict(getattr(src, "options", None) or {})
        fields = getattr(getattr(self.contract, "model", None), "fields", None) or []
        data = None
        if self._is_uri_path(str(path)):
            import fsspec

            with fsspec.open(path, "rb", **self._get_cloud_storage_options(path)) as fh:
                data = fh.read()
        return _read_fixed_width(path, opts, fields=fields, data=data)

    def _get_cloud_storage_options(self, path: str) -> Dict[str, str]:
        """
        Build storage_options dict for fsspec/adlfs from environment variables.
        Supports Azure (abfss://), AWS (s3://), and GCP (gs://).

        For Azure ``abfss://container@account.dfs.core.windows.net/...`` URIs,
        adlfs automatically extracts ``account_name`` from the URL.  We therefore
        only inject ``account_name`` when it **cannot** be inferred from the URI
        (e.g. ``az://container/path``), and always pass ``account_key`` when
        available so that key-based auth works out of the box.
        """
        opts: Dict[str, str] = {}
        p = str(path).lower()
        if p.startswith("abfss://") or p.startswith("az://"):
            # Determine whether the URI already embeds the account name
            # (``abfss://container@account.dfs.core.windows.net/...``).
            netloc = p.split("//", 1)[-1].split("/", 1)[0]
            uri_has_account = "@" in netloc

            acct = os.getenv("AZURE_STORAGE_ACCOUNT_NAME") or os.getenv("AZURE_STORAGE_ACCOUNT")
            if not acct and uri_has_account:
                # Extract account name from URL: container@account.dfs.core.windows.net
                acct = netloc.split("@", 1)[-1].split(".", 1)[0]

            if acct:
                # adlfs (used by pandas) will error if account_name is passed in kwargs
                # but already present in the URI.
                # Polars (Rust object_store) *requires* account_name in kwargs when
                # using Service Principal auth, regardless of the URI format.
                if getattr(self, "engine_name", "spark") in ("polars", "duckdb") or not uri_has_account:
                    opts["account_name"] = acct

            acct_key = os.getenv("AZURE_STORAGE_ACCOUNT_KEY")
            if acct_key:
                opts["account_key"] = acct_key

            tenant = os.getenv("AZURE_TENANT_ID")
            if tenant:
                opts["tenant_id"] = tenant
            client_id = os.getenv("AZURE_CLIENT_ID")
            if client_id:
                opts["client_id"] = client_id
            client_secret = os.getenv("AZURE_CLIENT_SECRET")
            if client_secret:
                opts["client_secret"] = client_secret
        elif p.startswith("s3://"):
            key = os.getenv("AWS_ACCESS_KEY_ID")
            if key:
                opts["key"] = key
            secret = os.getenv("AWS_SECRET_ACCESS_KEY")
            if secret:
                opts["secret"] = secret
        return opts

    def _resolve_source_path(self, path_val: Union[str, Path]) -> str:
        """
        Resolve a source path relative to the contract base path when appropriate.
        """
        path_str = str(path_val)
        if path_str.startswith("table:") or self._is_uri_path(path_str):
            return path_str

        path_obj = Path(path_str).expanduser()
        if path_obj.is_absolute():
            return str(path_obj)

        # Prefer explicit CWD if it exists there.
        if path_obj.exists():
            try:
                return str(path_obj.resolve())
            except Exception:
                return str(path_obj)

        base = getattr(self.contract, "_base_path", None)
        if base:
            candidate = Path(base) / path_obj
            if candidate.exists():
                try:
                    return str(candidate.resolve())
                except Exception:
                    return str(candidate)

        return str(path_obj)

    def _configure_logging(self) -> None:
        """
        Configure logging based on environment variables.
        """
        debug = os.getenv("LAKELOGIC_DEBUG", "false").lower() == "true"
        global _LOGGING_CONFIGURED, _LOGGING_HANDLER
        if not debug and not _LOGGING_CONFIGURED:
            # Replace ONLY loguru's built-in DEBUG stderr handler (id 0), and only once. This
            # used to call logger.remove() on every DataProcessor, deleting every handler the
            # host application had added — its file/JSON sinks, a notebook's own settings, a
            # test's capture — each time a contract ran (found 2026-10-07).
            _LOGGING_CONFIGURED = True
            try:
                logger.remove(0)
                _LOGGING_HANDLER = (logger.add(sys.stderr, level="INFO"), sys.stderr)
            except ValueError:
                pass  # the host already removed the default handler: leave its logging alone
        elif not debug and _LOGGING_HANDLER and _LOGGING_HANDLER[1] is not sys.stderr:
            # Notebooks and test runners swap sys.stderr. Re-point OUR handler (and only ours)
            # at the current stream, so later runs do not write to a stale or closed one.
            try:
                logger.remove(_LOGGING_HANDLER[0])
            except ValueError:
                pass
            _LOGGING_HANDLER = (logger.add(sys.stderr, level="INFO"), sys.stderr)

        # Suppress third-party warnings
        warnings.filterwarnings("ignore", message=".*PerformanceWarning.*")
        try:
            import polars as pl

            # Polars 2.0 removed the top-level `pl.PerformanceWarning` alias (accessing it RAISES
            # AttributeRemovedError, not ImportError), which failed every DataProcessor on a
            # fresh install (found 2026-10-07). The class lives in polars.exceptions in 1.x and 2.x.
            _perf = getattr(getattr(pl, "exceptions", None), "PerformanceWarning", None)
            if _perf is not None:
                warnings.filterwarnings("ignore", category=_perf)
        except ImportError:
            pass

    def notify(self, event: str, message: str):
        """
        Dispatches notifications based on contract config, registry config,
        and domain ownership contacts.

        Notification sources (all are dispatched, in this order):

        1. **Contract-level** — ``contract.quarantine.notifications``
        2. **Registry-level** — ``_notifications`` (from ``_system.yaml`` /
           ``_domain.yaml``, injected by the pipeline runner)
        3. **Ownership contacts** — ``_ownership.contacts`` (auto-resolved
           from domain config: email → email adapter, slack → slack adapter)

        Args:
            event: Event name triggering the notification.
            message: Notification body.
        """
        global_enabled = getattr(self, "_notifications_enabled", True)
        contract_enabled = (
            getattr(self.contract.quarantine, "notifications_enabled", True)
            if getattr(self.contract, "quarantine", None)
            else True
        )

        if not global_enabled or not contract_enabled:
            logger.debug(
                f"Notifications disabled (global_enabled={global_enabled}, contract_enabled={contract_enabled}). Skipping event: {event}"  # noqa: E501
            )
            return

        from lakelogic.notifications.base import resolve_ownership_contacts

        env = self._resolved_environment.upper()
        domain = self._resolved_domain
        system = self._resolved_system

        # Build prefix — only include domain/system if known
        scope = "/".join(filter(None, [domain, system]))
        prefix = f"[{env}] {scope}:" if scope else f"[{env}]"

        _EVENT_SUBJECTS = {
            "dataset_quality_check": f"{prefix} Dataset Quality Check Alert",
            "slo_breach": f"{prefix} SLO Breach Alert",
        }
        default_subject = _EVENT_SUBJECTS.get(event, f"{prefix} {event.capitalize()} Alert")
        template_context = self._notification_template_context(
            event=event,
            message=message,
            subject=default_subject,
            notification_type="auto",
        )

        dispatched_targets = set()  # Deduplicate across sources

        # ── 1. Contract-level notifications (quarantine config) ───────
        q = self.contract.quarantine
        if q and q.enabled and q.notifications:
            for notif in q.notifications:
                if (
                    event in notif.on_events
                    or (event == "dataset_quality_check" and "failure" in notif.on_events)
                    or (event == "failure" and "dataset_rule_failed" in notif.on_events)
                ):
                    try:
                        target = getattr(notif, "target", None) or ""

                        if target in dispatched_targets:
                            continue

                        config = notif.model_dump(by_alias=True)
                        if hasattr(self.contract, "_base_path"):
                            config["_base_path"] = str(self.contract._base_path)
                        adapter = get_notification_adapter(notif.type, config)
                        rendered_message, rendered_subject = render_notification_content(
                            adapter.config,
                            message=message,
                            subject=default_subject,
                            context=template_context,
                        )
                        adapter.send(rendered_message, subject=rendered_subject)

                        # Add to deduplication set only if it's hashable
                        try:
                            dispatched_targets.add(target)
                        except TypeError:
                            pass  # If unhashable (like a list), we still successfully dispatched it, just can't dedupe it later  # noqa: E501

                    except Exception as e:
                        logger.error(f"Failed to send notification: {e}")
                        if getattr(q, "strict_notifications", True):
                            raise RuntimeError(f"Notification error: {e}") from e

        # ── 2. Registry-level notifications (system/domain config) ────
        registry_notifs = getattr(self, "_notifications", None) or []
        for notif_cfg in registry_notifs:
            on_events = notif_cfg.get("on_events", [])
            # Backward compat: dataset_quality_check fires to channels subscribed to "failure"
            _event_match = event in on_events or (event == "dataset_quality_check" and "failure" in on_events)
            if not _event_match:
                continue
            try:
                target = notif_cfg.get("target", "")

                if target in dispatched_targets:
                    continue

                notif_type = notif_cfg.get("type", "")
                # Auto-detect type from target URL when not explicitly set
                if not notif_type:
                    if "hooks.slack.com" in target:
                        notif_type = "slack"
                    elif "webhook.office.com" in target or "teams" in target.lower():
                        notif_type = "teams"
                    elif "@" in target:
                        notif_type = "email"
                    else:
                        notif_type = "webhook"
                config = dict(notif_cfg)
                config["type"] = notif_type
                adapter = get_notification_adapter(notif_type, config)
                rendered_message, rendered_subject = render_notification_content(
                    adapter.config,
                    message=message,
                    subject=default_subject,
                    context=template_context,
                )
                adapter.send(rendered_message, subject=rendered_subject)

                try:
                    dispatched_targets.add(target)
                except TypeError:
                    pass

            except Exception as e:
                logger.warning(f"Registry notification failed ({notif_cfg.get('target', 'unknown')}): {e}")

        # ── 3. Ownership contacts (domain config, auto-resolved) ──────
        ownership = getattr(self, "_ownership", None) or {}
        if ownership:
            contact_channels = resolve_ownership_contacts(ownership, event)
            for ch in contact_channels:
                on_events = ch.get("on_events", [])
                _event_match = event in on_events or (event == "dataset_quality_check" and "failure" in on_events)
                if not _event_match:
                    continue
                try:
                    target = ch.get("target", "")

                    if target in dispatched_targets:
                        continue

                    adapter = get_notification_adapter(ch["type"], ch)
                    rendered_message, rendered_subject = render_notification_content(
                        ch,
                        message=message,
                        subject=default_subject,
                        context=template_context,
                    )
                    adapter.send(rendered_message, subject=rendered_subject)

                    try:
                        dispatched_targets.add(target)
                    except TypeError:
                        pass

                    logger.debug(f"  Notified ownership contact: {ch.get('_source', target)}")
                except Exception as e:
                    # Missing infrastructure config (smtp_host, etc.) is a
                    # config gap, not a runtime error — log at DEBUG level.
                    err_str = str(e)
                    target_str = ch.get("_source", ch.get("target", "unknown"))
                    if "missing required fields" in err_str:
                        logger.debug(f"Ownership notification skipped ({target_str}): {e}")
                    else:
                        logger.warning(f"Ownership notification failed ({target_str}): {e}")

    def _notification_template_context(
        self,
        *,
        event: str,
        message: str,
        subject: str,
        notification_type: str,
    ) -> Dict[str, Any]:
        """
        Build context values available to notification templates.

        Args:
            event: Triggering event name.
            message: Default event message.
            subject: Default event subject.
            notification_type: Destination notification type.

        Returns:
            Context dictionary for template rendering.
        """
        info = getattr(self.contract, "info", None)
        metadata = getattr(self.contract, "metadata", {}) or {}
        title = getattr(info, "title", None) or getattr(self.contract, "dataset", None) or "unknown"

        # Resolve dataset using the same chain as _build_report
        mat_obj = getattr(self.contract, "materialization", None)
        _target_path = ""
        if mat_obj:
            _target_path = getattr(mat_obj, "target_path", "") or getattr(mat_obj, "path", "") or ""
        if str(_target_path).startswith("table:"):
            _table_full = str(_target_path)[len("table:") :]
            _dataset = _table_full.split(".")[-1] if "." in _table_full else _table_full
        else:
            _info_table = getattr(info, "table_name", None) if info else None
            _dataset = _info_table or getattr(self.contract, "dataset", None) or title

        return {
            "event": event,
            "message": message,
            "subject": subject,
            "notification_type": notification_type,
            "timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "engine": self.engine_name,
            "run_id": self.last_run_id,
            "pipeline_run_id": self.pipeline_run_id,
            "source_path": self.last_source_path,
            "environment": self._resolved_environment,
            "contract": {
                "title": title,
                "version": getattr(info, "version", None),
                "owner": getattr(info, "owner", None),
                "dataset": _dataset,
                "domain": self._resolved_domain,
                "system": self._resolved_system,
                "layer": self._resolved_data_layer,
            },
            "metadata": metadata,
            "ownership": getattr(self, "_ownership", {}) or {},
            "domain": self._resolved_domain,
            "system": self._resolved_system,
        }

    # Write strategies the warehouse engines' native writer implements. Kept here so
    # the routing decision is made BEFORE calling, rather than by catching the
    # adapter's NotImplementedError — a contract asking for `merge` must reach the
    # existing dlt path, not blow up.
    _NATIVE_MATERIALIZE_STRATEGIES = {"append", "overwrite", "replace"}

    def _set_defer_fetch(self, materialize: bool, materialize_target: Any) -> None:
        """Ask the adapter to leave the results in the warehouse, when nothing needs them here.

        Only when the write is definitely going server-side: the same conditions the
        native materializer checks, evaluated up front. If any of them is unmet the
        fetch happens as before, because the normal write path needs real frames.

        Skipping the fetch means ``run()`` returns EMPTY frames. That is right for
        "validate 500M rows and write them to a table" and wrong for anyone who also
        inspects the data, so it is never inferred from the engine alone — it
        requires materialize=True AND a same-warehouse table target AND a strategy
        the native writer implements.
        """
        adapter = getattr(self, "adapter", None)
        if adapter is None or not hasattr(adapter, "defer_fetch"):
            return
        adapter.defer_fetch = False  # never leak a previous run's decision
        adapter.deferred_counts = None
        # A caller that writes the results itself, in the warehouse (the Snowflake runtime's
        # write_in_place), asks for them to stay there: fetching rows nobody reads cost two
        # SELECT * per contract (2026-11-02).
        if getattr(adapter, "keep_results_in_warehouse", False):
            adapter.defer_fetch = True
            return
        if not materialize:
            return
        if not hasattr(adapter, "materialize_native"):
            return

        mat = getattr(self.contract, "materialization", None)
        if mat is None:
            return
        strategy = str(getattr(mat, "strategy", "append") or "append").lower()
        if strategy not in self._NATIVE_MATERIALIZE_STRATEGIES:
            return

        target = materialize_target if materialize_target is not None else getattr(mat, "target_path", None)
        target_str = str(target or "")
        if not target_str.startswith("table:") or "://" in target_str:
            return

        adapter.defer_fetch = True

    def _try_native_materialize(self, target: Any) -> Optional[Dict[str, Any]]:
        """Write server-side via the engine, or return None to use the normal path.

        On Snowflake/BigQuery the accepted rows are already a table in the warehouse.
        The default path fetches them into pandas and ships them back through dlt —
        warehouse to driver to warehouse — so a large run is bounded by driver memory
        for data that never needed to move. When the target is a table in that same
        warehouse, the engine can do it as a CTAS instead.

        Deliberately conservative: every condition that is not clearly satisfied
        returns None and the caller falls back to the established path. This is an
        optimisation, and an optimisation that changes WHERE data lands, or fails a
        pipeline that used to work, is not worth having.
        """
        adapter = getattr(self, "adapter", None)
        if adapter is None or not hasattr(adapter, "materialize_native"):
            return None
        # No completed run on this adapter (or the results are gone) — nothing to copy.
        if not getattr(adapter, "good_table", None):
            return None

        mat = getattr(self.contract, "materialization", None)
        if mat is None:
            return None

        strategy = str(getattr(mat, "strategy", "append") or "append").lower()
        # What this engine can write in place: its own list (Snowflake and BigQuery merge
        # natively), else the safe default. A fixed {append, overwrite, replace} sent every
        # merge back out through pandas and dlt although the engine had MERGE (2026-11-18).
        allowed = getattr(adapter, "_NATIVE_WRITE_STRATEGIES", None) or self._NATIVE_MATERIALIZE_STRATEGIES
        if strategy not in allowed:
            return None  # e.g. scd2 — the dlt path still owns these

        target_str = str(target if target is not None else (getattr(mat, "target_path", None) or ""))
        if not target_str:
            return None
        # Only a table in the same warehouse. A file/URI target genuinely needs the
        # data to leave, so the round trip there is not waste.
        if "://" in target_str or not target_str.startswith("table:"):
            return None
        table_name = target_str[len("table:") :]
        if not table_name:
            return None

        try:
            result = adapter.materialize_native(table_name, strategy=strategy)
        except Exception as exc:
            # Never let the fast path break a write that would otherwise have
            # succeeded — say so loudly and let the caller fall back.
            logger.warning(
                f"Native {self.engine_name} materialization to '{table_name}' failed "
                f"({type(exc).__name__}: {exc}); falling back to the standard write path."
            )
            return None

        logger.info(
            f"Materialized server-side on {self.engine_name}: no driver round trip "
            f"({result.get('rows_written', '?')} rows -> {table_name})."
        )
        return result

    def materialize(
        self,
        good_df: Any,
        bad_df: Optional[Any] = None,
        target_path: Optional[Union[str, Path]] = None,
        *,
        batch_quarantined: Optional[bool] = None,
        batch_key: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Materialize good data (and optionally quarantine) to configured targets.

        Args:
            good_df: Validated dataframe.
            bad_df: Optional quarantined dataframe.
            target_path: Optional override target path.

        Returns:
            Materialization metadata.
        """
        # A batch a dataset rule quarantined (on_dataset_failure: quarantine) writes NOTHING to
        # the target - an empty frame through `overwrite` would wipe the table - only its rows
        # to quarantine.
        # Decided by THESE frames, not by whatever run came last: the last run's flag stopped a
        # later materialize of other, combined data and lost 99 good symbols (2026-11-18).
        # Applies when the frames are the last run's own result, or when the caller says so.
        if batch_quarantined is None:
            _last = getattr(self, "last_result", None)
            batch_quarantined = (
                bool(getattr(self, "batch_quarantined", None)) and _last is not None and good_df is _last.good
            )
        # A stable id for this batch (the caller's, else the source files' fingerprint): a
        # format: database append replaces a retried batch's own rows instead of doubling them,
        # and quarantine replays of the same batch do not pile up (2026-11-18).
        _batch_key = batch_key or self._batch_fingerprint()
        if batch_quarantined:
            from lakelogic.core.quarantine import has_destination as _q_has_destination

            written: Dict[str, Any] = {"target": None, "rows_written": 0, "batch_quarantined": True}
            if bad_df is not None and _q_has_destination(self.contract.quarantine):
                _q_df, _q_key = (bad_df, _batch_key) if _batch_key else self._with_row_keys(bad_df)
                try:
                    written["quarantine"] = materialize_quarantine(
                        _q_df,
                        self.contract,
                        engine_name=self.engine_name,
                        batch_key=_q_key,
                    )
                except Exception as q_err:
                    # Same outcome as a failed row-level quarantine write: the run log says so.
                    # It raised here, so no status was set and the caller's run log never ran.
                    if getattr(self, "quarantine_must_persist", False):
                        raise RuntimeError(
                            "Quarantine write failed, so this micro-batch was not committed "
                            f"and will be retried: {q_err}"
                        ) from q_err
                    logger.warning(f"Quarantine write failed for a rejected batch: {q_err}. Its rows were NOT saved.")
                    _report = getattr(self, "last_report", None)
                    if isinstance(_report, dict):
                        _report["status"] = "quarantine_not_saved"
                        _report["error_message"] = (
                            f"Batch rejected: {self.batch_quarantined}; quarantine write failed: {q_err}"
                        )[:2000]
                    written["quarantine_error"] = str(q_err)
            elif bad_df is not None:
                logger.warning(
                    "The quarantined batch was NOT saved: the contract sets no quarantine target. "
                    "Set `quarantine: {target: …}` (or `format: dlt`) to keep it."
                )
            self._commit_file_stream()
            return written

        # Avoid wrapping URIs or table: paths in Path() — it corrupts slashes on Windows
        target = target_path
        if target_path and not isinstance(target_path, Path):
            target_str = str(target_path)
            if not target_str.startswith("table:") and "://" not in target_str:
                target = Path(target_path)
        good_df = self._without_absent_columns_for_merge(good_df)
        self._delete_targeted_records(_frame_is_empty(good_df))
        result = self._try_native_materialize(target)
        if result is None:
            result = materialize_dataframe(
                good_df,
                self.contract,
                target_path=target,
                engine_name=self.engine_name,
                incremental_metadata={**(getattr(self, "_incremental_metadata", None) or {}), "batch_key": _batch_key},
                is_reprocess=getattr(self, "_is_reprocess", False),
            )

        _q = getattr(self.contract, "quarantine", None)
        from lakelogic.core.quarantine import has_destination as _q_has_destination

        if bad_df is not None and not _q_has_destination(_q) and not getattr(self, "_warned_quarantine_unsaved", False):
            try:
                _n_bad = bad_df.count() if hasattr(bad_df, "sparkSession") else len(bad_df)
            except Exception:  # pragma: no cover - a frame we cannot count is still a frame
                _n_bad = None
            if _n_bad:
                # Rows were quarantined and counted, then DISCARDED, without a word (found 2026-10-07).
                # Once per processor, so a stream does not repeat it every micro-batch.
                self._warned_quarantine_unsaved = True
                logger.warning(
                    f"{_n_bad} quarantined row(s) were NOT saved: the contract sets no quarantine.target, "
                    "so they are counted but discarded. Set `quarantine: {target: <path or table>}` to keep them "
                    "(and their reasons)."
                )

        if bad_df is not None and _q_has_destination(self.contract.quarantine):
            try:
                _q_df, _q_key = (bad_df, _batch_key) if _batch_key else self._with_row_keys(bad_df)
                materialize_quarantine(_q_df, self.contract, engine_name=self.engine_name, batch_key=_q_key)
            except Exception as q_err:
                # A stream commits its position after this returns, so carrying on would lose
                # these rows for good: counted as bad, never saved, never read again (found
                # 2026-11-02 beside an Iceberg table). Stop the batch; the next run retries it.
                if getattr(self, "quarantine_must_persist", False):
                    raise RuntimeError(
                        f"Quarantine write failed, so this micro-batch was not committed and will be retried: {q_err}"
                    ) from q_err
                logger.warning(
                    f"⚠️ Quarantine write failed (pipeline continues): {q_err}. "
                    f"Bad records were validated but could not be persisted to the quarantine target. "
                    f"Consider resetting the quarantine Delta table if schema has diverged."
                )
                # A warning alone let the run log say "success" while its rejects were lost
                # (every second CSV quarantine, 2026-11-19). The run log carries it now.
                _report = getattr(self, "last_report", None)
                if isinstance(_report, dict):
                    _report["status"] = "quarantine_not_saved"
                    _report["error_message"] = f"Quarantine write failed: {q_err}"[:2000]
                if isinstance(result, dict):
                    result["quarantine_error"] = str(q_err)

            # ── Secondary target fan-out for quarantine ──────────────────────
            try:
                mat_cfg = getattr(self.contract, "materialization", None)
                sec_targets = getattr(mat_cfg, "secondary_targets", None) if mat_cfg else None
                if sec_targets and isinstance(sec_targets, list):
                    from lakelogic.core.materialization import write_to_secondary_targets

                    _q_table = f"_quarantine_{self.contract.dataset or 'data'}"
                    write_to_secondary_targets(
                        sec_targets,
                        bad_df,
                        _q_table,
                        strategy="append",
                    )
            except Exception as _sec_exc:
                logger.debug(f"Quarantine secondary fan-out skipped: {_sec_exc}")

        # ── Superseded rows (`deduplicate: {superseded: keep}`) ──────────────
        # Only the last run's own rows, and only when these frames ARE that run's result (the
        # same guard as the batch-quarantine flag): materializing other, combined data must not
        # write a stale run's superseded rows.
        _sup = getattr(self, "_superseded_frames", None) or []
        _last = getattr(self, "last_result", None)
        if _sup and (_last is None or good_df is _last.good):
            from lakelogic.core.superseded import materialize_superseded

            try:
                written_sup = materialize_superseded(
                    _sup, self.contract, engine_name=self.engine_name, batch_key=_batch_key
                )
                if isinstance(result, dict):
                    result["superseded"] = written_sup
            except Exception as s_err:
                # Same weight as a failed quarantine write: a stream must not commit past rows
                # it was told to keep.
                if getattr(self, "quarantine_must_persist", False):
                    raise RuntimeError(
                        f"Superseded rows write failed, so this micro-batch was not committed: {s_err}"
                    ) from s_err
                logger.warning(f"Superseded rows write failed (pipeline continues): {s_err}. They were NOT saved.")
                if isinstance(result, dict):
                    result["superseded_error"] = str(s_err)
            self._superseded_frames = []

        # The write landed: commit the file stream's files, as Spark commits its checkpoint
        # after the batch is written. A failed write above raised, so they are read again.
        self._commit_file_stream()
        self._repair_late_members()

        return result

    def _follow_upstream_late_repair(self) -> Any:
        """A table that reads a table whose late members were repaired reprocesses the repaired
        dates once, recorded under the repair's id, so its readers follow in turn."""
        try:
            from lakelogic.core import late_members as lm
            from lakelogic.core.reprocess_requests import (
                ReprocessRequest,
                _other_domain_rows,
                _run_log_rows,
                unsafe_write,
            )
            from lakelogic.core.telemetry_replay import run_log_source

            env, own = getattr(self, "_resolved_environment", None), getattr(self, "_resolved_domain", None)
            rows = _run_log_rows(self.contract, self.engine_name, env)
            # A repair is recorded in the run log of the domain that made it: where each domain keeps
            # its own, look in the log of every domain this table reads.
            log = run_log_source(self.contract, self.engine_name)
            for other in lm.source_domains(self.contract, own, log and (log[2] or log[1])):
                rows = (rows or []) + _other_domain_rows(self.contract, self.engine_name, env, str(own).lower(), other)
            up = lm.upstream_repair(self.contract, rows or [])
            if not up:
                return None
            why = unsafe_write(self.contract)
            if why:
                logger.warning(f"Upstream late-member repair {up['id']} not carried on: {why}.")
                return None
            name = self._run_log_dataset() or "table"
            logger.info(f"Carrying on late-member repair {up['id']}: {up['from']} to {up['to']}.")
            return ReprocessRequest(
                id=up["id"],
                from_=up["from"],
                to=up["to"],
                tables=[{"contract": name, "after": []}],
                table=name,
                target=lm.target_of(self.contract),
            )
        except Exception as exc:  # noqa: BLE001 - following is best effort, never fails a run
            logger.warning(f"Upstream late-member repairs not read: {exc}")
            return None

    def _repair_late_members(self) -> None:
        """After a normal gold write: re-run this table's transformation for rows still on a
        dimension's unknown key and merge them, so a member that arrived since gets its real key
        (lakelogic/core/late_members.py). Matches older than ``auto_days`` are only recorded, for a
        person to approve. Never fails the run that just wrote."""
        if getattr(self, "_is_reprocess", False) or getattr(self, "_late_child", False):
            return
        try:
            from lakelogic.core import late_members as lm

            auto_days = lm.settings(self.contract)
            if auto_days is None:
                return
            mat = getattr(self.contract, "materialization", None)
            if str(getattr(mat, "strategy", "") or "").lower() != "merge":
                return
            date_col = getattr(mat, "reprocess_date_column", None)
            spark = None
            if self.engine_name == "spark":  # read and count through Spark (OneLake needs its credentials)
                from pyspark.sql import SparkSession

                spark = SparkSession.getActiveSession()
            found = lm.stuck_rows(self.contract, date_col=date_col, auto_days=auto_days, spark=spark)
            if not found or not (found["auto"] or found["older"]):
                return
            summary: Dict[str, Any] = {
                "stuck": len(found["auto"]) + len(found["older"]),
                "older": len(found["older"]),
                "older_keys": found["older"][:500],
                "per_key": found["per_key"],
                "auto_days": auto_days,
                "key": found["key"],
                "older_from": found.get("older_from"),
            }
            if found["auto"]:
                if found["source_key"] != found["key"]:
                    logger.info("late_members: the table's key is renamed from its source; not repaired.")
                    return
                rows_before = lm.row_count(self.contract, spark)
                child = DataProcessor(engine=self.engine_name, contract=self.contract)
                child._late_child = True
                good = child.run_source(reprocess_column=found["key"], reprocess_values=found["auto"])[0]
                child.materialize(good, None)
                after = lm.stuck_rows(self.contract, date_col=date_col, auto_days="all", spark=spark)
                still = set((after or {}).get("auto") or [])
                repaired = [k for k in found["auto"] if k not in still]
                summary.update({"repaired": len(repaired), "still_unknown": len(found["auto"]) - len(repaired)})
                # Proof (counts only): no row gained or lost, and the unknown keys fell by exactly
                # what was repaired. Absent counts are "not measured" in LakeLogic.
                summary["checks"] = {
                    "rows_before": rows_before,
                    "rows_after": lm.row_count(self.contract, spark),
                    "unknown_before": sum(found["per_key"].values()),
                    "unknown_after": sum(((after or {}).get("per_key") or {}).values()) if after else None,
                }
                days = []
                if date_col:
                    tbl = lm._read_target(self.contract, spark, in_keys=(found["key"], repaired))
                    if tbl is not None and date_col in tbl.columns:
                        import polars as _pl

                        hit = tbl.filter(_pl.col(found["key"]).cast(_pl.Utf8).is_in(repaired))
                        days = sorted({str(d)[:10] for d in hit[date_col].to_list() if d is not None})
                inc = child.last_report.setdefault("incremental_metadata", {})
                if isinstance(inc, dict):
                    inc["reprocess_late_members"] = summary
                    if repaired:
                        from datetime import datetime as _dt

                        inc["reprocess_request_id"] = (
                            f"late-{self._run_log_dataset() or 'table'}-{_dt.utcnow().strftime('%Y%m%d%H%M%S')}"
                        )
                        inc["reprocess_table"] = self._run_log_dataset()
                        inc["reprocess_target"] = lm.target_of(self.contract)
                        if days:
                            inc["reprocess_from"], inc["reprocess_to"] = days[0], days[-1]
                try:
                    from lakelogic.core.run_log import write_run_log

                    write_run_log(child.last_report, child.contract, engine_name=self.engine_name)
                except Exception as exc:  # noqa: BLE001
                    logger.warning(f"late_members: repair not written to the run log ({exc})")
                logger.info(
                    f"late_members: {summary['repaired']} rows got their real key; "
                    f"{summary['still_unknown']} still unknown; {summary['older']} older matches "
                    f"wait for approval."
                )
            report = self.last_report if isinstance(self.last_report, dict) else None
            inc = report.setdefault("incremental_metadata", {}) if report is not None else None
            if isinstance(inc, dict):
                inc["reprocess_late_members"] = summary
            self.late_members = summary
        except Exception as exc:  # noqa: BLE001 - a repair never fails the write before it
            logger.warning(f"late_members: repair skipped ({type(exc).__name__}: {exc})")

    def _commit_file_stream(self) -> None:
        """Commit the files this run read from a ``kind: files`` stream (off Spark)."""
        _fs_ckpt = getattr(self, "_file_stream_checkpoint", None)
        _pending = getattr(self, "_file_stream_pending", None)
        if _fs_ckpt and _pending:
            commit_file_checkpoint(_fs_ckpt, _pending)
            logger.info(f"File stream checkpoint: committed {len(_pending)} file(s) to {_fs_ckpt}")
            self._file_stream_pending = []

    # ── Attributing dropped rows ─────────────────────────────────────────────
    # `pre_transform_dropped` says HOW MANY rows disappeared between the source
    # and the processed frame; on its own it cannot say WHY. A silver contract
    # that read 4,572 rows and kept 3,166 reported 1,406 rows gone with nothing
    # to explain them, which reads as data loss even when it is a declared
    # `deduplicate:` doing exactly its job.
    #
    # Attribution is derived from the CONTRACT, not by re-counting the frame: an
    # extra count() is a full Spark job per contract, and the whole point of the
    # run log is that it costs nothing to keep. When exactly one declared
    # operation can remove rows, every dropped row is attributable to it. When
    # several can, the honest answer is that we do not know — the count is left
    # None ("not measured") rather than guessed or silently zeroed, because a
    # confident 0 next to 1,406 missing rows is worse than an admitted blank.

    #: Transformation attributes that can change a frame's row count.
    _ROW_REMOVING_TRANSFORMS = ("deduplicate", "deduplicate_by_latest", "filter")
    #: Transformations whose row-count effect is opaque, so attribution is unsafe.
    _ROW_OPAQUE_TRANSFORMS = ("sql", "rollup", "pivot", "unnest", "explode")

    def _attribute_dropped_rows(self, dropped: Optional[int]) -> Dict[str, Optional[int]]:
        """Split `dropped` across the declared operation that caused it, if it is
        unambiguous. Returns {} when there is nothing to attribute."""
        if not dropped:
            return {}
        try:
            transformations = list(getattr(self.contract, "transformations", None) or [])
        except Exception:  # pragma: no cover - defensive
            return {}

        removers, opaque = [], 0
        for trans in transformations:
            for attr in self._ROW_OPAQUE_TRANSFORMS:
                if getattr(trans, attr, None):
                    opaque += 1
            for attr in self._ROW_REMOVING_TRANSFORMS:
                if getattr(trans, attr, None):
                    removers.append("deduplicated" if attr.startswith("deduplicate") else "filtered")
                    break

        # More than one candidate, or anything that could move rows in ways we
        # cannot see, means the split is unknowable from counts alone.
        if opaque or len(removers) != 1:
            return {}
        return {removers[0]: dropped}

    def _compute_counts(self, source_df: Any, good_df: Any, bad_df: Any) -> Dict[str, Optional[int]]:
        """
        Compute row counts and quarantine ratio for a run.

        For Spark, uses a single-pass aggregation to avoid multiple .count() calls
        which would each trigger a full DAG execution.

        Args:
            source_df: Original input dataframe.
            good_df: Validated dataframe.
            bad_df: Quarantined dataframe.

        Returns:
            Dict with total, good, quarantined, and ratio values.
        """
        # For Spark, optimize by computing counts in a single action where possible
        if self.engine_name == "spark":  # pragma: no cover
            try:
                # Cache good_df and bad_df if they share lineage to avoid recomputation
                # Then compute counts together
                good_count = None
                bad_count = None
                source_count = None

                # Count source/good/bad separately. A previous optimisation
                # unioned all three frames into ONE query (single action) to count
                # them together — but for contracts with several transformations
                # that concatenates the shared, complex lineage three times into a
                # single plan, which can make Catalyst's plan grow super-linearly
                # and OOM the driver at plan time. Separate counts keep each plan
                # single-lineage; the row volumes here are always small.
                # One retry: a local or busy cluster can drop a Python worker mid-action
                # ("Python worker failed to connect back"). Without it the whole block fell
                # through silently and the run reported its counts as unknown.
                for _attempt in (1, 2):
                    try:
                        source_count = source_df.count() if source_df is not None else None
                        good_count = good_df.count() if good_df is not None else 0
                        bad_count = bad_df.count() if bad_df is not None else 0
                        break
                    except Exception as _count_exc:
                        if _attempt == 2:
                            raise
                        logger.warning(f"Row counts failed, retrying once: {type(_count_exc).__name__}: {_count_exc}")
                logger.debug(f"counts: source={source_count} good={good_count} bad={bad_count}")

                total = (good_count or 0) + (bad_count or 0)
                ratio = bad_count / total if total > 0 else None
                dropped = None
                added = None
                if source_count is not None:
                    delta = source_count - total
                    # A NEGATIVE delta means the run emitted MORE rows than it read.
                    # That was previously clamped to 0, so a fan-out join silently
                    # reported "dropped: 0" and nothing else — duplication is invisible
                    # in a figure that cannot go below zero. Keep `dropped` clamped for
                    # every existing consumer, and surface the other direction as its own
                    # number rather than throwing it away.
                    dropped = max(delta, 0)
                    added = max(-delta, 0) or None
                return {
                    "source": source_count,
                    "total": total,
                    "good": good_count,
                    "quarantined": bad_count,
                    "quarantine_ratio": ratio,
                    "pre_transform_dropped": dropped,
                    "pre_transform_added": added,
                    **self._attribute_dropped_rows(dropped),
                }
            except Exception as _counts_exc:
                # Said out loud: the run's counts will read as unknown, and the reason must be
                # findable (this was a silent `pass`).
                logger.warning(
                    f"Could not count rows on Spark ({type(_counts_exc).__name__}: {_counts_exc}); "
                    "the run's counts are reported as unknown."
                )

        # Non-Spark engines: use len() which is O(1) for most dataframe types
        def _count(obj: Any) -> Optional[int]:
            try:
                # A table NAME is not a dataset. The warehouse engines (snowflake,
                # bigquery) take the source as a string — `len()` on it returns the
                # length of the STRING, which was then reported as the source row
                # count and fed into pre_transform_dropped. A 3-row run through
                # "PUBLIC.LL_SRC" logged "Source: 13 | Pre-Transform Dropped: 10",
                # and one through a long fully-qualified BigQuery name logged 43/40 —
                # both pure fiction, and both indistinguishable from a real count.
                # Unmeasured must read as unmeasured, never as a confident number.
                if isinstance(obj, (str, bytes)):
                    return None
                if hasattr(obj, "height"):  # Polars
                    return int(obj.height)
                return len(obj)
            except Exception:
                return None

        source_total = _count(source_df)
        good = _count(good_df)
        bad = _count(bad_df)

        # When the fetch was skipped the frames are deliberately empty, so counting
        # them would report 0 good / 0 quarantined for a run that may have written
        # millions of rows — a far worse lie than the string-length bug, because it
        # reads as "the run produced nothing". The adapter counted them in the
        # warehouse instead; those are the real numbers.
        deferred = getattr(getattr(self, "adapter", None), "deferred_counts", None)
        if deferred:
            good = deferred.get("good", good)
            bad = deferred.get("bad", bad)
        total = None
        if good is not None and bad is not None:
            total = good + bad
        dropped = None
        added = None
        if source_total is not None and total is not None:
            delta = source_total - total
            dropped = max(delta, 0)
            added = max(-delta, 0) or None  # see the Spark branch for why
        ratio = None
        if total is not None and bad is not None and total > 0:
            ratio = bad / total
        return {
            "source": source_total,
            "total": total,
            "good": good,
            "quarantined": bad,
            "quarantine_ratio": ratio,
            "pre_transform_dropped": dropped,
            "pre_transform_added": added,
            **self._attribute_dropped_rows(dropped),
        }

    def _build_report(
        self,
        contract_title: str,
        counts: Dict[str, Optional[int]],
        slos: Optional[Dict[str, Any]] = None,
        row_rule_failures: Optional[list] = None,
        schema_drift: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """
        Build a run report structure.

        Args:
            contract_title: Human-friendly contract name.
            counts: Count metrics.
            slos: SLO results.
            row_rule_failures: Rule failures extracted from quarantine.
            schema_drift: Schema drift metadata.

        Returns:
            Run report dict.
        """
        # ── Resolve metadata fields ─────────────────────────────────────────────
        # Use centralized _resolved_* attributes from __init__
        getattr(self.contract, "metadata", {}) or {}
        info = getattr(self.contract, "info", None)

        domain = self._resolved_domain
        system = self._resolved_system
        data_layer = self._resolved_data_layer

        # ── Resolve dataset ─────────────────────────────────────────────────────
        # Prefer actual target table name for easier filtering in run_log queries.
        # Falls back to contract.dataset or info.title.
        dataset = self._run_log_dataset()

        # ── Resolve source_path ─────────────────────────────────────────────────
        # run() callers set last_source_path; run_source() doesn't — use first
        # source file from the expanded file list instead.
        source_path = self.last_source_path
        if not source_path:
            source_files = getattr(self, "_source_files", None) or []
            if source_files:
                source_path = source_files[0].get("path")

        # Resolve contract version
        contract_version = None
        if info:
            contract_version = getattr(info, "version", None)
        if not contract_version:
            contract_version = self.contract.version if hasattr(self.contract, "version") else None

        # During reprocessing, mark the run log entry so the incremental
        # watermark reader ignores it (it filters on stage == "source"/"default").
        _is_reprocess = getattr(self, "_is_reprocess", False)
        _stage = "reprocess" if _is_reprocess else (self.stage or "default")
        # Don't regress the watermark with older files during reprocessing
        _max_mtime = None if _is_reprocess else self._source_max_mtime
        # A file time of 0 means the storage library reported none (1970-01-01), not a real time.
        # Recorded, it sent the next incremental run back to 1970 (S3 on Glue, 2026-12-15).
        if _max_mtime is not None and _max_mtime <= 0:
            _max_mtime = None

        report = {
            "run_id": self.last_run_id,
            "pipeline_run_id": self.pipeline_run_id,
            "engine": self.engine_name,
            "contract": contract_title,
            "contract_file_name": getattr(self.contract, "contract_file_name", None),
            "contract_version": str(contract_version) if contract_version else None,
            "stage": _stage,
            "dataset": dataset,
            "domain": domain,
            "system": system,
            "environment": self._resolved_environment,
            "data_layer": data_layer,
            "source_path": source_path,
            "source_files": self._source_files or [],
            "reprocess_files": getattr(self, "_reprocess_files", None),
            "contract_warnings": getattr(self, "_contract_warnings", None) or None,
            "max_source_mtime": _max_mtime,
            "timestamp": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
            "counts": counts,
            "dataset_rules": getattr(self.adapter, "dataset_rule_results", []),
            "slos": slos or {},
            "row_rule_failures": row_rule_failures or [],
            "schema_drift": schema_drift or {},
            "incremental_metadata": self._run_log_incremental_metadata(_is_reprocess),
        }

        # ── Execution context (auto-captured for AI diagnosis) ──────────────
        try:
            from lakelogic.core.execution_context import capture_execution_context

            report["execution_context"] = capture_execution_context(
                self.engine_name,
                start_time=getattr(self, "_run_start_time", None),
            )
        except Exception:
            pass  # never let context capture break the pipeline

        # ── Partition presence (partitioned landing sources only) ───────────
        # Emitted ONLY when a partition scan actually ran. No `source.partition`
        # → the key is absent entirely: SaaS reads absence as "not measured",
        # and a zeroed payload would read as a confident pass.
        try:
            _presence = getattr(self, "_partition_presence", None)
            if _presence:
                report["partition_presence"] = _presence
        except Exception:
            pass  # telemetry must never break the pipeline

        return report

    def _inject_lineage(
        self,
        good_df: Any,
        bad_df: Any,
        source_path: Optional[Union[str, Path]] = None,
    ) -> Tuple[Any, Any]:
        """Delegate to lakelogic.core.lineage (kept for backward compat)."""
        from lakelogic.core.lineage import inject_lineage

        return inject_lineage(
            good_df,
            bad_df,
            self.contract,
            self.engine_name,
            self.last_run_id,
            self.pipeline_run_id,
            source_path,
        )

    def _preserve_upstream_lineage(self, df: Any, columns: List[str], prefix: str) -> Any:
        """Delegate to lakelogic.core.lineage (kept for backward compat)."""
        from lakelogic.core.lineage import _preserve_upstream_lineage

        return _preserve_upstream_lineage(df, columns, prefix, self.engine_name)

    def _add_columns(self, df: Any, columns: Dict[str, Any]) -> Any:
        """Delegate to lakelogic.core.lineage (kept for backward compat)."""
        from lakelogic.core.lineage import add_columns

        return add_columns(df, columns, self.engine_name)

    def _add_current_trace(self, step: str, **kwargs):
        """Helper to add trace steps to the active run."""
        if hasattr(self, "_active_trace_steps") and self._active_trace_steps is not None:
            from lakelogic.core.models import TraceStep
            import time

            self._active_trace_steps.append(TraceStep(step=step, timestamp=time.time(), **kwargs))

    def trace_step(self, name: str, **details):
        """
        Public context manager for custom Python tracing.
        Usage:
            with processor.trace_step("My Calculation", detail="foo"):
                ...
        """
        from contextlib import contextmanager

        @contextmanager
        def _trace():
            import time
            from lakelogic.core.models import TraceStep

            start = time.perf_counter()
            # Initial step without duration
            step = TraceStep(step=name, timestamp=time.time(), details=details, status="running")
            if hasattr(self, "_active_trace_steps"):
                self._active_trace_steps.append(step)

            try:
                yield step
                step.status = "ok"
            except Exception as e:
                step.status = "error"
                step.details["error"] = str(e)
                raise e
            finally:
                step.duration_ms = (time.perf_counter() - start) * 1000

        return _trace()

    def _apply_external_logic(self, good_df: Any) -> Tuple[Any, bool]:
        """Delegate to lakelogic.core.external_logic (kept for backward compat)."""
        from lakelogic.core.external_logic import apply_external_logic

        return apply_external_logic(
            self.contract,
            good_df,
            self.engine_name,
            self.last_run_id,
            self.last_source_path,
            add_trace_fn=self._add_current_trace,
            trace_step_fn=self.trace_step,
        )

    def _run_python_logic(self, path: Path, logic, good_df: Any) -> Tuple[Any, bool]:
        """Delegate to lakelogic.core.external_logic (kept for backward compat)."""
        from lakelogic.core.external_logic import _run_python_logic

        return _run_python_logic(
            path,
            logic,
            good_df,
            self.contract,
            self.engine_name,
            self.last_run_id,
            self._add_current_trace,
            self.trace_step,
        )

    def _run_notebook_logic(self, path: Path, logic, good_df: Any) -> Tuple[Any, bool]:
        """Delegate to lakelogic.core.external_logic (kept for backward compat)."""
        from lakelogic.core.external_logic import _run_notebook_logic

        return _run_notebook_logic(
            path,
            logic,
            good_df,
            self.contract,
            self.engine_name,
            self.last_run_id,
            self.last_source_path,
        )

    def _load_output_frame(self, path: Path, fmt: Optional[str]) -> Any:
        """Delegate to lakelogic.core.external_logic (kept for backward compat)."""
        from lakelogic.core.external_logic import _load_output_frame

        return _load_output_frame(path, fmt)

    def _compute_slos(self, good_df: Any, counts: Dict[str, Optional[int]]) -> Dict[str, Any]:
        """Delegate to lakelogic.core.slo (kept for backward compat)."""
        try:
            from lakelogic.core.slo import compute_slos

            slos = compute_slos(self.contract, good_df, counts, self.engine_name)
            if "row_count" in slos and self._reprocess_skips_row_count():
                del slos["row_count"]
            return slos
        except ImportError:
            return []

    # ─── SLO helpers (delegated to lakelogic.core.slo) ────────────────────
    def _parse_duration_seconds(self, value: Any) -> Optional[float]:
        try:
            from lakelogic.core.slo import _parse_duration_seconds

            return _parse_duration_seconds(value)
        except ImportError:
            return None

    def _get_max_timestamp(self, df: Any, field: str) -> Optional[datetime]:
        try:
            from lakelogic.core.slo import _get_max_timestamp

            return _get_max_timestamp(df, field, self.engine_name)
        except ImportError:
            return None

    def _coerce_datetime(self, value: Any) -> Optional[datetime]:
        try:
            from lakelogic.core.slo import _coerce_datetime

            return _coerce_datetime(value)
        except ImportError:
            return None

    def _compute_freshness(self, good_df: Any, freshness_obj: Any) -> Dict[str, Any]:
        try:
            from lakelogic.core.slo import _compute_freshness

            return _compute_freshness(good_df, freshness_obj, self.engine_name)
        except ImportError:
            return {}

    def _compute_availability(
        self, good_df: Any, counts: Dict[str, Optional[int]], availability_obj: Any
    ) -> Dict[str, Any]:
        try:
            from lakelogic.core.slo import _compute_availability

            return _compute_availability(good_df, counts, availability_obj, self.engine_name)
        except ImportError:
            return {}

    def _non_null_ratio(self, df: Any, field: str) -> Optional[float]:
        try:
            from lakelogic.core.slo import _non_null_ratio

            return _non_null_ratio(df, field, self.engine_name)
        except ImportError:
            return None

    def _rows_failed_by_severity(self, bad_df: Any, bad: Optional[int]) -> Optional[Dict[str, int]]:
        """Quarantined ROWS per level of the domain's quality standard (``core/quality_standard.py``).

        A row that breaks two High rules is one High row, so this reads each row's own list of
        errors, not the per-rule counts. None when the rows' errors could not be read: not
        counted, never zero."""
        from collections import Counter

        from lakelogic.core.quality_standard import count_rows, rule_name

        if not bad:
            return count_rows([], {})
        error_col = getattr(self.adapter, "ERROR_COLUMN", "_lakelogic_errors")
        try:
            if bad_df is None or error_col not in bad_df.columns:
                return None
            if self.engine_name == "spark" and hasattr(bad_df, "groupBy"):  # pragma: no cover
                groups = [(tuple(r[error_col] or ()), r["count"]) for r in bad_df.groupBy(error_col).count().collect()]
            else:
                lists = bad_df[error_col].to_list() if hasattr(bad_df, "to_dicts") else bad_df[error_col].tolist()
                if any(isinstance(e, str) for e in lists):
                    return None
                groups = list(Counter(tuple(e) if e is not None else () for e in lists).items())
            severities = {r.name: r.severity for r in self.adapter.get_row_rules()}
            return count_rows((({rule_name(e) for e in errors}, n) for errors, n in groups if errors), severities)
        except Exception as exc:  # noqa: BLE001 - a count for a later check never fails a load
            logger.debug(f"Rows per severity not counted: {exc}")
            return None

    def _extract_row_rule_failures(self, bad_df: Any) -> list:
        """
        Extract row-level rule failures from quarantined data.

        Reads the parallel `_lakelogic_errors` + `_lakelogic_categories`
        list columns so each emitted failure carries its CATEGORY
        (correctness | completeness | consistency | validity | …) in
        addition to the rule name + SQL. SaaS surfaces like the Rules
        Tuning page and Zeus diagnosis depend on the category to group
        and prioritise; without it the SaaS sees only generic
        "N Rule(s) Failed" rows.

        Args:
            bad_df: Quarantined dataframe.

        Returns:
            List of rule failure descriptors:
              {name, sql, message, count, category}
        """
        if bad_df is None:
            return []
        error_col = getattr(self.adapter, "ERROR_COLUMN", "_lakelogic_errors")
        cat_col = getattr(self.adapter, "CATEGORY_COLUMN", "_lakelogic_categories")
        # pairs of (error_str, category_str|None) aligned positionally
        pairs: list = []

        try:
            import polars as pl

            if isinstance(bad_df, pl.DataFrame):
                logger.debug(f"_extract_row_rule_failures: Polars DF with columns={bad_df.columns}, rows={len(bad_df)}")
                if error_col in bad_df.columns:
                    has_cat = cat_col in bad_df.columns
                    if has_cat:
                        # Explode both list columns in lockstep so each error
                        # keeps its matching category. Polars preserves
                        # alignment when exploding multiple list columns in
                        # a single call.
                        exploded = (
                            bad_df.select(pl.col(error_col), pl.col(cat_col))
                            .explode([error_col, cat_col])
                            .drop_nulls(error_col)
                        )
                        for err, cat in exploded.iter_rows():
                            pairs.append((err, cat))
                    else:
                        exploded = bad_df.select(pl.col(error_col)).explode(error_col).drop_nulls()
                        if not exploded.is_empty():
                            for err in exploded.to_series().to_list():
                                pairs.append((err, None))
                    logger.debug(f"_extract_row_rule_failures: extracted {len(pairs)} error(s) (has_cat={has_cat})")
                else:
                    logger.debug(f"_extract_row_rule_failures: '{error_col}' not in columns")
        except Exception as exc:
            logger.debug(f"Polars error extraction failed: {exc}")

        try:
            # Only a pandas frame needs pandas: importing it to ask cost 0.78 s on the first
            # Polars run of every process (2026-11-19).
            pd = sys.modules.get("pandas") if type(bad_df).__module__.startswith("pandas") else None
            if pd is not None and isinstance(bad_df, pd.DataFrame) and error_col in bad_df.columns:
                if cat_col in bad_df.columns:
                    # Explode both columns side-by-side; .explode on a list
                    # of columns keeps row alignment in pandas ≥1.3.
                    df_ex = bad_df[[error_col, cat_col]].explode([error_col, cat_col])
                    for err, cat in zip(df_ex[error_col].tolist(), df_ex[cat_col].tolist()):
                        if err is None or (isinstance(err, float) and err != err):  # NaN check
                            continue
                        pairs.append((err, cat))
                else:
                    for item in bad_df[error_col].explode().dropna().tolist():
                        pairs.append((item, None))
        except Exception as exc:
            logger.debug(f"Pandas error extraction failed: {exc}")

        if self.engine_name == "spark":  # pragma: no cover
            try:
                from pyspark.sql import functions as F

                if error_col in bad_df.columns:
                    if cat_col in bad_df.columns:
                        # arrays_zip keeps the parallel error+category pairs aligned. explode_outer, never
                        # explode: for explode Spark adds its own filters on the zipped arrays, and planning
                        # them doubles per check, so a 20 column table never finished (Spark 3.5, 2027-01-01).
                        rows = (
                            bad_df.select(F.arrays_zip(F.col(error_col), F.col(cat_col)).alias("pair"))
                            .select(F.explode_outer("pair").alias("p"))
                            .groupBy("p")
                            .count()
                            .collect()
                        )
                        for r in rows:
                            err = r["p"][error_col] if r["p"] else None
                            cat = r["p"][cat_col] if r["p"] else None
                            if err:
                                pairs.extend([(err, cat)] * r["count"])
                    else:
                        rows = (
                            bad_df.select(F.explode_outer(F.col(error_col)).alias("error"))
                            .groupBy("error")
                            .count()
                            .collect()
                        )
                        for r in rows:
                            if r["error"]:
                                pairs.extend([(r["error"], None)] * r["count"])
            except Exception as exc:
                logger.debug(f"Spark error extraction failed: {exc}")

        # Group by (error_text, category) so two identical errors with
        # different category labels stay distinguishable. In practice the
        # category is deterministic per rule, so this collapses cleanly.
        from collections import Counter

        pair_counts = Counter((p[0], p[1]) for p in pairs)

        failures = []
        for (err, cat), count in pair_counts.items():
            # An optional leading "[phase] " marker is stripped before the prefix test.
            #
            # The Spark engine writes "[pre] Rule failed: X (sql)" / "[post] Rule failed: …"
            # while Polars, DuckDB, BigQuery and Snowflake all write a bare
            # "Rule failed: …". This branch tested `startswith("Rule failed: ")`, so every
            # Spark failure fell through to the else and lost BOTH `name` and `sql` — while
            # keeping `count` and `category`, which are set in both branches.
            #
            # That is exactly what a SaaS consumer then reported: "238 rule failures · no
            # field recorded … the pipeline recorded a failure but not which rule produced
            # it", on a contract whose YAML names the rule `positive_spend`. The name was
            # never missing — it was sitting inside `message`, one prefix away from being
            # parsed. The phase is worth keeping rather than discarding: pre- and
            # post-transformation failures mean different things.
            text = err if isinstance(err, str) else str(err)
            phase = None
            if text.startswith("["):
                close = text.find("] ")
                if close != -1:
                    phase = text[1:close]
                    text = text[close + 2 :]

            if text.startswith("Rule failed: "):
                payload = text[len("Rule failed: ") :]
                name = payload
                sql = None
                if " (" in payload and payload.endswith(")"):
                    name, sql = payload.split(" (", 1)
                    sql = sql[:-1]
                entry = {"name": name, "sql": sql, "message": err, "count": count}
            else:
                entry = {"message": str(err), "count": count}
            if phase:
                entry["phase"] = phase
            if cat:
                entry["category"] = cat
            failures.append(entry)
        return failures

    # ── DDL Generation ───────────────────────────────────────────────────

    def generate_ddl(
        self,
        backend: Optional[str] = None,
        *,
        table_name: Optional[str] = None,
        if_not_exists: bool = True,
    ) -> str:
        """
        Generate CREATE TABLE DDL from this contract's schema.

        Args:
            backend: Target backend (spark, duckdb, snowflake, etc.).
                     Defaults to the processor's engine.
            table_name: Override table name.
            if_not_exists: Include IF NOT EXISTS clause.

        Returns:
            SQL DDL string.
        """
        from lakelogic.core.ddl import generate_ddl as _generate_ddl

        return _generate_ddl(
            self.contract,
            backend or self.engine_name,
            table_name=table_name,
            if_not_exists=if_not_exists,
        )

    def create_table(
        self,
        backend: Optional[str] = None,
        *,
        table_name: Optional[str] = None,
        db_path: Optional[str] = None,
        connection: Any = None,
        dry_run: bool = False,
    ) -> str:
        """
        Generate and execute CREATE TABLE DDL from this contract's schema.

        Args:
            backend: Target backend. Defaults to the processor's engine.
            table_name: Override table name.
            db_path: Database file path (for DuckDB/SQLite).
            connection: Existing database connection.
            dry_run: If True, only return DDL without executing.

        Returns:
            The generated DDL string.
        """
        from lakelogic.core.ddl import create_table as _create_table

        return _create_table(
            self.contract,
            backend or self.engine_name,
            table_name=table_name,
            db_path=db_path,
            connection=connection,
            dry_run=dry_run,
        )

    # ── GDPR Compliance ──────────────────────────────────────────────────

    def forget(
        self,
        df: Any,
        subject_column: str,
        subject_ids: List,
        *,
        erasure_strategy: str = "nullify",
        hash_salt: str = "",
        compliance_event: Optional[Dict[str, Any]] = None,
    ) -> Any:
        """
        GDPR Right-to-be-Forgotten: erase PII for specific data subjects.

        Uses the contract's ``pii: true`` field annotations to identify
        which columns contain personal data.

        Args:
            df: Input dataframe.
            subject_column: Column identifying the data subject (e.g., "customer_id").
            subject_ids: List of subject identifiers to erase.
            erasure_strategy: "nullify" (default), "hash", or "redact".
            hash_salt: Salt for hashing.
            compliance_event: Optional compliance event metadata.

        Returns:
            DataFrame with PII erased for specified subjects.
        """
        from lakelogic.core.gdpr import forget_subjects

        report_out = []
        result = forget_subjects(
            df,
            self.contract,
            subject_column,
            subject_ids,
            erasure_strategy=erasure_strategy,
            hash_salt=hash_salt,
            compliance_event=compliance_event,
            audit_report_out=report_out,
        )
        if report_out:
            self.last_report = report_out[0]
        return result

    def mask_pii(
        self,
        df: Any,
        *,
        strategy: str = "nullify",
        hash_salt: str = "",
        columns: Optional[List[str]] = None,
    ) -> Any:
        """
        Mask all PII columns across all rows.

        Useful for creating anonymised copies for dev/test environments.

        Args:
            df: Input dataframe.
            strategy: "nullify" (default), "hash", or "redact".
            hash_salt: Salt for hashing.
            columns: Override column list (defaults to contract PII fields).

        Returns:
            DataFrame with PII columns masked.
        """
        from lakelogic.core.gdpr import mask_pii_columns

        return mask_pii_columns(
            df,
            self.contract,
            strategy=strategy,
            hash_salt=hash_salt,
            columns=columns,
        )

    # ── dlt source integration ────────────────────────────────────────────

    def _run_dlt_source(self) -> "ValidationResult":
        """Extract data via dlt, convert to Polars, run validation.

        Called by :meth:`run_source` when ``source.type == "dlt"``.
        The contract's ``dlt`` block drives extraction; the contract's
        ``model.fields`` enforces the schema.
        """
        try:
            from lakelogic.adapters.dlt_adapter import DltAdapter
        except ImportError:
            raise ImportError("dlt integration requires the dlt package. Install with: pip install lakelogic[dlt]")

        from lakelogic.core.run_log import get_last_run_dlt_state

        contract_title = self.contract.info.title if self.contract.info else (self.contract.dataset or "dlt_source")
        logger.info(f"Running dlt source for contract: {contract_title}")

        # Fetch the previous state from run log
        previous_state = get_last_run_dlt_state(
            self.contract,
            contract_title=contract_title,
            stage="validate",
            engine_name=self.engine_name,
            dataset=self.contract.dataset,  # use dataset directly so we map back to the right trace
            data_layer=self._resolved_data_layer,
        )

        adapter = DltAdapter(self.contract.source, contract_title)
        # A re-load from a date (backfill): `run_source(reprocess_from=...)`, or the pipeline's
        # LAKELOGIC_START_FROM parameter. That run starts there instead of the saved position.
        start_from = getattr(self, "_reprocess_from", None) or os.environ.get("LAKELOGIC_START_FROM") or None
        arrow_table = adapter.extract(previous_state=previous_state, start_from=start_from)

        # Save state so run() can embed it into the log and the materialize phase
        self._pending_dlt_state_json = getattr(adapter, "dlt_state_json", None)

        import polars as pl

        df = pl.from_arrow(arrow_table)
        logger.info(f"dlt: loaded {df.height} rows, {df.width} columns into Polars")

        # Feed into the existing validation pipeline
        return self.run(
            df,
            source_path=f"dlt://{self.contract.source.dlt.source or self.contract.source.dlt.base_url}",
        )

    # ── database source integration ────────────────────────────────────────────

    # Operation codes emitted by SQL Server / Azure SQL CDC (`__$operation`).
    #   1 = delete, 2 = insert, 3 = update BEFORE image, 4 = update AFTER image.
    # The before-image is dropped: it describes a state that no longer exists, and
    # merging it would resurrect the pre-update row.
    _SQLSERVER_CDC_OPS = {1: "delete", 2: "insert", 4: "update"}
    _SQLSERVER_CDC_BEFORE_IMAGE = 3

    # Postgres logical-decoding action codes (wal2json / pgoutput style).
    _POSTGRES_CDC_OPS = {"I": "insert", "U": "update", "D": "delete"}

    def _build_cdc_query(
        self,
        provider: str,
        table: str,
        columns: str,
        capture_instance: Optional[str] = None,
        watermark_iso: Optional[str] = None,
        lsn_range: Optional[Tuple[str, str]] = None,
    ) -> str:
        """Build a NATIVE change-capture query — reading the change log, not polling.

        This is the difference between CDC and the watermark extraction that has been
        called CDC elsewhere in this codebase. A watermark query
        (``WHERE updated_at > x``) cannot see a DELETE at all — the row is simply
        gone, so the target keeps it forever — and it collapses several changes
        between polls into whatever the final state happened to be. Reading the
        change table returns every operation, deletes included.

        The result is shaped for the CDC consumption path that already exists
        (``load_mode: cdc`` -> merge + ``soft_delete_column``): a normalised
        ``_lakelogic_cdc_op`` column of insert/update/delete, so nothing downstream
        needs to know which database produced the feed.
        """
        provider = (provider or "").lower()

        if provider in ("sqlserver", "mssql", "azuresql", "azure_sql"):
            # cdc.fn_cdc_get_all_changes_<capture_instance>(from_lsn, to_lsn, 'all')
            # is the documented reader. The capture instance defaults to SQL Server's
            # own convention (schema_table) when not given.
            instance = capture_instance or table.replace(".", "_")
            if lsn_range:
                # A range already checked against the capture instance (_sqlserver_cdc_lsn_range):
                # fn_cdc_get_all_changes rejects a range outside it ("insufficient number of
                # arguments") instead of returning nothing.
                return (
                    f"SELECT {columns}, __$operation AS _lakelogic_cdc_op_raw, "
                    f"__$start_lsn AS _lakelogic_cdc_lsn, "
                    f"sys.fn_cdc_map_lsn_to_time(__$start_lsn) AS _lakelogic_cdc_ts "
                    f"FROM cdc.fn_cdc_get_all_changes_{instance}({lsn_range[0]}, {lsn_range[1]}, 'all') "
                    f"WHERE __$operation <> {self._SQLSERVER_CDC_BEFORE_IMAGE} "
                    f"ORDER BY __$start_lsn"
                )
            if watermark_iso:
                # Map a timestamp to the first LSN AFTER it, so a re-run does not
                # replay the change it already consumed.
                from_lsn = f"sys.fn_cdc_map_time_to_lsn('smallest greater than', CAST('{watermark_iso}' AS DATETIME2))"
            else:
                from_lsn = "sys.fn_cdc_get_min_lsn('" + instance + "')"
            return (
                f"SELECT {columns}, __$operation AS _lakelogic_cdc_op_raw, "
                f"__$start_lsn AS _lakelogic_cdc_lsn "
                f"FROM cdc.fn_cdc_get_all_changes_{instance}("
                f"{from_lsn}, sys.fn_cdc_get_max_lsn(), 'all') "
                f"WHERE __$operation <> {self._SQLSERVER_CDC_BEFORE_IMAGE} "
                f"ORDER BY __$start_lsn"
            )

        if provider in ("postgres", "postgresql"):
            # Postgres exposes changes through a logical replication slot rather than
            # a queryable function. Refused by name rather than silently falling back
            # to a watermark poll, which would look like CDC and miss every delete.
            raise NotImplementedError(
                "Postgres native CDC needs a logical replication slot (pgoutput/wal2json), "
                "which this source path cannot read — it issues ordinary SQL queries. "
                "Land the change feed first (Debezium -> Kafka, or a slot reader) and "
                "consume it with `load_mode: cdc`, which handles ops and deletes."
            )

        raise NotImplementedError(
            f"No native change-capture reader for provider '{provider}'. "
            "Supported: sqlserver/azuresql. For anything else, land the change feed "
            "and consume it with `load_mode: cdc`."
        )

    def _sqlserver_cdc_lsn_range(self, uri: str, instance: str, watermark_iso: Optional[str]):
        """``(from_lsn, to_lsn)`` hex literals for the next CDC read, or None if nothing is new.

        The CDC watermark is the COMMIT time of the last change consumed (``_lakelogic_cdc_ts``),
        mapped to the first LSN after it, and clamped to the capture instance's minimum LSN.
        Before 2026-10-07 the watermark came from a DATA column (e.g. ``updated_at``): mapped to an
        LSN it could fall before the capture instance existed, and SQL Server refused the whole read.
        """

        wm_expr = (
            f", CONVERT(VARCHAR(30), sys.fn_cdc_map_time_to_lsn('smallest greater than', "
            f"CAST('{watermark_iso}' AS DATETIME2)), 1) AS from_lsn"
            if watermark_iso
            else ""
        )
        q = (
            f"SELECT CONVERT(VARCHAR(30), sys.fn_cdc_get_min_lsn('{instance}'), 1) AS min_lsn, "
            f"CONVERT(VARCHAR(30), sys.fn_cdc_get_max_lsn(), 1) AS max_lsn{wm_expr}"
        )
        row = _read_database(q, uri).row(0, named=True)
        as_int = lambda h: int(h, 16) if h and h != "0x" else 0  # noqa: E731
        min_lsn, max_lsn = row["min_lsn"], row["max_lsn"]
        if not as_int(min_lsn):
            raise ValueError(f"CDC capture instance '{instance}' does not exist or has no valid range")
        start = min_lsn
        if watermark_iso:
            nxt = row.get("from_lsn")
            if not nxt or not as_int(nxt):
                return None  # no change committed after the watermark
            start = nxt if as_int(nxt) > as_int(min_lsn) else min_lsn
        if as_int(start) > as_int(max_lsn):
            return None
        return start, max_lsn

    def _normalise_cdc_ops(self, df: Any, provider: str) -> Any:
        """Map a provider's raw operation codes to insert/update/delete.

        Downstream (merge + soft-delete) must not care which database produced the
        feed, so the provider-specific code column is translated once, here.
        """
        provider = (provider or "").lower()
        if provider in ("sqlserver", "mssql", "azuresql", "azure_sql"):
            mapping = self._SQLSERVER_CDC_OPS
        elif provider in ("postgres", "postgresql"):
            mapping = self._POSTGRES_CDC_OPS
        else:
            return df

        raw = "_lakelogic_cdc_op_raw"
        try:
            import polars as pl

            if isinstance(df, (pl.DataFrame, pl.LazyFrame)):
                names = df.collect_schema().names() if isinstance(df, pl.LazyFrame) else df.columns
                if raw not in names:
                    return df
                return df.with_columns(
                    pl.col(raw).replace_strict(mapping, default=None).alias(self.CDC_OP_COLUMN)
                ).drop(raw)
        except Exception as exc:  # pragma: no cover - defensive
            logger.warning(f"Could not normalise CDC operations: {exc}")
        return df

    #: Normalised operation column produced by native change capture.
    CDC_OP_COLUMN = "_lakelogic_cdc_op"

    def _run_sftp_source(self) -> "ValidationResult":
        """Fetch files from an SFTP server declared in the contract, then validate.

        Called by :meth:`run_source` when ``source.type == "sftp"``. Before this, the
        SFTP connector existed but was wired to nothing — you had to call it yourself
        and hand the frame to ``run()``, so an SFTP drop-folder could not be expressed
        as a contract the way ``database`` and ``dlt`` sources can.

        Contract shape::

            source:
              type: sftp
              path: sftp://user@host:22/inbound/          # host + remote dir
              pattern: "orders_*.csv"                      # optional, default "*"
              format: csv                                  # csv | json | parquet
              options:
                private_key_path: ~/.ssh/id_ed25519        # or password
                known_hosts: ~/.ssh/known_hosts            # omit to use the default

        Credentials come from ``options`` (or the matching environment variables), and
        are never read from ``path`` beyond the username — a password embedded in a
        URI ends up in logs and run metadata.
        """
        from urllib.parse import urlparse

        from lakelogic.engines.integration_connectors import SFTPConnector

        src = self.contract.source
        raw = src.path or ""
        if not raw:
            raise ValueError("SFTP source requires 'source.path' (e.g. sftp://user@host/inbound/)")

        parsed = urlparse(raw if "://" in raw else f"sftp://{raw}")
        host = parsed.hostname
        if not host:
            raise ValueError(f"SFTP source path '{raw}' has no host. Expected sftp://user@host/dir")

        options = dict(getattr(src, "options", {}) or {})
        remote_dir = parsed.path or "/"
        pattern = getattr(src, "pattern", None) or "*"
        fmt = (getattr(src, "format", None) or "csv").lower()

        from lakelogic.core.materialization import sftp_credentials

        creds = sftp_credentials(options, parsed.username)
        username, password, key_path = creds["username"], creds["password"], creds["private_key_path"]

        # A password in the URI would be carried into logs and run metadata, so it is
        # refused rather than quietly accepted.
        if parsed.password:
            raise ValueError(
                "Do not put a password in source.path — it reaches logs and run "
                "metadata. Use options.password or LAKELOGIC_SFTP_PASSWORD."
            )

        connector = SFTPConnector(
            host=host,
            port=parsed.port or 22,
            username=username,
            password=password,
            private_key_path=key_path,
            # Default "" = verify against ~/.ssh/known_hosts. Only an explicit
            # `known_hosts: null` in the contract disables verification, and the
            # connector warns when it does.
            known_hosts=options["known_hosts"] if "known_hosts" in options else "",
        )

        # `load_mode: incremental` downloads only files the SERVER marks as modified since the
        # last run's watermark (the run log's `max_source_mtime`).
        modified_since = None
        if str(getattr(src, "load_mode", "full")).lower() == "incremental":
            modified_since = self._get_last_source_watermark()
            logger.info(
                f"SFTP incremental: only files modified after {modified_since}"
                if modified_since is not None
                else "SFTP incremental: first run, taking every matching file."
            )

        staging = self._sftp_staging_dir(options)
        logger.info(f"Running SFTP source: {host}:{parsed.port or 22}{remote_dir} pattern={pattern} format={fmt}")
        local_paths = connector.fetch_files(
            remote_dir,
            file_pattern=pattern,
            dest_dir=staging,
            modified_since=modified_since,
        )
        if not local_paths:
            # Nothing new on the server: skip, exactly as a landing folder with no new files.
            logger.info("SFTP: no new files since the last run; skipping.")
            self._write_empty_run_log("no_new_data")
            self._run_log_already_written = True
            return ValidationResult(self._empty_frame(), self._empty_frame(), self._empty_frame())

        # The files keep the server's modification times, so the landing reader - the engine's
        # own (Polars, DuckDB, Spark), with the contract's format options - reads them and
        # records the newest as the next watermark, as it does for any landed file. Until 1.83
        # SFTP had a pandas reader of its own: format options were ignored and only csv, json
        # and parquet could be read.
        return self.run_source(f"{staging}/{pattern}", _staged=True)

    def _sftp_staging_dir(self, options: Dict[str, Any]) -> str:
        """A fresh folder for this run's downloads.

        ``options.staging_path`` names where (a Volume or lakehouse Files path on Spark, where
        the executors must be able to read what the driver downloaded); it is required on Spark
        for that reason. Elsewhere the default is a local temporary folder. Earlier runs' folders
        under it are removed first; this run's stay, because a lazy reader may still read them
        when the frame is written.
        """
        import shutil
        import tempfile
        import uuid

        root = str(options.get("staging_path") or "").strip()
        if not root:
            if self.engine_name in ("spark", "pyspark"):
                raise ValueError(
                    "An SFTP source on Spark needs source.options.staging_path: a folder the cluster "
                    "can read (a Volume or lakehouse Files path). Files are downloaded there, then read "
                    "by Spark like any landing folder."
                )
            dataset = re.sub(r"[^A-Za-z0-9_.-]+", "_", str(getattr(self.contract, "dataset", None) or "sftp"))
            root = str(Path(tempfile.gettempdir()) / "lakelogic-sftp" / dataset)
        base = Path(root)
        base.mkdir(parents=True, exist_ok=True)
        for old in base.glob("run-*"):
            shutil.rmtree(old, ignore_errors=True)
        run_dir = base / f"run-{uuid.uuid4().hex[:12]}"
        run_dir.mkdir(parents=True)
        return run_dir.as_posix()

    def _run_database_source(self) -> "ValidationResult":
        """Extract data natively via Polars, DuckDB, or Spark, then run validation.

        Called by :meth:`run_source` when ``source.type == "database"``.

        Supports:
          - PostgreSQL, MySQL, SQL Server, Oracle, SQLite via URI auto-detection.
          - Incremental CDC via ``load_mode: incremental`` + ``watermark_field``.
          - Memory-bounded ingestion of large tables:
              * polars: driver-side chunk loop via ``options.fetch_size`` (SQLAlchemy iterator).
              * spark:  ``options.fetch_size`` -> JDBC ``fetchsize``; Spark streams partitions
                across executors, and ``options.partition_column`` + ``partition_num``
                (+ ``partition_lower_bound`` / ``partition_upper_bound``) enable a parallel read.
              * duckdb: the native scanner streams the scan, so ``fetch_size`` is a no-op.
          - Parallel partitioned reads via ``options.partition_column`` + ``partition_num``.

        Note: engine reach differs by connector (polars=ConnectorX/ADBC, duckdb=scan
        extensions, spark=JDBC driver jar), so a given dialect may require different
        drivers on different engines.
        """
        import polars as pl

        contract_title = (
            self.contract.info.title if self.contract.info else (self.contract.dataset or "database_source")
        )
        logger.info(f"Running database source for contract: {contract_title} via engine={self.engine_name}")

        dataset = self.contract.dataset
        if not dataset:
            raise ValueError("Database source requires 'dataset' to be defined in contract to use as table name")

        # `env:VAR` / `${ENV:VAR}` keep the credentials out of the contract (the materialization
        # targets already resolved these; the database source took the URI literally).
        from lakelogic.core.materialization import _resolve_env_value

        uri = _sqlite_absolute(_resolve_env_value(self.contract.source.path))
        if not uri:
            raise ValueError("Database source requires 'source.path' connection URI")

        # ── Options extraction ───────────────────────────────
        options = getattr(self.contract.source, "options", {}) or {}
        if str(uri).lower().startswith(("mongodb://", "mongodb+srv://")):
            return self._run_mongodb_source(uri, dataset, options)
        partition_column = options.get("partition_column")
        # Whole numbers written as text ("20", as a quoted YAML value or a filled-in parameter) are
        # numbers: the Polars chunk loop compared the text with an int and failed (2026-10-22).
        partition_num = _whole_number(options.get("partition_num"), "partition_num")
        fetch_size = _whole_number(options.get("fetch_size"), "fetch_size")

        # ── Column projection from contract model ────────────
        # Push column selection down to the database query so we only
        # transfer the fields declared in the contract over the wire.
        columns = "*"
        # MySQL and MariaDB read "id" as text, not a column: every read failed there (2026-12-25).
        _mysql = str(uri).lower().startswith(("mysql", "mariadb"))
        _q = "`" if _mysql else '"'
        model = getattr(self.contract, "model", None)
        if model and getattr(model, "fields", None):
            col_names = [f.name for f in model.fields if f.name]
            # Ensure the watermark field is always fetched even if
            # it was omitted from the model (needed for CDC tracking).
            wf = getattr(self.contract.source, "watermark_field", None)
            if wf and wf not in col_names:
                col_names.append(wf)
            if col_names:
                columns = ", ".join(f"{_q}{c}{_q}" for c in col_names)
                logger.info(f"Column projection: selecting {len(col_names)} fields from contract model")

        custom_query = getattr(self.contract.source, "query", None)
        if custom_query:
            query = f"SELECT {columns} FROM ({custom_query}) AS _lakelogic_src"
        else:
            _table = _quote_table_name(dataset)
            query = f"SELECT {columns} FROM {_table.replace(chr(34), _q) if _mysql else _table}"

        load_mode = getattr(self.contract.source, "load_mode", "full")
        watermark_field = getattr(self.contract.source, "watermark_field", None)

        # ── Native change capture ────────────────────────────
        # `load_mode: cdc` + `options.cdc_provider` reads the database's own change
        # log instead of polling a watermark column. Declared through `options`
        # (a free-form dict in the OLC model) so no schema change is needed and an
        # older runtime simply ignores it rather than failing to load the contract.
        cdc_provider = options.get("cdc_provider")
        if load_mode == "cdc" and cdc_provider:
            _wm = self._get_last_source_watermark()
            _wm_iso = None
            if _wm is not None:
                from datetime import datetime, timezone

                _wm_iso = datetime.fromtimestamp(_wm, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")
            lsn_range = None
            if str(cdc_provider).lower() in ("sqlserver", "mssql", "azuresql", "azure_sql"):
                instance = options.get("cdc_capture_instance") or dataset.replace(".", "_")
                lsn_range = self._sqlserver_cdc_lsn_range(uri, instance, _wm_iso)
                if lsn_range is None:
                    self._cdc_provider = cdc_provider
                    empty = self._handle_empty_source(f"database://{dataset}", "No new CDC changes")
                    if empty is not None:
                        return empty
                    raise FileNotFoundError(f"No new CDC changes for {dataset}")
            query = self._build_cdc_query(
                provider=cdc_provider,
                table=dataset,
                columns=columns,
                capture_instance=options.get("cdc_capture_instance"),
                watermark_iso=_wm_iso,
                lsn_range=lsn_range,
            )
            self._cdc_provider = cdc_provider
            logger.info(
                f"Native CDC read via '{cdc_provider}' "
                f"({'incremental from ' + _wm_iso if _wm_iso else 'from earliest available change'}). "
                "Deletes are captured; the watermark poll cannot see them."
            )

        watermark = None
        _rp_from = getattr(self, "_reprocess_from", None)
        _rp_to = getattr(self, "_reprocess_to", None)
        _rp_col = (
            getattr(getattr(self.contract, "materialization", None), "reprocess_date_column", None) or watermark_field
        )
        _rp_vals = getattr(self, "_reprocess_values", None) and getattr(self, "_reprocess_column", None)
        if load_mode == "incremental" and ((_rp_from or _rp_to) and _rp_col or _rp_vals):
            # A reprocess re-reads its window, not what is newer than the watermark: the
            # watermark would skip every row the window asks for (2026-12-21).
            _bounds = []
            if _rp_from and _rp_col:
                _bounds.append(f"{_rp_col} >= '{_rp_from}'")
            if _rp_to and _rp_col:
                _end = _rp_to if "T" in _rp_to or " " in _rp_to else f"{_rp_to} 23:59:59.999999"
                _bounds.append(f"{_rp_col} <= '{_end}'")
            _vals = getattr(self, "_reprocess_values", None)
            _vcol = getattr(self, "_reprocess_column", None)
            if _vals and _vcol:
                # Named records: pushed to the database, so only their rows are read.
                _in = ", ".join("'" + str(v).replace("'", "''") + "'" for v in _vals)
                _text = "CHAR(255)" if _mysql else "VARCHAR(255)"
                _bounds.append(f"CAST({_vcol} AS {_text}) IN ({_in})")
            query += " WHERE " + " AND ".join(_bounds)
            logger.info(f"Reprocess window: {' AND '.join(_bounds)} (the watermark is not used)")
        elif load_mode == "incremental":
            if not watermark_field:
                raise ValueError("Incremental load mode requires 'source.watermark_field' in contract config")

            if not (getattr(self.contract, "metadata", None) or {}).get("run_log_table"):
                logger.warning(
                    "load_mode: incremental needs a run log (metadata.run_log_table) to remember the last "
                    f"{watermark_field}; without one, every run is a full extraction."
                )
            watermark = self._get_last_source_watermark()
            if watermark is not None:
                # _get_last_source_watermark returns a float (Unix epoch).
                # Convert to ISO-8601 so the SQL WHERE clause is valid for
                # TIMESTAMP / DATETIME columns in all database dialects.
                from datetime import datetime, timezone

                # A plain UTC timestamp, no offset: Azure SQL's datetime2 rejects '...+00:00', and
                # Postgres/MySQL read it as the same instant for a UTC (naive) column.
                watermark_iso = datetime.fromtimestamp(watermark, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")
                query += f" WHERE {watermark_field} > '{watermark_iso}'"
                logger.info(f"Incremental mode active. Appending filter: WHERE {watermark_field} > '{watermark_iso}'")
            else:
                logger.info("Incremental mode: First run detected. Running full table extraction.")

        # ── Execute via chosen engine ────────────────────────
        if self.engine_name == "polars":
            if fetch_size:
                # SEMANTICS (important): fetch_size bounds the DB round-trip and
                # the per-chunk validation working set — NOT the final write.
                # Each chunk is validated independently in memory, then ALL
                # chunks are concatenated and materialized ONCE at the end of the
                # run (accumulate-then-write, see Runner._run_contract_stage).
                # Consequences an operator must know:
                #   * All-or-nothing: a failure in any chunk aborts the whole run
                #     BEFORE materialize() runs — the target is left untouched (no
                #     partial rows, no rollback needed) but every chunk's in-memory
                #     progress is discarded.
                #   * Not resumable: there is no per-chunk checkpoint; a re-run
                #     restarts from the last committed incremental watermark (or
                #     row 0 on a full load), never mid-fetch.
                #   * The WRITE is not memory-bounded: pl.concat below buffers the
                #     entire good/bad result, so a genuinely huge load can still
                #     OOM at the concat/write even though each chunk was small.
                # For large or failure-prone loads, prefer the checkpointed
                # micro-batch path (commit-per-chunk, resumable, memory-bounded
                # writes) — see docs/specs/streaming-contracts.md,
                # "Failure & Resumability".
                logger.info(
                    f"Batch execution active: fetching in {fetch_size}-row chunks "
                    f"(SQLAlchemy yield_per). Chunks are validated independently, then "
                    f"combined and written ONCE at end — all-or-nothing, not resumable "
                    f"mid-run (a failure in any chunk discards the whole run)."
                )
                try:
                    import sqlalchemy

                    sa_engine = sqlalchemy.create_engine(_sqlalchemy_db_uri(uri)).execution_options(
                        yield_per=fetch_size
                    )

                    all_good: list = []
                    all_bad: list = []
                    batch_idx = 0
                    with sa_engine.connect() as conn:
                        # pl.read_database natively supports iterating batches
                        # when given an SQLAlchemy connection object.
                        for chunk_df in pl.read_database(
                            query, connection=conn, iter_batches=True, batch_size=fetch_size
                        ):
                            batch_idx += 1
                            logger.info(f"Processing database chunk {batch_idx} ({chunk_df.height} rows)...")

                            chunk_df = self._normalise_cdc_ops(chunk_df, getattr(self, "_cdc_provider", None))
                            self._capture_db_watermark(chunk_df)
                            res = self.run(chunk_df, source_path=f"database://{dataset}")
                            all_good.append(res.good)
                            all_bad.append(res.bad)

                    if batch_idx == 0:
                        logger.warning("Query returned zero rows. Returning empty result.")
                        return ValidationResult(pl.DataFrame(), pl.DataFrame())

                    combined_good = pl.concat(all_good) if all_good else pl.DataFrame()
                    combined_bad = pl.concat(all_bad) if all_bad else pl.DataFrame()
                    logger.info(
                        f"Batch ingestion complete across {batch_idx} chunks. "
                        f"Good: {combined_good.height}, Bad: {combined_bad.height}"
                    )
                    return ValidationResult(combined_good, combined_bad)

                except ImportError as e:
                    # Name the module that is actually missing. This used to say "requires
                    # SQLAlchemy" for ANY ImportError, so a missing `greenlet` (which polars'
                    # database reader needs via sqlalchemy.ext.asyncio) read as a missing
                    # SQLAlchemy that was in fact installed.
                    missing = getattr(e, "name", None) or "a dependency"
                    raise ImportError(
                        f"Batched database extraction could not import {missing}: {e}. "
                        'Install the extra that declares it: pip install "lakelogic[sql]" '
                        "(or [databases] / [postgresql] / [mysql] / [azuresql] for the drivers too)."
                    ) from e
                except Exception as e:
                    raise RuntimeError(f"Polars batched DB extraction failed. Error: {e}")

            else:
                # Eager / parallel processing
                kwargs = {}
                if partition_column and partition_num:
                    kwargs["partition_on"] = partition_column
                    kwargs["partition_num"] = partition_num
                    kwargs["engine"] = "connectorx"
                    logger.info(
                        f"Running parallel extraction partitioned on '{partition_column}' ({partition_num} slices)."
                    )

                try:
                    logger.debug(f"Executing Polars read_database_uri: {query}")
                    # Reading in parallel slices is ConnectorX's own feature; everything else can use a driver.
                    df = pl.read_database_uri(query, uri, **kwargs) if kwargs else _read_database(query, uri)
                except Exception as e:
                    tip = " (Tip: partition_column needs ConnectorX: pip install connectorx)" if kwargs else ""
                    raise RuntimeError(f"Polars DB extraction failed.{tip} Error: {e}") from e

        elif self.engine_name == "duckdb":
            # The SAME query the other engines run (projection, source.query, incremental and CDC
            # filters), executed IN the database. The old code called `postgres_scan(uri, table)`:
            # current DuckDB needs (dsn, schema, table), so every database read failed; it also
            # ignored source.query, the column list and CDC, and sent SQL Server and Oracle URIs to
            # the Postgres scanner (DuckDB has no SQL Server reader). Found against Azure, 2026-10-07.
            dialect = uri.split("://")[0].lower()
            try:
                if dialect.startswith(("postgres", "mysql", "mariadb")):
                    ext = "postgres" if dialect.startswith("postgres") else "mysql"
                    attach_uri = uri.replace("postgresql+psycopg2://", "postgresql://").replace(
                        "mysql+pymysql://", "mysql://"
                    )
                    attach_uri = re.sub(r"^mariadb(\+\w+)?://", "mysql://", attach_uri, flags=re.I)
                    con = _duckdb_with_extension(ext)
                    if con is None:
                        df = _read_database(query, attach_uri)
                    else:
                        con.sql(
                            f"ATTACH '{attach_uri.replace(chr(39), chr(39) * 2)}' AS __ll_src (TYPE {ext}, READ_ONLY)"
                        )
                        q = query.replace(chr(39), chr(39) * 2)
                        df = con.sql(f"SELECT * FROM {ext}_query('__ll_src', '{q}')").pl()
                        con.close()
                elif dialect.startswith("sqlite"):
                    path = uri.split("://", 1)[1].lstrip("/") if "://" in uri else uri
                    path = "/" + path if uri.startswith("sqlite:////") else path
                    con = _duckdb_with_extension("sqlite")
                    if con is None:
                        df = _read_sqlite(query, path)
                    else:
                        con.sql(f"ATTACH '{path.replace(chr(39), chr(39) * 2)}' AS __ll_src (TYPE sqlite, READ_ONLY)")
                        con.sql("USE __ll_src")
                        df = con.sql(query).pl()
                        con.close()
                else:
                    # SQL Server, Oracle…: DuckDB has no reader, so read with the connector the polars
                    # path uses; the frame then runs through the DuckDB engine like any other input.
                    df = _read_database(query, uri)
            except Exception as e:
                raise RuntimeError(f"DuckDB database extraction failed ({dialect}). Error: {e}") from e

        elif self.engine_name == "spark":
            # Spark reads via JDBC. Unlike the polars driver-side chunk loop, Spark
            # streams partitions across executors, so memory stays bounded natively;
            # `fetch_size` maps to the JDBC `fetchsize` (rows per round-trip), and
            # true parallelism comes from a partitioned read when bounds are given.
            from pyspark.sql import SparkSession

            spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
            jdbc = _sqlalchemy_uri_to_jdbc(uri)

            reader = (
                spark.read.format("jdbc")
                .option("url", jdbc["url"])
                .option("driver", jdbc["driver"])
                .option("dbtable", f"({query}) AS lakelogic_src")
                .option("fetchsize", int(fetch_size) if fetch_size else 10000)
            )
            if jdbc.get("user"):
                reader = reader.option("user", jdbc["user"])
            if jdbc.get("password"):
                reader = reader.option("password", jdbc["password"])

            # Optional parallel partitioned read (the real Spark scaling lever).
            # Requires the column plus both bounds; otherwise Spark uses 1 partition.
            p_lower = options.get("partition_lower_bound")
            p_upper = options.get("partition_upper_bound")
            if partition_column and partition_num and p_lower is not None and p_upper is not None:
                reader = (
                    reader.option("partitionColumn", partition_column)
                    .option("numPartitions", int(partition_num))
                    .option("lowerBound", str(p_lower))
                    .option("upperBound", str(p_upper))
                )
                logger.info(
                    f"Spark JDBC parallel read: partitionColumn={partition_column}, "
                    f"numPartitions={partition_num} (bounds {p_lower}..{p_upper})."
                )
            else:
                logger.info(
                    f"Spark JDBC read via {jdbc['driver']} "
                    f"(fetchsize={int(fetch_size) if fetch_size else 10000}). Spark streams "
                    "partitions across executors — memory stays bounded with no driver-side loop."
                )

            try:
                df = reader.load()
            except Exception as e:
                msg = str(e)
                if any(k in msg for k in ("ClassNotFoundException", "No suitable driver", "Could not load")):
                    raise RuntimeError(
                        f"Spark could not find the JDBC driver '{jdbc['driver']}'. Add the driver jar "
                        f"to your Spark session, e.g. spark.jars.packages='{jdbc['jar_hint']}' "
                        "(or --packages / spark.jars). Original error: " + msg
                    ) from e
                raise RuntimeError(f"Spark JDBC extraction failed. Error: {msg}") from e

            logger.info(f"database (spark jdbc): loaded columns {df.columns}")
            df = self._normalise_cdc_ops(df, getattr(self, "_cdc_provider", None))
            self._capture_db_watermark(df)
            df = self._apply_source_flatten(df)
            return self.run(df, source_path=f"database://{dataset}")

        else:
            raise ValueError("Database source natively supports engines 'polars', 'duckdb', and 'spark'.")

        logger.info(f"database: loaded {df.height} rows, {df.width} columns")

        df = self._normalise_cdc_ops(df, getattr(self, "_cdc_provider", None))
        self._capture_db_watermark(df)
        df = self._apply_source_flatten(df)

        return self.run(
            df,
            source_path=f"database://{dataset}",
        )

    def _stream_checkpoint(self, options: Dict[str, Any], fallback: str) -> str:
        """``options.checkpoint``, else ``$LAKELOGIC_CHECKPOINT_ROOT/<dataset>``, else
        ``_checkpoints/<dataset>`` beside the contract."""
        name = self.contract.dataset or getattr(getattr(self.contract, "info", None), "title", None) or fallback
        _root = os.environ.get("LAKELOGIC_CHECKPOINT_ROOT", "").rstrip("/")
        base = Path(getattr(self, "_explicit_contract_path", None) or ".").resolve()
        base = base.parent if base.suffix else base
        return str(options.get("checkpoint") or (f"{_root}/{name}" if _root else base / "_checkpoints" / str(name)))

    def _file_stream(self, spark: Any, folder: str, fmt: str, o: Dict[str, Any], checkpoint: str) -> Any:
        """The folder as a stream DataFrame, every column text (Bronze keeps what landed).

        Databricks: Auto Loader (``cloudFiles``) — it tracks files itself and keeps the inferred
        schema beside the checkpoint. Elsewhere: Spark's file stream, with the schema of a one-off
        read of the folder as text (a file stream needs its schema up front).
        """
        readers = {
            "csv": "csv",
            "tsv": "csv",
            "json": "json",
            "jsonl": "json",
            "ndjson": "json",
            "parquet": "parquet",
            "avro": "avro",
            "xml": "xml",
        }
        spark_fmt = readers.get(fmt)
        if not spark_fmt:
            raise ValueError(f"kind: files cannot stream format '{fmt}'; use csv, json, parquet, avro or xml")
        opts: Dict[str, str] = {}
        if spark_fmt == "csv":
            opts["header"] = str(o.get("header", True)).lower()
            opts["sep"] = str(o.get("delimiter") or ("\t" if fmt == "tsv" else ","))
            # A quoted value may hold a line break, as the landing reader allows: read line by
            # line, 196 of 200 driver profiles split at their address and lost `status` (2026-10-27).
            opts["multiLine"] = "true"
            opts["escape"] = '"'
        if spark_fmt == "json" and o.get("multiline"):
            opts["multiLine"] = "true"
        if o.get("max_files_per_trigger"):
            opts["maxFilesPerTrigger"] = str(int(o["max_files_per_trigger"]))
        if os.environ.get("DATABRICKS_RUNTIME_VERSION"):
            reader = (
                spark.readStream.format("cloudFiles")
                .option("cloudFiles.format", spark_fmt)
                .option("cloudFiles.schemaLocation", f"{checkpoint}/_schema")
                .option("cloudFiles.inferColumnTypes", "false")
            )
            for k, v in opts.items():
                reader = reader.option("cloudFiles.maxFilesPerTrigger" if k == "maxFilesPerTrigger" else k, v)
            return _with_input_file(reader.load(folder))
        from pyspark.sql.types import StringType, StructField, StructType

        # Landing folders nest files in partition folders (y_2024/m_12/...); Auto Loader looks
        # in them by itself, Spark's file stream only when told.
        opts["recursiveFileLookup"] = "true"
        batch_opts = {k: v for k, v in opts.items() if k != "maxFilesPerTrigger"}
        sample = spark.read.format(spark_fmt).options(**batch_opts).load(folder)
        schema = StructType([StructField(f.name, StringType(), True) for f in sample.schema.fields])
        return _with_input_file(spark.readStream.format(spark_fmt).options(**opts).schema(schema).load(folder))

    def _run_cloud_stream_source(self) -> "ValidationResult":
        """Drain an Amazon Kinesis stream or a Google Pub/Sub subscription (``source.type: stream``,
        ``options.kind: kinesis`` / ``pubsub``) on Databricks, micro-batch by micro-batch, like a
        Kafka topic: JSON records become the
        contract's fields, an unreadable record is quarantined, the position is kept in the
        checkpoint (2026-10-27)."""
        from lakelogic.core.stream_sink import SparkStreamSink, kinesis_json_stream, pubsub_json_stream
        from pyspark.sql import SparkSession

        fields = [f.name for f in (self.contract.model.fields if self.contract.model else [])]
        spark = SparkSession.builder.getOrCreate()
        if _stream_kind(self.contract.source) == "pubsub":
            cfg = _pubsub_stream_settings(self.contract.source)
            checkpoint = self._stream_checkpoint({"checkpoint": cfg["checkpoint"]}, cfg["subscription"])
            stream = pubsub_json_stream(
                spark, cfg["subscription"], fields, topic=cfg["topic"], project=cfg["project"], **cfg["auth"]
            )
            logger.info(
                f"stream source: pubsub subscription '{cfg['subscription']}' in {cfg['project']} "
                f"(checkpoint {checkpoint})"
            )
        else:
            cfg = _kinesis_stream_settings(self.contract.source)
            checkpoint = self._stream_checkpoint({"checkpoint": cfg["checkpoint"]}, cfg["stream"])
            stream = kinesis_json_stream(
                spark,
                cfg["stream"],
                fields,
                region=cfg["region"],
                starting_position=cfg["starting_position"],
                **cfg["auth"],
            )
            logger.info(f"stream source: kinesis stream '{cfg['stream']}' in {cfg['region']} (checkpoint {checkpoint})")
        continuous = cfg["trigger"] in ("continuous", "processing_time")
        sink = SparkStreamSink(
            stream_df=stream,
            checkpoint_location=checkpoint,
            trigger="processing_time" if continuous else "available_now",
            processing_time=cfg["processing_time"] or ("30 seconds" if continuous else None),
            processor=self,
        )
        _q_before = self._quarantine_row_count()
        self._pin_stream_run_id()
        _query = sink.run()
        summary = self._spark_stream_summary(sink, _query, _q_before) or {
            "batches": len(sink.batches),
            "source_count": sum(b.source_count or 0 for b in sink.batches),
            "good_count": sum(b.good_count for b in sink.batches),
            "bad_count": sum(b.bad_count for b in sink.batches),
            "superseded_count": sum(b.superseded_count for b in sink.batches),
        }
        logger.info(f"stream source: {summary}")
        self._write_stream_run_log(summary)
        result = ValidationResult(self._empty_frame(), self._empty_frame())
        result.stream_summary = summary
        return result

    def _run_cloud_stream_python(self) -> "ValidationResult":
        """Drain a Pub/Sub subscription or a Kinesis stream without Spark (Polars / DuckDB).

        ``StreamSink`` validates and writes each micro-batch, then commits: Pub/Sub messages are
        acknowledged only after that commit (an unacknowledged message is redelivered); Kinesis
        keeps each shard's last sequence number in the checkpoint. At-least-once, like Kafka.
        """
        from lakelogic.core.stream_sink import KinesisShardSource, PubSubAckSource, StreamSink, checkpoint_store_for

        kind = _stream_kind(self.contract.source)
        if kind == "pubsub":
            cfg = _pubsub_stream_settings(self.contract.source)
            fallback = cfg["subscription"]
            source: Any = PubSubAckSource(
                cfg["subscription"], project=cfg["project"], credentials_info=cfg["credentials_info"]
            )
            logger.info(f"stream source: pubsub subscription '{cfg['subscription']}' in {cfg['project']}")
        else:
            cfg = _kinesis_stream_settings(self.contract.source)
            fallback = cfg["stream"]
            a = cfg["auth"]
            source = KinesisShardSource(
                cfg["stream"],
                region=cfg["region"],
                starting_position=cfg["starting_position"],
                role_arn=a.get("roleArn"),
                access_key_id=a.get("awsAccessKey"),
                secret_access_key=a.get("awsSecretKey"),
            )
            logger.info(f"stream source: kinesis stream '{cfg['stream']}' in {cfg['region']}")
        name = self.contract.dataset or getattr(getattr(self.contract, "info", None), "title", None) or fallback
        base = Path(getattr(self, "_explicit_contract_path", None) or ".").resolve()
        base = base.parent if base.suffix else base
        _root = os.environ.get("LAKELOGIC_CHECKPOINT_ROOT", "").rstrip("/")
        checkpoint = str(cfg["checkpoint"] or (f"{_root}/{name}" if _root else base / "_checkpoints" / str(name)))
        if "://" not in checkpoint:
            checkpoint = checkpoint if checkpoint.endswith((".sqlite", ".db")) else checkpoint + ".sqlite"
            Path(checkpoint).parent.mkdir(parents=True, exist_ok=True)
        continuous = cfg["trigger"] in ("continuous", "processing_time")
        sink = StreamSink(
            source=source,
            engine=self.engine_name,
            processor=self,
            checkpoint=checkpoint_store_for(checkpoint),
            checkpoint_key=f"stream::{name}",
            batch_size=cfg["batch_size"],
        )
        s = sink.run("continuous" if continuous else "available_now")
        summary = {
            "batches": s.batches,
            "source_count": s.source_count,
            "good_count": s.good_count,
            "bad_count": s.bad_count,
            "superseded_count": s.superseded_count,
            "cursor": s.cursor,
        }
        logger.info(f"stream source: {summary}")
        self._write_stream_run_log(summary)
        result = ValidationResult(self._empty_frame(), self._empty_frame())
        result.stream_summary = summary
        return result

    def _run_file_stream_source(self) -> "ValidationResult":
        """Read a landing folder as a stream (``source.type: stream``, ``options.kind: files``): each
        new file is read once, validated and written like a Kafka micro-batch, its place kept in the
        checkpoint. With ``trigger: available_now`` a run reads what landed since the last one and
        stops — the first load and every incremental load in one job (2026-10-27).
        """
        from lakelogic.core.stream_sink import SparkStreamSink
        from pyspark.sql import SparkSession

        src = self.contract.source
        o = dict(getattr(src, "options", None) or {})
        folder = str(getattr(src, "path", "") or "").strip()
        if not folder:
            raise ValueError("kind: files needs source.path (the landing folder)")
        fmt = str(getattr(src, "format", None) or "csv").lower()
        checkpoint = _spark_checkpoint(self._stream_checkpoint(o, folder.rstrip("/").rsplit("/", 1)[-1]), folder)
        trigger = str(o.get("trigger") or "available_now")
        continuous = trigger in ("continuous", "processing_time")
        spark = SparkSession.builder.getOrCreate()
        # Auto Loader keeps its own record of files and does not say which a run read, so the
        # folder is listed BEFORE the run: `post_ingestion` (PipelineRunner) cleans those files
        # after a successful run, and a file that lands during it waits for the next one.
        from lakelogic.pipeline import landing_lifecycle as _ll

        # A file an earlier run left behind is retried by the pipeline before this run; leave it
        # out here, so a still-stuck one is not tried twice (or fail a blocking cleanup every run).
        _orphans = getattr(self, "_orphaned_files", None) or set()
        self._stream_landing_files = [] if continuous else [f for f in _ll.list_folder(folder) if f not in _orphans]
        stream = self._file_stream(spark, folder, fmt, o, checkpoint)
        logger.info(f"stream source: files ({fmt}) in '{folder}' (checkpoint {checkpoint})")
        sink = SparkStreamSink(
            stream_df=stream,
            checkpoint_location=checkpoint,
            trigger="processing_time" if continuous else "available_now",
            processing_time=o.get("processing_time") or ("30 seconds" if continuous else None),
            processor=self,
        )
        _q_before = self._quarantine_row_count()
        self._pin_stream_run_id()
        _query = sink.run()
        summary = self._spark_stream_summary(sink, _query, _q_before) or {
            "batches": len(sink.batches),
            "source_count": sum(b.source_count or 0 for b in sink.batches),
            "good_count": sum(b.good_count for b in sink.batches),
            "bad_count": sum(b.bad_count for b in sink.batches),
            "superseded_count": sum(b.superseded_count for b in sink.batches),
        }
        logger.info(f"stream source: {summary}")
        self._write_stream_run_log(summary)
        result = ValidationResult(self._empty_frame(), self._empty_frame())
        result.stream_summary = summary
        return result

    def _run_delta_stream_source(self) -> "ValidationResult":
        """Read a Delta table as a stream (``source.type: stream``, ``options.kind: delta``) and process
        each micro-batch like a Kafka one: validated, written (good rows to the target, bad to
        quarantine), the position kept in the checkpoint. The Silver of a streaming Bronze: rows are
        read by position, not by a timestamp watermark, so equal or late timestamps are not missed.
        """
        from lakelogic.core.stream_sink import SparkStreamSink
        from pyspark.sql import SparkSession

        src = self.contract.source
        o = dict(getattr(src, "options", None) or {})
        table = str(o.get("table") or getattr(src, "path", "") or "").removeprefix("table:").strip()
        if not table:
            raise ValueError(f"kind: {_stream_kind(src)} needs source.options.table (or source.path)")
        name = self.contract.dataset or getattr(getattr(self.contract, "info", None), "title", None) or table
        _root = os.environ.get("LAKELOGIC_CHECKPOINT_ROOT", "").rstrip("/")
        base = Path(getattr(self, "_explicit_contract_path", None) or ".").resolve()
        base = base.parent if base.suffix else base
        checkpoint = str(o.get("checkpoint") or (f"{_root}/{name}" if _root else base / "_checkpoints" / str(name)))
        trigger = str(o.get("trigger") or "available_now")
        continuous = trigger in ("continuous", "processing_time")
        spark = SparkSession.builder.getOrCreate()
        kind = _stream_kind(src) or "delta"
        if kind == "iceberg":
            # An Iceberg stream reads APPENDED snapshots; one that overwrites or deletes stops it
            # unless skipped. A bronze stream only appends, so those snapshots carry nothing new.
            stream = (
                spark.readStream.format("iceberg")
                .option("streaming-skip-overwrite-snapshots", "true")
                .option("streaming-skip-delete-snapshots", "true")
                .load(table)
            )
        else:
            stream = spark.readStream.format("delta").table(table)
        logger.info(f"stream source: {kind} table '{table}' (checkpoint {checkpoint})")
        sink = SparkStreamSink(
            stream_df=stream,
            checkpoint_location=checkpoint,
            trigger="processing_time" if continuous else "available_now",
            processing_time=o.get("processing_time") or ("30 seconds" if continuous else None),
            processor=self,
        )
        _q_before = self._quarantine_row_count()
        self._pin_stream_run_id()
        _query = sink.run()
        summary = self._spark_stream_summary(sink, _query, _q_before) or {
            "batches": len(sink.batches),
            "source_count": sum(b.source_count or 0 for b in sink.batches),
            "good_count": sum(b.good_count for b in sink.batches),
            "bad_count": sum(b.bad_count for b in sink.batches),
            "superseded_count": sum(b.superseded_count for b in sink.batches),
        }
        logger.info(f"stream source: {summary}")
        self._write_stream_run_log(summary)
        result = ValidationResult(self._empty_frame(), self._empty_frame())
        result.stream_summary = summary
        return result

    def _run_kafka_stream_source(self) -> "ValidationResult":
        """Drain a Kafka / Event Hubs topic declared in the contract, micro-batch by micro-batch.

        Polars / DuckDB: ``StreamSink`` + ``KafkaOffsetSource`` (offsets in a SQLite checkpoint).
        Spark: Structured Streaming — ``kafka_json_stream`` + ``SparkStreamSink`` (Spark checkpoint).
        Every micro-batch is validated and WRITTEN here (good rows to the target, bad rows to
        quarantine) and the position is committed after the write, so the next run continues where
        this one stopped. Returns an empty result (the rows are already written) with
        ``.stream_summary``.
        """
        from lakelogic.core.stream_sink import (
            KafkaOffsetSource,
            SparkStreamSink,
            StreamSink,
            checkpoint_store_for,
            kafka_json_stream,
        )

        cfg = _kafka_stream_settings(self.contract.source)
        name = self.contract.dataset or getattr(getattr(self.contract, "info", None), "title", None) or cfg["topic"]
        base = Path(getattr(self, "_explicit_contract_path", None) or ".").resolve()
        base = base.parent if base.suffix else base
        # A deployment target can name one durable root for every stream (a container's disk is
        # thrown away after each run); the contract's own `checkpoint` still wins.
        _root = os.environ.get("LAKELOGIC_CHECKPOINT_ROOT", "").rstrip("/")
        checkpoint = str(cfg["checkpoint"] or (f"{_root}/{name}" if _root else base / "_checkpoints" / str(name)))
        logger.info(
            f"stream source: {cfg['kind']} topic '{cfg['topic']}' at {cfg['brokers']} (checkpoint {checkpoint})"
        )
        auth = cfg["auth"]
        continuous = cfg["trigger"] in ("continuous", "processing_time")

        if self.engine_name == "spark":
            from pyspark.sql import SparkSession

            opts: Dict[str, Any] = {}
            if auth.get("security_protocol"):
                opts["kafka.security.protocol"] = auth["security_protocol"]
            if auth.get("sasl_mechanism"):
                opts["kafka.sasl.mechanism"] = auth["sasl_mechanism"]
            if auth.get("sasl_password") is not None:
                opts["kafka.sasl.jaas.config"] = (
                    f"{_plain_login_module()} required "
                    f'username="{_jaas_quote(auth.get("sasl_username", ""))}" '
                    f'password="{_jaas_quote(auth["sasl_password"])}";'
                )
            if cfg["max_offsets_per_trigger"]:
                opts["maxOffsetsPerTrigger"] = str(cfg["max_offsets_per_trigger"])
            fields = [f.name for f in (self.contract.model.fields if self.contract.model else [])]
            spark = SparkSession.builder.getOrCreate()
            stream = kafka_json_stream(
                spark, cfg["topic"], fields, brokers=cfg["brokers"], starting_offsets=cfg["starting_offsets"], **opts
            )
            # One contract runs on every engine: a ``.sqlite`` checkpoint becomes a Spark folder beside it.
            spark_ckpt = re.sub(r"\.(sqlite|db)$", "", checkpoint) + (
                "_spark" if checkpoint.endswith((".sqlite", ".db")) else ""
            )
            sink = SparkStreamSink(
                stream_df=stream,
                checkpoint_location=spark_ckpt,
                trigger="processing_time" if continuous else "available_now",
                processing_time=cfg["processing_time"] or ("30 seconds" if continuous else None),
                processor=self,
            )
            _q_before = self._quarantine_row_count()
            self._pin_stream_run_id()
            _query = sink.run()
            summary = self._spark_stream_summary(sink, _query, _q_before) or {
                "batches": len(sink.batches),
                "source_count": sum(b.source_count or 0 for b in sink.batches),
                "good_count": sum(b.good_count for b in sink.batches),
                "bad_count": sum(b.bad_count for b in sink.batches),
                "superseded_count": sum(b.superseded_count for b in sink.batches),
            }
        else:
            import json as _json

            renamed = {"sasl_username": "sasl_plain_username", "sasl_password": "sasl_plain_password"}
            source = KafkaOffsetSource(
                cfg["topic"],
                brokers=cfg["brokers"],
                group_id=cfg["group_id"],
                auto_offset_reset=cfg["starting_offsets"],
                value_deserializer=_json.loads,
                worker_index=cfg["worker"],
                worker_count=cfg["workers"],
                **{renamed.get(k, k): v for k, v in auth.items()},
            )
            keys = stream_worker_keys(name, cfg["worker"], cfg["workers"])
            # Object storage (s3://, abfss://, gs://) → the durable store; a local path → SQLite.
            if "://" not in checkpoint:
                db = checkpoint if checkpoint.endswith((".sqlite", ".db")) else checkpoint + ".sqlite"
                Path(db).parent.mkdir(parents=True, exist_ok=True)
            sink = StreamSink(
                source=source,
                engine=self.engine_name,
                processor=self,
                checkpoint=checkpoint_store_for(checkpoint),
                checkpoint_key=keys["key"],
                seed_keys=keys["seeds"],
                batch_size=cfg["batch_size"],
            )
            s = sink.run("continuous" if continuous else "available_now")
            summary = {
                "batches": s.batches,
                "source_count": s.source_count,
                "good_count": s.good_count,
                "bad_count": s.bad_count,
                "superseded_count": s.superseded_count,
                "cursor": s.cursor,
            }
        logger.info(f"stream source: {summary}")
        self._write_stream_run_log(summary)
        result = ValidationResult(self._empty_frame(), self._empty_frame())
        result.stream_summary = summary
        return result

    def _run_mongodb_source(self, uri: str, collection: str, options: Dict[str, Any]) -> "ValidationResult":
        """Read a MongoDB-protocol collection: MongoDB, Atlas, Cosmos DB (MongoDB API), DocumentDB.

        ``source.type: database`` with a ``mongodb://`` / ``mongodb+srv://`` path (``env:VAR``
        keeps it out of the contract); ``dataset`` is the collection; ``options``:

          * ``database`` — default: the database named in the URI;
          * ``filter`` — a MongoDB query document; ``projection``; ``batch_size`` (default 1000).

        Each document is one row. Top-level fields become columns; nested objects and arrays become
        JSON text — the shape nested JSON, XML and Avro land in, so ``flatten_nested``, ``explode``
        and ``json_extract`` apply unchanged. Every value is TEXT (``_id`` included), like a landing
        file: a document whose field holds an unexpected type is quarantined by the typed cast,
        instead of breaking a typed read. ``load_mode: incremental`` + ``watermark_field`` asks the
        server only for documents newer than the last run (a date, ISO string or number field).
        """
        import json as _json
        from datetime import date, datetime, timezone

        import polars as pl

        try:
            from bson import Decimal128, ObjectId
            from pymongo import ASCENDING, MongoClient
            from pymongo.uri_parser import parse_uri
        except ImportError as exc:
            raise ImportError('MongoDB sources need pymongo: pip install "lakelogic[mongodb]"') from exc

        db_name = options.get("database") or parse_uri(uri).get("database")
        if not db_name:
            raise ValueError("MongoDB source needs options.database (or a database name in the URI path)")

        def plain(v: Any) -> Any:
            """BSON values as JSON-able Python (for nested values)."""
            if isinstance(v, dict):
                return {k: plain(x) for k, x in v.items()}
            if isinstance(v, (list, tuple)):
                return [plain(x) for x in v]
            if isinstance(v, ObjectId):
                return str(v)
            if isinstance(v, datetime):
                return (v if v.tzinfo else v.replace(tzinfo=timezone.utc)).isoformat()
            if isinstance(v, date):
                return v.isoformat()
            if isinstance(v, Decimal128):
                return str(v.to_decimal())
            if isinstance(v, bytes):
                return v.hex()
            return v

        def text(v: Any) -> Optional[str]:
            if v is None:
                return None
            if isinstance(v, (dict, list, tuple)):
                return _json.dumps(plain(v), ensure_ascii=False)
            if isinstance(v, bool):
                return "true" if v else "false"
            if isinstance(v, datetime):
                return (
                    v.replace(tzinfo=None) if v.tzinfo is None else v.astimezone(timezone.utc).replace(tzinfo=None)
                ).isoformat(sep=" ")
            return str(plain(v))

        load_mode = getattr(self.contract.source, "load_mode", "full")
        wf = getattr(self.contract.source, "watermark_field", None)
        query: Dict[str, Any] = dict(options.get("filter") or {})
        if load_mode == "incremental":
            if not wf:
                raise ValueError("Incremental load mode requires 'source.watermark_field' in contract config")
            wm = self._get_last_source_watermark()
            if wm is not None:
                after = datetime.fromtimestamp(wm, tz=timezone.utc)
                # MongoDB compares within a BSON type, so ask for each form a watermark field can take.
                newer = {
                    "$or": [
                        {wf: {"$gt": after.replace(tzinfo=None)}},
                        {wf: {"$gt": after.strftime("%Y-%m-%dT%H:%M:%S.%f")}},
                        {wf: {"$gt": after.strftime("%Y-%m-%d %H:%M:%S.%f")}},
                        {wf: {"$gt": wm}},
                    ]
                }
                query = {"$and": [query, newer]} if query else newer
                logger.info(f"MongoDB incremental: {wf} > {after.isoformat()}")

        client = MongoClient(uri, appname="lakelogic", serverSelectionTimeoutMS=30000)
        try:
            cursor = client[db_name][collection].find(query, options.get("projection"))
            cursor = cursor.batch_size(int(options.get("batch_size") or 1000))
            if wf:
                cursor = cursor.sort(wf, ASCENDING)
            rows: List[Dict[str, Any]] = []
            max_wm: Optional[float] = None
            for doc in cursor:
                rows.append({k: text(v) for k, v in doc.items()})
                raw = doc.get(wf) if wf else None
                if raw is not None:
                    if isinstance(raw, datetime):
                        epoch = (raw if raw.tzinfo else raw.replace(tzinfo=timezone.utc)).timestamp()
                    elif isinstance(raw, (int, float)) and not isinstance(raw, bool):
                        epoch = float(raw)
                    else:
                        try:
                            parsed = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
                            epoch = (parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)).timestamp()
                        except ValueError:
                            epoch = None
                    if epoch is not None and (max_wm is None or epoch > max_wm):
                        max_wm = epoch
        finally:
            client.close()

        logger.info(f"mongodb: read {len(rows)} document(s) from {db_name}.{collection}")
        if not rows:
            empty = self._handle_empty_source(f"mongodb://{db_name}/{collection}", "No new documents")
            if empty is not None:
                return empty
            raise FileNotFoundError(f"No documents in {db_name}.{collection}")
        if max_wm is not None and (self._source_max_mtime is None or max_wm > self._source_max_mtime):
            self._source_max_mtime = max_wm
        cols: List[str] = []
        for r in rows:
            for k in r:
                if k not in cols:
                    cols.append(k)
        df = pl.DataFrame({c: [r.get(c) for r in rows] for c in cols}, schema={c: pl.Utf8 for c in cols})
        df = self._apply_source_flatten(df)
        if self.engine_name == "spark" and not hasattr(df, "sparkSession"):
            from pyspark.sql import SparkSession

            df = _polars_to_spark(SparkSession.builder.getOrCreate(), df)
        return self.run(df, source_path=f"mongodb://{db_name}/{collection}")

    def _apply_source_flatten(self, df: Any) -> Any:
        """``source.flatten_nested`` for frames that do not come through the file path.

        The file readers flatten after loading; the database and MongoDB readers hand their frame
        straight to ``run()``, so ``flatten_nested: true`` was silently ignored for every database
        source — nested MongoDB documents and Postgres/SQL Server JSON columns alike (2026-10-07).
        """
        flatten = getattr(getattr(self.contract, "source", None), "flatten_nested", None)
        return self._flatten_json_df(df, flatten) if flatten else df

    def _capture_db_watermark(self, df: Any) -> None:
        """Record the highest ``source.watermark_field`` value read, for the next incremental run.

        The file and table readers record it; the database reader did not, so the run log never
        held a watermark and every ``load_mode: incremental`` database run re-read the whole
        table (found against Azure PostgreSQL, 2026-10-07). A timestamp WITHOUT a time zone is
        taken as UTC — ``datetime.timestamp()`` would read it as local time and shift the
        watermark by the machine's offset. Running maximum, so chunked reads end on the true max.
        """
        from datetime import date, datetime, timezone

        wf = getattr(getattr(self.contract, "source", None), "watermark_field", None)
        if "_lakelogic_cdc_ts" in _column_names(df):
            wf = "_lakelogic_cdc_ts"  # native CDC: the change's commit time, not a data column
        if not wf or df is None or wf not in _column_names(df):
            return
        try:
            if hasattr(df, "sparkSession"):
                from pyspark.sql import functions as F

                val = df.agg(F.max(wf)).collect()[0][0]
            else:
                val = df[wf].max()
        except Exception as exc:  # pragma: no cover - a max we cannot compute is not fatal
            logger.debug(f"Watermark capture skipped: {exc}")
            return
        if val is None:
            return
        if isinstance(val, datetime):
            val = val if val.tzinfo else val.replace(tzinfo=timezone.utc)
            epoch = val.timestamp()
        elif isinstance(val, date):
            epoch = datetime(val.year, val.month, val.day, tzinfo=timezone.utc).timestamp()
        elif isinstance(val, str):
            parsed = datetime.fromisoformat(val.replace("Z", "+00:00"))
            epoch = (parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)).timestamp()
        else:
            epoch = float(val)
        if self._source_max_mtime is None or epoch > self._source_max_mtime:
            self._source_max_mtime = epoch

    # ── Polars Streaming ─────────────────────────────────────────────────

    def run_source_streaming(
        self,
        source: Optional[Union[str, Path]] = None,
        *,
        output_path: Optional[str] = None,
    ) -> Any:
        """
        Load and process data using Polars streaming (LazyFrame).

        Uses ``scan_*`` instead of ``read_*`` to handle files larger
        than available memory. The contract rules are applied lazily
        and the result is either collected or sunk to a target file.

        Args:
            source: Source file path. Defaults to contract source.
            output_path: Optional path to sink results directly to disk
                         (avoids collecting into memory).

        Returns:
            ValidationResult with LazyFrame-backed good/bad frames,
            or metadata dict if output_path is specified.

        Raises:
            ValueError: If engine is not Polars or source format is unsupported.
        """
        if self.engine_name != "polars":
            raise ValueError(f"Streaming mode requires the 'polars' engine, got '{self.engine_name}'.")

        import polars as pl

        path_val = source if source is not None else (self.contract.source.path if self.contract.source else None)
        if not path_val:
            raise ValueError("No source path provided and no path in contract.")
        path = self._resolve_source_path(path_val)
        path_str = str(path)

        logger.info(f"Loading source in streaming mode: {path_str}")

        # Use scan_* for lazy evaluation
        if path_str.endswith(".parquet"):
            lf = pl.scan_parquet(path_str)
        elif path_str.endswith(".csv"):
            # raw landing CSV → all-string read so malformed values quarantine
            # downstream instead of aborting the scan (see _load_source note).
            lf = pl.scan_csv(path_str, infer_schema_length=0)
        elif path_str.endswith(".ndjson") or path_str.endswith(".jsonl"):
            lf = pl.scan_ndjson(path_str, infer_schema_length=None)
        else:
            raise ValueError(f"Streaming mode supports .parquet, .csv, .ndjson/.jsonl files. Got: {path_str}")

        # Run the contract using the adapter (which works with LazyFrames)
        result = self.run(lf, source_path=path_str)

        if output_path:
            # Sink results directly to disk without collecting
            good = result.good
            if isinstance(good, pl.LazyFrame):
                if output_path.endswith(".parquet"):
                    good.sink_parquet(output_path)
                elif output_path.endswith(".csv"):
                    good.sink_csv(output_path)
                else:
                    good.collect().write_parquet(output_path)
            elif isinstance(good, pl.DataFrame):
                if output_path.endswith(".parquet"):
                    good.write_parquet(output_path)
                elif output_path.endswith(".csv"):
                    good.write_csv(output_path)
            logger.info(f"Streamed results to {output_path}")
            return {"target": output_path, "format": output_path.rsplit(".", 1)[-1]}

        return result

    # ── Date Dimension Generator ─────────────────────────────────────────

    @staticmethod
    def generate_date_dimension(
        start_date: str = "2020-01-01",
        end_date: str = "2030-12-31",
        *,
        fiscal_year_start_month: int = 1,
        holiday_calendar: str = "us",
        custom_holidays: Optional[Dict[str, str]] = None,
        include_relative_flags: bool = False,
        engine: str = "polars",
        table_name: Optional[str] = None,
        db_path: Optional[str] = None,
        connection: Any = None,
    ) -> Any:
        """
        Generate a date dimension table for the lakehouse.

        Args:
            start_date: Start date (ISO format).
            end_date: End date (ISO format).
            fiscal_year_start_month: Month when fiscal year starts (1-12).
            holiday_calendar: "us", "uk", or "none".
            custom_holidays: Dict of "YYYY-MM-DD" → "Name".
            include_relative_flags: Include is_today, is_current_month, etc.
            engine: Output engine ("polars", "pandas", "duckdb").
            table_name: For DuckDB, the table name to create.
            db_path: For DuckDB, the database path.
            connection: Existing database connection.

        Returns:
            DataFrame (Polars/Pandas) or table name (DuckDB).
        """
        from lakelogic.core.dim_date import generate_date_dimension as _gen

        return _gen(
            start_date=start_date,
            end_date=end_date,
            fiscal_year_start_month=fiscal_year_start_month,
            holiday_calendar=holiday_calendar,
            custom_holidays=custom_holidays,
            include_relative_flags=include_relative_flags,
            engine=engine,
            table_name=table_name,
            db_path=db_path,
            connection=connection,
        )

    # ── GDPR & HIPAA Utilities ───────────────────────────────────────────────

    def forget_hipaa(
        self,
        df: Any,
        subject_column: str,
        subject_ids: List[str],
        *,
        erasure_strategy: str = "nullify",
        hash_salt: str = "",
        audit: bool = True,
    ) -> Any:
        """
        GDPR Right-to-be-Forgotten: erase PII for specific data subjects.
        Delegates to lakelogic.core.gdpr.forget_subjects using this processor's contract.
        """
        from lakelogic.core.gdpr import forget_subjects

        return forget_subjects(
            df=df,
            contract=self.contract,
            subject_column=subject_column,
            subject_ids=subject_ids,
            erasure_strategy=erasure_strategy,
            hash_salt=hash_salt,
            audit=audit,
        )

    def mask_pii_hipaa(
        self,
        df: Any,
        *,
        strategy: str = "nullify",
        hash_salt: str = "",
        columns: Optional[List[str]] = None,
    ) -> Any:
        """
        Mask all PII columns across all rows in a dataframe.
        Delegates to lakelogic.core.gdpr.mask_pii_columns.
        """
        from lakelogic.core.gdpr import mask_pii_columns

        return mask_pii_columns(
            df,
            self.contract,
            strategy=strategy,
            hash_salt=hash_salt,
            columns=columns,
        )

    def forget_patient(
        self,
        df: Any,
        patient_column: str,
        patient_ids: List[str],
        *,
        erasure_strategy: str = "nullify",
        hash_salt: str = "",
        audit: bool = True,
    ) -> Any:
        """
        HIPAA Right-to-be-Forgotten: erase PHI for specific patients.
        Delegates to lakelogic.core.hipaa.forget_patients using this processor's contract.
        """
        from lakelogic.core.hipaa import forget_patients

        return forget_patients(
            df=df,
            contract=self.contract,
            patient_column=patient_column,
            patient_ids=patient_ids,
            erasure_strategy=erasure_strategy,
            hash_salt=hash_salt,
            audit=audit,
        )

    def mask_phi(
        self,
        df: Any,
        *,
        strategy: str = "nullify",
        hash_salt: str = "",
        columns: Optional[List[str]] = None,
    ) -> Any:
        """
        Mask all PHI columns across all rows in a dataframe (Safe Harbor).
        Delegates to lakelogic.core.hipaa.mask_phi_columns.
        """
        from lakelogic.core.hipaa import mask_phi_columns

        return mask_phi_columns(
            df,
            self.contract,
            strategy=strategy,
            hash_salt=hash_salt,
            columns=columns,
        )


def _frame_is_empty(df: Any) -> Optional[bool]:
    """True or False when a DataFrame's emptiness can be told cheaply; None otherwise."""
    if df is None:
        return True
    try:
        if hasattr(df, "isEmpty"):  # Spark
            return bool(df.isEmpty())
        if hasattr(df, "height"):  # Polars
            return df.height == 0
        if hasattr(df, "fetchone") and hasattr(df, "limit"):  # DuckDB relation
            return df.limit(1).fetchone() is None
        if hasattr(df, "empty"):  # pandas
            return bool(df.empty)
        if hasattr(df, "collect") and hasattr(df, "head"):  # Polars LazyFrame
            return df.head(1).collect().height == 0
    except Exception:  # noqa: BLE001
        return None
    return None


def _active_spark() -> Any:
    try:
        from pyspark.sql import SparkSession

        return SparkSession.getActiveSession()
    except Exception:  # noqa: BLE001
        return None
