"""Deterministic data-contract governance lint.

Rules-based checks over the **authored contract YAML** — no LLM, no network, and
(deliberately) no runtime resolution. This is the trustworthy backbone of the
Contract Review Agent: it powers ``lakelogic lint``, CI PR review, and (later)
the *critic* that verifies remediation agents' proposals before a human sees them.

It lints the *authored* artifact, so it does **not** require the registry /
template / run-log context the pipeline needs to *execute* a contract — a linter
must run on a raw PR diff, standalone. (Contrast: ``DataContract.from_yaml`` does
full runtime validation and will reject an authored-but-unresolved contract.)

Distinct from :mod:`lakelogic.ai.code_reviewer` (LLM code review). Every finding
here is structural and reproducible, so it can gate. LLM *judgment* checks live in
the AI layer and are advisory only. Findings align with
``ai.code_reviewer.ReviewFinding`` severities (critical | warning | info).
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

from pydantic import BaseModel, Field

from lakelogic.core.contract_yaml import load_contract_yaml

# ── Finding schema ──────────────────────────────────────────────────────────

SEVERITY_RANK = {"info": 0, "warning": 1, "critical": 2}


class ContractFinding(BaseModel):
    """One governance finding on one contract. Reproducible; ``source='rules'``."""

    contract: str
    check_id: str
    severity: str  # critical | warning | info
    category: str
    message: str
    field: Optional[str] = None
    suggestion: Optional[str] = None
    source: str = "rules"  # rules | llm
    file: Optional[str] = None  # source file path (set by review_contract; used for annotations)
    line: Optional[int] = None  # 1-based line of the offending element (best-effort; None → whole file)


class ContractReviewReport(BaseModel):
    contracts_scanned: int
    findings: List[ContractFinding]
    summary: Dict[str, int] = Field(default_factory=dict)

    @property
    def worst_severity(self) -> Optional[str]:
        if not self.findings:
            return None
        return max((f.severity for f in self.findings), key=lambda s: SEVERITY_RANK.get(s, 0))


# ── Field-name PII heuristic (conservative; ambiguous cases → LLM layer) ─────

_PII_RE = re.compile(
    r"(e[-_]?mail|phone|mobile|msisdn|ssn|social_security|national_id|passport|"
    r"date_of_birth|(^|_)dob($|_)|birth|home_address|street_address|postcode|"
    r"licence|license|iban|bank_account|account_number|sort_code|routing|"
    r"card_number|cvv|tax_id|first_name|last_name|full_name)",
    re.I,
)

_ENTITY_LAYERS = {"silver", "gold"}
_KEYED_STRATEGIES = {"merge", "scd2", "upsert"}


# ── Accessors over the raw authored dict ────────────────────────────────────


def _d(x: Any) -> Dict[str, Any]:
    return x if isinstance(x, dict) else {}


def _layer(raw: Dict[str, Any]) -> str:
    return (raw.get("tier") or raw.get("layer") or _d(raw.get("info")).get("target_layer") or "").lower()


def _fields(raw: Dict[str, Any]) -> List[Dict[str, Any]]:
    fs = _d(raw.get("model")).get("fields")
    return [f for f in fs if isinstance(f, dict)] if isinstance(fs, list) else []


def _strategy(raw: Dict[str, Any]) -> str:
    return (_d(raw.get("materialization")).get("strategy") or "append").lower()


def _dedup(raw: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Return the dedup transform's inner config dict, if any."""
    found = _dedup_op(raw)
    return None if found is None else found[1]


def _dedup_op(raw: Dict[str, Any]) -> Optional[tuple]:
    """Return ``(op_name, config)`` for the dedup transform, if any.

    The op NAME matters and not just its config: ``timestamp_column`` is a field of
    the ``deduplicate_by_latest`` shorthand only. On a plain ``deduplicate`` the
    contract model drops it, so a contract declaring it there would lint clean and
    then be refused at runtime — lint has to know which form it is looking at to
    stay honest about that.
    """
    for t in raw.get("transformations") or []:
        if not isinstance(t, dict):
            continue
        for k, v in t.items():
            if str(k).startswith("deduplicate") or k == "dedup":
                return str(k), _d(v)
    return None


def _has_key(raw: Dict[str, Any], dedup: Optional[Dict[str, Any]]) -> bool:
    if raw.get("primary_key") or raw.get("natural_key"):
        return True
    return bool(dedup and dedup.get("key_columns"))


def _has_delete_strategy(raw: Dict[str, Any]) -> bool:
    mat = _d(raw.get("materialization"))
    if mat.get("soft_delete_column") or _d(raw.get("soft_deletes")).get("enabled"):
        return True
    if (_d(raw.get("source")).get("load_mode") or "").lower() == "cdc":
        return True
    if mat.get("cdc_delete_values") or mat.get("cdc_op_field"):
        return True
    return bool(mat.get("deletion"))  # materialization.deletion: {strategy: snapshot_reconcile}


def _has_any_quality(raw: Dict[str, Any]) -> bool:
    q = _d(raw.get("quality"))
    if q.get("row_rules") or q.get("dataset_rules"):
        return True
    return any(f.get("rules") for f in _fields(raw))


def _service_levels(raw: Dict[str, Any]) -> Dict[str, Any]:
    return _d(raw.get("service_levels") or raw.get("service_level") or raw.get("slo"))


# Streaming transports whose ``.stream()`` is consumed resumably (StreamSink /
# Spark Structured Streaming). A load from one of these replays on restart.
_STREAMING_SOURCE_TYPES = {
    # ``stream`` is Core's own contract-driven type (``options.kind: kafka | eventhubs``); it was
    # missing, so a real Event Hubs contract was classed as batch (2026-10-26).
    "stream",
    "kafka",
    "sse",
    "server_sent_events",
    "websocket",
    "ws",
    "eventhub",
    "event_hubs",
    "eventhubs",
    "kinesis",
    "pubsub",
    "pub_sub",
}
_RESUMABLE_TRIGGERS = {"available_now", "availablenow", "micro_batch", "microbatch", "continuous"}


def _trigger(raw: Dict[str, Any]) -> str:
    """The runtime trigger, wherever it's authored (top-level, source, or
    materialization ``streaming`` block)."""
    # ``source.options.trigger`` is where a ``type: stream`` contract writes it.
    for holder in (
        raw,
        _d(raw.get("source")),
        _d(_d(raw.get("source")).get("options")),
        _d(raw.get("materialization")),
    ):
        t = holder.get("trigger")
        if isinstance(t, dict):
            t = t.get("mode") or t.get("type")
        if t:
            return str(t).lower()
    return ""


def _is_resumable_stream(raw: Dict[str, Any]) -> bool:
    """True when this contract loads from a streaming transport OR declares a
    resumable trigger — i.e. replays on restart are expected."""
    s = _d(raw.get("source"))
    if (s.get("type") or "").lower() in _STREAMING_SOURCE_TYPES:
        return True
    if (s.get("mode") or s.get("load_mode") or "").lower() == "streaming":
        return True
    if s.get("streaming") is True or raw.get("streaming") is True:
        return True
    return _trigger(raw) in _RESUMABLE_TRIGGERS


# ── Domain/system governance context ────────────────────────────────────────
# Requirements can be declared at the domain (`_domain.yaml`) or system
# (`_system.yaml`) level and inherited by contracts. Precedence:
#   contract  >  system  >  domain   (the contract supersedes; checked per-field).
# When a requirement is satisfied at domain/system level, the check does NOT flag
# it as missing; when the domain declares a POLICY (GDPR, erasure), the check
# escalates severity.


def _deep_merge(base: Dict[str, Any], override: Dict[str, Any]) -> Dict[str, Any]:
    out = dict(base or {})
    for k, v in (override or {}).items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = _deep_merge(out[k], v)
        else:
            out[k] = v
    return out


class GovernanceContext(BaseModel):
    """Resolved domain+system governance policy (domain <- system merge)."""

    policy: Dict[str, Any] = Field(default_factory=dict)

    def _slo(self) -> Dict[str, Any]:
        return _d(self.policy.get("slo"))

    def provides_freshness(self, layer: str) -> bool:
        return bool(_d(self._slo().get("freshness")).get(layer))

    def provides_row_count(self, layer: str) -> bool:
        return bool(_d(self._slo().get("row_count")).get(layer))

    def provides_slo(self, layer: str) -> bool:
        return self.provides_freshness(layer) or self.provides_row_count(layer)

    @property
    def pii_required(self) -> bool:
        comp = _d(self.policy.get("compliance"))
        if "pii" in (comp.get("risk_triggers") or []):
            return True
        return bool(_d(_d(comp.get("frameworks")).get("gdpr")).get("applicable"))

    @property
    def erasure_required(self) -> bool:
        return bool(_d(_d(self.policy.get("compliance")).get("erasure")).get("strategy"))


def _load_yaml(path: Path) -> Dict[str, Any]:
    try:
        d = load_contract_yaml(path.read_text(encoding="utf-8"))
        return d if isinstance(d, dict) else {}
    except Exception:
        return {}


def load_context(contract_path: str | Path, *, max_up: int = 8) -> Optional[GovernanceContext]:
    """Walk up from a contract file to the nearest ``_system.yaml`` and
    ``_domain.yaml``; return the merged policy (domain <- system), or None
    (standalone mode — no domain files found)."""
    domain_cfg: Dict[str, Any] = {}
    system_cfg: Dict[str, Any] = {}
    d = Path(contract_path).resolve().parent
    for _ in range(max_up):
        if not system_cfg and (d / "_system.yaml").exists():
            system_cfg = _load_yaml(d / "_system.yaml")
        if (d / "_domain.yaml").exists():
            domain_cfg = _load_yaml(d / "_domain.yaml")
            break
        if d.parent == d:
            break
        d = d.parent
    if not domain_cfg and not system_cfg:
        return None
    return GovernanceContext(policy=_deep_merge(domain_cfg, system_cfg))


# ── Checks ──────────────────────────────────────────────────────────────────


def _c(contract, cid, sev, cat, msg, *, field=None, suggestion=None):
    return ContractFinding(
        contract=contract, check_id=cid, severity=sev, category=cat, message=msg, field=field, suggestion=suggestion
    )


# Every check takes (raw, name, ctx). ctx is the resolved domain/system policy
# (or None in standalone mode). Checks consult it for inheritance + severity.


def check_pk_missing_for_mutation(raw, name, ctx):  # PK-002
    dedup = _dedup(raw)
    if (_strategy(raw) in _KEYED_STRATEGIES or dedup is not None) and not _has_key(raw, dedup):
        return [
            _c(
                name,
                "PK-002",
                "critical",
                "keys",
                f"strategy '{_strategy(raw)}'/dedup needs a key but none is declared — "
                "merge/upsert/dedup are non-deterministic without one.",
                suggestion="Add `primary_key: [<id>]` (or `key_columns` on the dedup).",
            )
        ]
    return []


def check_unknown_transformation_op(raw, name, ctx):  # TRF-001
    """Every transformation key must be an operation the runtime implements.

    ``Transformation`` is declared ``extra="allow"`` for forward-compatibility, so
    an unknown or misspelled op is accepted, stored, and then never executed. The
    contract reads as though it aggregates; the pipeline runs green; the table is
    simply missing that step. This was found in three gold marts declaring
    ``aggregate:`` — an op no engine implements — whose output was therefore
    un-aggregated while every run reported success.

    Forward-compat is worth keeping, so this lints rather than hard-forbidding: a
    contract written for a newer runtime still loads, but nobody ships an op that
    silently does nothing.
    """
    from lakelogic.core.models import Transformation

    known = set(Transformation.model_fields)
    findings = []
    for i, t in enumerate(raw.get("transformations") or []):
        if not isinstance(t, dict):
            continue
        for key in t:
            if str(key) in known or str(key).startswith("_"):
                continue
            findings.append(
                _c(
                    name,
                    "TRF-001",
                    "critical",
                    "transformations",
                    f"transformations[{i}] declares `{key}`, which no engine implements — "
                    f"it is accepted, stored and then skipped, so the contract describes a "
                    f"step that never runs and the pipeline still reports success.",
                    suggestion=f"Remove `{key}` or express the step with a supported "
                    f"operation (e.g. `sql:` for aggregation/union). Supported ops: "
                    f"{', '.join(sorted(known - {'phase'}))}.",
                )
            )
    return findings


def check_dedup_sort_by_is_the_key(raw, name, ctx):  # KEY-002
    """`sort_by` must not be (a subset of) the dedup keys.

    Ordering by the partition column is a no-op: every row inside a dedup group has
    the same value for it, so the survivor is decided by whatever order the engine
    happened to produce — the precise non-determinism KEY-001 exists to prevent,
    now wearing a `sort_by` that satisfies the schema.

    This is a real pattern, not a hypothetical: it appears wherever a `sort_by` was
    back-filled mechanically from the dedup keys to make contracts validate.
    """
    found = _dedup_op(raw)
    if found is None:
        return []
    op, dedup = found
    if op == "deduplicate_by_latest":
        return []

    on = [str(c).lower() for c in (dedup.get("on") or dedup.get("by") or [])]
    sort_by = [str(c).lower() for c in (dedup.get("sort_by") or [])]
    if not on or not sort_by or not set(sort_by).issubset(set(on)):
        return []

    return [
        _c(
            name,
            "KEY-002",
            "critical",
            "keys",
            f"deduplicate sorts by {sort_by}, which is inside its own key {on} — every "
            f"row in a group shares that value, so this orders nothing and the surviving "
            f"row is still arbitrary.",
            suggestion="Sort by a column that DIFFERS between duplicates — normally the "
            "record-version column (`updated_at`, else `created_at`). If no such column "
            "exists, the duplicates are indistinguishable: drop the deduplicate and "
            "enforce `unique` on the key instead (with "
            "`quality.fail_pipeline_on_dataset_error: true`) so they surface.",
        )
    ]


def check_dedup_no_timestamp(raw, name, ctx):  # KEY-001
    found = _dedup_op(raw)
    if found is None:
        return []
    op, dedup = found

    # Which key counts as "ordered" depends on the form, and lint must mirror the
    # engine exactly. `deduplicate_by_latest` orders by `timestamp_column`; the
    # plain `deduplicate` op orders by `sort_by` and DROPS `timestamp_column` at
    # parse time. Accepting `timestamp_column` on the plain op would green-light a
    # contract the engine then refuses — the worst of both, since the author would
    # have done what lint asked.
    if op == "deduplicate_by_latest":
        if dedup.get("timestamp_column"):
            return []
        fix = "Add `timestamp_column: <updated_at>` to the deduplicate_by_latest transform."
    else:
        if dedup.get("sort_by"):
            return []
        fix = (
            "Add `sort_by: [<updated_at>]` and `order: desc` to the deduplicate transform. "
            "Note `timestamp_column` is NOT read here — it belongs to the deprecated "
            "`deduplicate_by_latest` shorthand and is dropped at parse time on this op."
        )

    return [
        _c(
            name,
            "KEY-001",
            "critical",
            "keys",
            "deduplicate declares no row ordering, so which duplicate row survives is "
            "undefined. LakeLogic refuses to run this rather than guess, because dedup "
            "discards rows and the wrong survivor is silent data loss.",
            suggestion=fix,
        )
    ]


def check_untagged_pii(raw, name, ctx):  # PII-001
    out = []
    for f in _fields(raw):
        fname = f.get("name") or ""
        if _PII_RE.search(fname) and not f.get("pii") and not f.get("phi"):
            out.append(
                _c(
                    name,
                    "PII-001",
                    "warning",
                    "pii",
                    f"field '{fname}' looks like PII but isn't tagged `pii: true`.",
                    field=fname,
                    suggestion=f"Tag `pii: true` + a `masking:` strategy on '{fname}', or confirm it's not PII.",
                )
            )
    return out


def check_pii_no_masking(raw, name, ctx):  # PII-002
    # Escalate to critical when the domain mandates PII protection (GDPR / risk_triggers=pii).
    sev = "critical" if (ctx and ctx.pii_required) else "warning"
    out = []
    for f in _fields(raw):
        if f.get("pii") and not f.get("masking") and not f.get("security_groups"):
            fname = f.get("name")
            extra = " (domain compliance mandates PII masking)" if sev == "critical" else ""
            out.append(
                _c(
                    name,
                    "PII-002",
                    sev,
                    "pii",
                    f"PII field '{fname}' has no masking strategy — it will surface unmasked.{extra}",
                    field=fname,
                    suggestion="Add `masking: hash|redact|partial|nullify` (or map security_groups).",
                )
            )
        if f.get("sensitive") and not f.get("masking") and not f.get("security_groups"):
            fname = f.get("name")
            out.append(
                _c(
                    name,
                    "SENS-001",
                    "warning",
                    "sensitive",
                    f"Sensitive field '{fname}' has no masking strategy — confidential data will surface unmasked.",
                    field=fname,
                    suggestion="Add `masking: hash|redact|partial|nullify` (or map security_groups).",
                )
            )
    return out


def check_no_delete_strategy(raw, name, ctx):  # DEL-001
    dedup = _dedup(raw)
    is_entity = (
        _layer(raw) in _ENTITY_LAYERS
        and _has_key(raw, dedup)
        and (_strategy(raw) in _KEYED_STRATEGIES or dedup is not None)
    )
    if is_entity and not _has_delete_strategy(raw):
        sev = "critical" if (ctx and ctx.erasure_required) else "warning"
        extra = " (domain declares an erasure policy — entities must support deletion)" if sev == "critical" else ""
        return [
            _c(
                name,
                "DEL-001",
                sev,
                "deletes",
                f"current-state entity with a key but no delete strategy — hard deletes "
                f"at source go undetected (stale rows persist).{extra}",
                suggestion="If the source sends delete events, declare `soft_deletes: {enabled: true}` "
                "+ CDC. If every load is a FULL snapshot, declare `materialization.deletion: "
                "{strategy: snapshot_reconcile}` (with `strategy: merge`).",
            )
        ]
    return []


def check_snapshot_deletes_for_good(raw, name, ctx):  # DEL-002
    mat = raw.get("materialization") or {}
    deletion = mat.get("deletion") if isinstance(mat, dict) else None
    if not isinstance(deletion, dict) or deletion.get("strategy") != "snapshot_reconcile":
        return []
    if mat.get("soft_delete_column"):
        return []
    return [
        _c(
            name,
            "DEL-002",
            "info",
            "deletes",
            "records missing from a full snapshot are removed for good: no `soft_delete_column` is set, "
            "so nothing shows what was deleted or when.",
            suggestion="Add `soft_delete_column: is_deleted` (and `soft_delete_time_column: deleted_at`) to "
            "`materialization` to keep the record and mark it deleted. Leave it out only when the "
            "record must really go, such as for an erasure rule.",
        )
    ]


def check_no_quality(raw, name, ctx):  # QLT-001 — Silver only (the enforcement layer)
    # Silver is where raw data is validated against rules. Gold is derived from
    # already-validated Silver, so row-level quality rules are NOT expected there.
    if _layer(raw) == "silver" and not _has_any_quality(raw):
        return [
            _c(
                name,
                "QLT-001",
                "warning",
                "quality",
                "silver table has no quality rules — Silver is the enforcement layer; "
                "with no rules nothing is validated and quarantine can never fire.",
                suggestion="Add `quality.row_rules` / `dataset_rules` (or field-level `rules`).",
            )
        ]
    return []


def check_scd2_no_track_columns(raw, name, ctx):  # SCD-001
    if _strategy(raw) == "scd2":
        scd2 = _d(_d(raw.get("materialization")).get("scd2"))
        if not scd2.get("track_columns"):
            return [
                _c(
                    name,
                    "SCD-001",
                    "critical",
                    "materialization",
                    "SCD2 with no track_columns — the engine cuts a NEW version on every load (version churn), "
                    "instead of only when a tracked attribute changes; the dimension's history becomes meaningless.",
                    suggestion="List the attributes under `materialization.scd2.track_columns`.",
                )
            ]
    return []


def check_natural_key_deprecated(raw, name, ctx):  # KEY-003
    """`natural_key` is parsed but no engine reads it. `primary_key` is the business key the
    load matches on, so a contract that states both says the same thing twice — or, on SCD2,
    uses `natural_key` for what is really a uniqueness rule."""
    nk = raw.get("natural_key")
    if not nk:
        return []
    pk = raw.get("primary_key") or []
    if list(nk) == list(pk):
        fix = "Remove `natural_key`: it repeats `primary_key`."
    else:
        cols = ", ".join(str(c) for c in nk)
        fix = (
            f"Remove `natural_key` and state it as a rule: `quality.dataset_rules: "
            f"[{{unique: {{columns: [{cols}]}}}}]`."
        )
    return [
        _c(
            name,
            "KEY-003",
            "info",
            "keys",
            "`natural_key` is deprecated and is not read by the engine. `primary_key` is the "
            "business key every load matches on; the surrogate key is declared under "
            "`materialization`.",
            field="natural_key",
            suggestion=fix,
        )
    ]


def check_unpartitioned_landing(raw, name, ctx):  # SRC-001 — Bronze only (landing ingest)
    # Landing zones are a Bronze concern; Silver/Gold read from upstream Delta.
    if _layer(raw) != "bronze":
        return []
    s = _d(raw.get("source"))
    if (s.get("type") or "").lower() == "landing" and not s.get("partition"):
        return [
            _c(
                name,
                "SRC-001",
                "warning",
                "source",
                "bronze landing source is unpartitioned — every load rescans the whole zone (no incremental pruning).",
                suggestion="Add `source.partition.format` (e.g. y_%Y/m_%m/d_%d/h_%H).",
            )
        ]
    return []


def check_no_volume_freshness_slo(raw, name, ctx):  # VOL-001
    layer = _layer(raw)
    if layer not in _ENTITY_LAYERS:
        return []
    sl = _service_levels(raw)
    if sl.get("freshness") or sl.get("row_count"):
        return []  # contract declares it → supersedes
    if ctx and ctx.provides_slo(layer):
        return []  # inherited from the domain/system
    return [
        _c(
            name,
            "VOL-001",
            "info",
            "reliability",
            f"{layer} table has no freshness or volume SLO (contract or domain) — "
            "blind to stalled feeds / missing data.",
            suggestion="Add contract `service_levels.freshness`/`row_count`, or an `slo.*` block at the domain.",
        )
    ]


def check_append_on_resumable_stream(raw, name, ctx):  # STREAM-001
    # At-least-once delivery replays the in-flight batch on restart; bare `append`
    # duplicates those rows. Resumable/streaming loads MUST use merge/overwrite.
    if _is_resumable_stream(raw) and _strategy(raw) == "append":
        return [
            _c(
                name,
                "STREAM-001",
                "warning",
                "materialization",
                "resumable/streaming source materialized with bare `append` — delivery is "
                "at-least-once, so a replayed batch on restart duplicates rows.",
                suggestion="Use `materialization.strategy: merge` (+ `primary_key`) or `overwrite`, "
                "not `append`, on a resumable source.",
            )
        ]
    return []


def check_pre_rule_reads_post_column(raw, name, ctx):  # PHS-001
    """A rule written ``phase: pre`` that reads a column only a POST transformation creates.

    Pre checks run before post transforms (OLC execution order), so the column does not exist
    yet and every row fails. Uses ``lakelogic.core.rule_phases`` — the definition every engine
    imports — so the linter cannot disagree with the runtime.
    """
    from lakelogic.core.rule_phases import phase_conflicts

    out = []
    for c in phase_conflicts(raw):
        out.append(
            _c(
                name,
                "PHS-001",
                "critical",
                "quality",
                f"rule '{c['rule']}' is `phase: pre` but reads `{c['column']}`, which only the post "
                f"{c['created_by']} creates — the column does not exist when pre checks run, so "
                "every row would fail.",
                field=c["column"],
                suggestion=f"Set rule '{c['rule']}' to `phase: post` (or remove `phase` to let it run "
                f"where its columns exist), or make the {c['created_by']} transformation `phase: pre`.",
            )
        )
    return out


def check_continuous_trigger(raw, name, ctx):  # STREAM-002
    # A continuous trigger implies an always-on cluster (cost); most freshness SLOs
    # are met by available_now on scheduled/serverless compute.
    if _trigger(raw) == "continuous":
        return [
            _c(
                name,
                "STREAM-002",
                "info",
                "reliability",
                "`trigger: continuous` implies an always-on cluster — confirm the freshness "
                "SLO genuinely needs sub-minute latency; otherwise `available_now` on "
                "scheduled/serverless compute is cheaper.",
                suggestion="Prefer `trigger: available_now` unless the freshness SLO is sub-minute.",
            )
        ]
    return []


def check_ownership_single_point(raw, name, ctx):  # OWN-001
    """A named owner with no fallback group is one holiday away from a stalled design.

    Reads the *resolved* policy (domain <- system) as well as the contract, so a contract
    that inherits a lone individual is flagged where the reader can see it, not only in the
    domain file they may never open.
    """
    from lakelogic.registry.ownership import lint_ownership

    blocks = [raw.get("ownership")]
    if ctx is not None and getattr(ctx, "policy", None):
        blocks.append(ctx.policy.get("ownership"))

    seen, out = set(), []
    for block in blocks:
        if not isinstance(block, dict):
            continue
        for msg in lint_ownership(block, where="ownership"):
            if "no group" not in msg or msg in seen:
                continue
            seen.add(msg)
            out.append(
                _c(
                    name,
                    "OWN-001",
                    "warning",
                    "ownership",
                    msg,
                    field="ownership",
                    suggestion="Add `group:` alongside the person so questions still route when they are away.",
                )
            )
    return out


def check_ownership_unroutable_blocking(raw, name, ctx):  # OWN-002
    """Nobody accountable for blocking questions means every question stalls the design.

    Only meaningful with a resolved policy — in standalone mode a contract legitimately
    inherits its ownership from files the linter was not given.
    """
    from lakelogic.registry.ownership import Ownership, QuestionCategory

    if ctx is None or not getattr(ctx, "policy", None):
        return []
    merged = _deep_merge(
        (ctx.policy.get("ownership") or {}) if isinstance(ctx.policy.get("ownership"), dict) else {},
        raw.get("ownership") if isinstance(raw.get("ownership"), dict) else {},
    )
    if not merged:
        return []
    try:
        own = Ownership.parse(merged, where="ownership")
    except Exception:
        return []
    cat = QuestionCategory.BLOCKING_QUESTIONS.value
    if own.party_for(cat) is not None or own.legacy_party() is not None:
        return []
    return [
        _c(
            name,
            "OWN-002",
            "warning",
            "ownership",
            "nobody is accountable for blocking questions — every question raised against "
            "this contract will be unroutable and the design cannot be approved.",
            field="ownership",
            suggestion="Declare `ownership.business_owner` with `accountable_for: [blocking_questions]`.",
        )
    ]


_CHECKS: List[Callable[[Dict[str, Any], str, Optional[GovernanceContext]], List[ContractFinding]]] = [
    check_pk_missing_for_mutation,
    check_dedup_no_timestamp,
    check_dedup_sort_by_is_the_key,
    check_unknown_transformation_op,
    check_untagged_pii,
    check_pii_no_masking,
    check_no_delete_strategy,
    check_snapshot_deletes_for_good,
    check_no_quality,
    check_scd2_no_track_columns,
    check_natural_key_deprecated,
    check_unpartitioned_landing,
    check_no_volume_freshness_slo,
    check_append_on_resumable_stream,
    check_continuous_trigger,
    check_pre_rule_reads_post_column,
    check_ownership_single_point,
    check_ownership_unroutable_blocking,
]


# ── Public API ──────────────────────────────────────────────────────────────


def review_contract_dict(
    raw: Dict[str, Any], name: str, ctx: Optional[GovernanceContext] = None
) -> List[ContractFinding]:
    """Run every check against a parsed contract dict + optional resolved domain
    policy. This is also the *critic-mode* entry point (pass a proposed diff's dict)."""
    findings: List[ContractFinding] = []
    for check in _CHECKS:
        try:
            findings.extend(check(raw, name, ctx))
        except Exception:  # a check bug must never crash the lint
            continue
    return findings


def review_contract(path: str | Path, ctx: Optional[GovernanceContext] = None) -> List[ContractFinding]:
    """Lint one contract file. Resolves its domain/system policy automatically
    (walks up to `_domain.yaml`/`_system.yaml`) unless a ``ctx`` is supplied."""
    path = Path(path)
    try:
        raw = load_contract_yaml(path.read_text(encoding="utf-8"))
    except Exception as e:
        return [_c(path.stem, "PARSE-000", "critical", "parse", f"could not read YAML: {e}")]
    if not isinstance(raw, dict):
        return [_c(path.stem, "PARSE-000", "critical", "parse", "top-level YAML is not a mapping.")]
    if ctx is None:
        ctx = load_context(path)
    findings = review_contract_dict(raw, path.stem, ctx)
    fpath = str(path)
    for f in findings:
        f.file = fpath
    return findings


# ── Renderers ───────────────────────────────────────────────────────────────

_GH_LEVEL = {"critical": "error", "warning": "warning", "info": "notice"}


def _gh_escape(s: str) -> str:
    return s.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")


def render_github(report: "ContractReviewReport") -> str:
    """Render findings as GitHub Actions workflow commands (inline PR annotations).

    Emits one ``::error|warning|notice file=...,line=...,title=...::message`` per
    finding, then a plain summary line. Anchors to the file (and line, when known).
    """
    lines: List[str] = []
    for f in report.findings:
        level = _GH_LEVEL.get(f.severity, "notice")
        props = []
        if f.file:
            props.append(f"file={f.file}")
            props.append(f"line={f.line or 1}")
        title = f.check_id + (f":{f.field}" if f.field else "")
        props.append(f"title={_gh_escape(title).replace(',', '%2C')}")
        msg = _gh_escape(f.message + (f"  → {f.suggestion}" if f.suggestion else ""))
        lines.append(f"::{level} {','.join(props)}::{msg}")
    s = report.summary
    lines.append(
        f"Contract governance: {report.contracts_scanned} contract(s) · "
        f"{s.get('critical', 0)} critical · {s.get('warning', 0)} warning · {s.get('info', 0)} info"
    )
    return "\n".join(lines)


def gate_severity(report: "ContractReviewReport", *, rules_only: bool = True) -> Optional[str]:
    """The worst severity that should gate CI. By default only ``source='rules'``
    findings count — LLM judgment findings are advisory and never block."""
    pool = [f for f in report.findings if (not rules_only or f.source == "rules")]
    if not pool:
        return None
    return max((f.severity for f in pool), key=lambda s: SEVERITY_RANK.get(s, 0))


def iter_contract_files(paths: List[str | Path]) -> List[Path]:
    """Expand files/dirs into a sorted, de-duplicated list of contract YAML files."""
    files: List[Path] = []
    for p in paths:
        p = Path(p)
        if p.is_dir():
            files.extend(sorted(set(p.rglob("*.yaml")) | set(p.rglob("*.yml"))))
        elif p.exists():
            files.append(p)
    return files


def review_paths(paths: List[str | Path]) -> ContractReviewReport:
    """Lint one or more files/directories (recursively finds *.yaml / *.yml)."""
    files = iter_contract_files(paths)
    all_findings: List[ContractFinding] = []
    for f in files:
        all_findings.extend(review_contract(f))
    summary: Dict[str, int] = {"critical": 0, "warning": 0, "info": 0}
    for fnd in all_findings:
        summary[fnd.severity] = summary.get(fnd.severity, 0) + 1
    return ContractReviewReport(contracts_scanned=len(files), findings=all_findings, summary=summary)
