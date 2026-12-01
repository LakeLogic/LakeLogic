"""Two silent failures seen on Fabric (RideFlow, 2026-11-28).

1. A contract that quarantines every row, or more rows than it keeps, now FAILS the run. The run
   log already said `partial`, but `has_failures` counted only `failed`, so the notebook did not
   raise: Stripe charges quarantined all 1,247,517 rows and the pipeline reported Completed.
2. A reset clears the stream checkpoints it makes stale. It dropped the tables but kept the
   checkpoints, so the next run died with DIFFERENT_DELTA_TABLE_READ_BY_STREAMING_SOURCE.
"""

from types import SimpleNamespace

from lakelogic.pipeline.runner import LakehousePipeline, PipelineRunSummary


def _summary(*rows):
    s = PipelineRunSummary.__new__(PipelineRunSummary)
    s.results = []
    for entity, status, good, bad in rows:
        PipelineRunSummary.append(s, entity, "silver", status, rows_good=good, rows_bad=bad)
    return s


def test_every_row_quarantined_fails_the_run_with_the_counts():
    s = _summary(
        ("silver_stripe_charges", "all_rows_quarantined", 0, 1247517), ("silver_stripe_refunds", "success", 10, 0)
    )
    assert s.has_failures()
    msg = s.failure_details()
    assert "silver_stripe_charges [silver]: quarantined 1247517 row(s) and kept 0" in msg
    assert "refunds" not in msg


def test_more_rejected_than_kept_fails_too():
    assert _summary(("silver_x", "mostly_quarantined", 3, 143)).has_failures()


def test_a_deliberate_few_bad_rows_still_succeed():
    assert not _summary(("silver_trips", "success", 98_500, 1_500), ("gold_trips", "no_new_rows", 0, 0)).has_failures()


def test_a_plain_failure_is_still_reported_with_its_error():
    s = PipelineRunSummary.__new__(PipelineRunSummary)
    s.results = []
    PipelineRunSummary.append(s, "gold_x", "gold", "failed", error="boom")
    assert s.has_failures() and "gold_x [gold]: boom" in s.failure_details()


# ── reset clears stale stream checkpoints ───────────────────────────────────────────────────
def _contract(entity, layer, table, ckpt=None, src="table:cat.bronze.bronze_trips"):
    cd = {"info": {"table_name": table}, "source": {"type": "stream" if ckpt else "table", "path": src}}
    if ckpt:
        cd["source"]["options"] = {"checkpoint": str(ckpt)}
    return SimpleNamespace(entity=entity, layer=layer, contract_dict=cd)


def _clear(contracts, layers):
    runner = SimpleNamespace(spark=None, _stream_checkpoint=LakehousePipeline._stream_checkpoint)
    return LakehousePipeline._clear_stream_checkpoints(runner, contracts, layers)


def test_resetting_a_streams_layer_clears_its_checkpoint(tmp_path):
    ck = tmp_path / "_checkpoints" / "silver_trips"
    (ck / "offsets").mkdir(parents=True)
    contracts = [
        _contract("bronze_trips", "bronze", "bronze_trips"),
        _contract("silver_trips", "silver", "silver_trips", ckpt=ck),
    ]
    assert _clear(contracts, {"bronze", "silver"}) == [str(ck)]
    assert not ck.exists()


def test_a_stream_reading_a_reset_table_is_cleared_even_if_its_layer_is_not_reset(tmp_path):
    ck = tmp_path / "silver_trips"
    ck.mkdir()
    contracts = [
        _contract("bronze_trips", "bronze", "bronze_trips"),
        _contract("silver_trips", "silver", "silver_trips", ckpt=ck),
    ]
    assert _clear(contracts, {"bronze"}) == [str(ck)]


def test_unrelated_streams_and_reloads_keep_their_checkpoints(tmp_path):
    ck = tmp_path / "silver_payments"
    ck.mkdir()
    contracts = [
        _contract("bronze_trips", "bronze", "bronze_trips"),
        _contract("silver_payments", "silver", "silver_payments", ckpt=ck, src="table:cat.bronze.bronze_payments"),
    ]
    assert _clear(contracts, {"bronze"}) == []
    assert _clear(contracts, set()) == []
    assert ck.exists()


def test_a_default_checkpoint_beside_the_contract_is_cleared(tmp_path, monkeypatch):
    # No options.checkpoint: the processor keeps it at <contract dir>/_checkpoints/<dataset>.
    # A reset used to skip it, so the rebuilt stream treated every file as read (2026-12-01).
    monkeypatch.delenv("LAKELOGIC_CHECKPOINT_ROOT", raising=False)
    contract_file = tmp_path / "bronze" / "bronze_pos_line.yaml"
    contract_file.parent.mkdir()
    contract_file.write_text("x")
    ck = tmp_path / "bronze" / "_checkpoints" / "bronze_pos_line"
    (ck / "offsets").mkdir(parents=True)
    cd = {
        "dataset": "bronze_pos_line",
        "info": {"table_name": "bronze_pos_line"},
        "source": {"type": "stream", "path": "/landing/pos_line", "options": {"kind": "files"}},
    }
    c = SimpleNamespace(entity="bronze_pos_line", layer="bronze", contract_dict=cd, path=str(contract_file))
    assert _clear([c], {"bronze"}) == [str(ck)]
    assert not ck.exists()


def test_a_default_checkpoint_under_the_checkpoint_root(tmp_path, monkeypatch):
    monkeypatch.setenv("LAKELOGIC_CHECKPOINT_ROOT", str(tmp_path / "ckpts"))
    cd = {"dataset": "bronze_x", "source": {"type": "stream", "path": "/landing/x"}}
    assert LakehousePipeline._stream_checkpoint(cd, "") == f"{tmp_path / 'ckpts'}/bronze_x"
