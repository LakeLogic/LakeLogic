"""Pub/Sub and Kinesis without Spark (2026-12-05): a Python reader through StreamSink.

Pub/Sub messages are acknowledged only after the batch is written and committed; Kinesis keeps
each shard's last sequence number in LakeLogic's checkpoint and resumes after it.
"""

import json
from types import SimpleNamespace

from lakelogic.core.stream_sink import KinesisShardSource, PubSubAckSource, SQLiteCheckpointStore, StreamSink


class _Proc:
    """Records each written batch; a failing write stops the run before the commit."""

    def __init__(self, fail_on=None):
        self.written, self.fail_on = [], fail_on
        self.contract = SimpleNamespace(dataset="t", materialization=None, primary_key=None)

    def run(self, frame):
        rows = frame.to_dicts()
        return SimpleNamespace(good=rows, bad=[], source_count=len(rows), good_count=len(rows), bad_count=0)

    def materialize(self, good, bad, target_path=None):
        if self.fail_on is not None and len(self.written) == self.fail_on:
            raise RuntimeError("write failed")
        self.written.append(good)


# -- Pub/Sub ------------------------------------------------------------------


class _FakeSubscriber:
    def __init__(self, messages):
        self.queue = list(messages)  # (ack_id, bytes)
        self.acked, self.extended = [], []

    def pull(self, request, timeout):
        n = request["max_messages"]
        batch, self.queue = self.queue[:n], self.queue[n:]
        msgs = [SimpleNamespace(ack_id=a, message=SimpleNamespace(data=d, message_id=a)) for a, d in batch]
        return SimpleNamespace(received_messages=msgs)

    def modify_ack_deadline(self, request):
        self.extended.extend(request["ack_ids"])

    def acknowledge(self, request):
        self.acked.extend(request["ack_ids"])


def _msgs(n):
    return [(f"a{i}", json.dumps({"id": i}).encode()) for i in range(n)]


def test_pubsub_acknowledges_a_batch_only_after_it_is_written(tmp_path):
    sub = _FakeSubscriber(_msgs(5))
    src = PubSubAckSource("trips", project="p", subscriber=sub, max_messages=2)
    proc = _Proc()
    s = StreamSink(source=src, processor=proc, checkpoint=SQLiteCheckpointStore(tmp_path / "c.sqlite"), batch_size=2)
    summary = s.run("available_now")
    assert [len(b) for b in proc.written] == [2, 2, 1]
    assert sub.acked == [f"a{i}" for i in range(5)]
    assert src.path == "projects/p/subscriptions/trips"
    assert summary.cursor == {"acked": 5}


def test_pubsub_leaves_a_failed_batch_unacknowledged_so_it_is_redelivered(tmp_path):
    sub = _FakeSubscriber(_msgs(4))
    src = PubSubAckSource("trips", project="p", subscriber=sub, max_messages=2)
    s = StreamSink(
        source=src, processor=_Proc(fail_on=1), checkpoint=SQLiteCheckpointStore(tmp_path / "c.sqlite"), batch_size=2
    )
    try:
        s.run("available_now")
    except RuntimeError:
        pass
    assert sub.acked == ["a0", "a1"]  # the second batch's write failed: not acknowledged


def test_an_unreadable_pubsub_message_is_quarantined_not_fatal(tmp_path):
    sub = _FakeSubscriber([("a0", b"{not json"), ("a1", b'{"id": 1}')])
    src = PubSubAckSource("projects/p/subscriptions/trips", subscriber=sub)
    proc = _Proc()
    StreamSink(source=src, processor=proc, checkpoint=SQLiteCheckpointStore(tmp_path / "c.sqlite")).run("available_now")
    assert "__type_err__record" in proc.written[0][0] and proc.written[0][1]["id"] == 1


# -- Kinesis ------------------------------------------------------------------


class _FakeKinesis:
    """Two shards; an iterator is (shard, index of the next record)."""

    def __init__(self, data):
        self.data = data  # shard -> [records]

    def list_shards(self, **kw):
        return {"Shards": [{"ShardId": s} for s in self.data]}

    def get_shard_iterator(self, StreamName, ShardId, ShardIteratorType, StartingSequenceNumber=None):
        seqs = [r["SequenceNumber"] for r in self.data[ShardId]]
        start = (
            0
            if ShardIteratorType == "TRIM_HORIZON"
            else (seqs.index(StartingSequenceNumber) + 1 if ShardIteratorType == "AFTER_SEQUENCE_NUMBER" else len(seqs))
        )
        return {"ShardIterator": (ShardId, start)}

    def get_records(self, ShardIterator, Limit):
        shard, i = ShardIterator
        recs = self.data[shard][i : i + Limit]
        nxt = i + len(recs)
        return {
            "Records": recs,
            "NextShardIterator": (shard, nxt),
            "MillisBehindLatest": 0 if nxt >= len(self.data[shard]) else 1000,
        }


def _rec(shard, i):
    return {"SequenceNumber": f"{shard}-{i:03d}", "Data": json.dumps({"id": f"{shard}{i}"}).encode()}


def test_kinesis_resumes_each_shard_after_its_committed_sequence_number(tmp_path):
    data = {"s0": [_rec("s0", i) for i in range(3)], "s1": [_rec("s1", i) for i in range(2)]}
    store = SQLiteCheckpointStore(tmp_path / "c.sqlite")
    proc = _Proc()
    first = StreamSink(
        source=KinesisShardSource("trips", client=_FakeKinesis(data), limit=2),
        processor=proc,
        checkpoint=store,
        batch_size=10,
    ).run("available_now")
    assert first.source_count == 5 and first.cursor == {"s0": "s0-002", "s1": "s1-001"}

    data["s0"].append(_rec("s0", 3))  # one new record arrives
    proc2 = _Proc()
    again = StreamSink(
        source=KinesisShardSource("trips", client=_FakeKinesis(data), limit=2),
        processor=proc2,
        checkpoint=store,
        batch_size=10,
    ).run("available_now")
    assert again.source_count == 1 and proc2.written[0][0]["id"] == "s03"


def test_kinesis_latest_reads_only_what_arrives_after_the_start(tmp_path):
    data = {"s0": [_rec("s0", 0)]}
    proc = _Proc()
    s = StreamSink(
        source=KinesisShardSource("trips", client=_FakeKinesis(data), starting_position="latest"),
        processor=proc,
        checkpoint=SQLiteCheckpointStore(tmp_path / "c.sqlite"),
    )
    assert s.run("available_now").source_count == 0


def test_a_pubsub_contract_runs_on_polars_and_writes_its_rows(tmp_path, monkeypatch):
    """End to end: the contract's `kind: pubsub` reaches the Python reader, not a refusal."""
    import lakelogic.core.stream_sink as ss
    from lakelogic import DataProcessor

    sub = _FakeSubscriber(_msgs(3))
    real = ss.PubSubAckSource
    monkeypatch.setattr(ss, "PubSubAckSource", lambda *a, **k: real(*a, **{**k, "subscriber": sub}))
    target = tmp_path / "bronze_trips"
    contract = {
        "version": "1.0",
        "info": {"title": "trips"},
        "dataset": "trips",
        "source": {
            "type": "stream",
            "path": "trips",
            "options": {"kind": "pubsub", "project": "p", "checkpoint": str(tmp_path / "ck.sqlite")},
        },
        "model": {"fields": [{"name": "id", "type": "integer"}]},
        "materialization": {"strategy": "append", "target_path": str(target), "format": "parquet"},
    }
    result = DataProcessor(contract, engine="polars").run_source()
    assert result.stream_summary["good_count"] == 3
    assert sub.acked == ["a0", "a1", "a2"]


def test_an_empty_pubsub_subscription_timing_out_is_an_empty_pull(tmp_path):
    """Real Pub/Sub answers a pull on an empty subscription with DEADLINE_EXCEEDED (2026-12-05)."""

    class DeadlineExceeded(Exception):
        pass

    class _Timeout(_FakeSubscriber):
        def pull(self, request, timeout):
            if not self.queue:
                raise DeadlineExceeded("Deadline Exceeded")
            return super().pull(request, timeout)

    sub = _Timeout(_msgs(2))
    s = StreamSink(
        source=PubSubAckSource("t", project="p", subscriber=sub),
        processor=_Proc(),
        checkpoint=SQLiteCheckpointStore(tmp_path / "c.sqlite"),
    )
    assert s.run("available_now").source_count == 2 and sub.acked == ["a0", "a1"]
