from datetime import datetime, timezone
import json
import subprocess
import sys
from types import SimpleNamespace

from pyspark.sql import SparkSession
import pytest

from common.es_sink import bulk_actions
from speed.events import ENVELOPE_SCHEMA, normalize_events
from speed.stream import arguments, start_query


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[2]").appName("speed-tests")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.ui.enabled", "false").getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def envelopes():
    clock = datetime(2026, 8, 22, tzinfo=timezone.utc)
    payloads = [
        ("pump.create", {"mint": "synthetic-token", "creator": "creator",
                         "seen_at": clock.timestamp(), "sig": "create", "slot": 1}),
        ("pump.trade", {"mint": "synthetic-token", "user": "buyer",
                        "ts": clock.timestamp() + 1, "sig": "same-transaction",
                        "slot": 2, "sol": 0.1, "is_buy": True}),
        ("pump.complete", {"mint": "synthetic-token", "seen_at": clock.timestamp() + 61,
                           "sig": "complete", "slot": 3}),
        ("pump.trade", "{broken json"),
        ("pump.meta", {"mint": "synthetic-token", "seen_at": clock.timestamp()}),
    ]
    return [{"topic": topic, "partition": 0, "offset": i, "kafka_timestamp": clock,
             "value": value if isinstance(value, str) else json.dumps(value)}
            for i, (topic, value) in enumerate(payloads)]


def test_current_collector_contract_and_invalid_messages(spark, envelopes):
    rows = {r.source_offset: r for r in normalize_events(
        spark.createDataFrame(envelopes, ENVELOPE_SCHEMA)).collect()}
    assert rows[0].event_type == "create"
    assert rows[0].event_time_source == "seen_at"
    assert rows[1].event_type == "trade" and rows[1].wallet == "buyer"
    assert rows[1].event_time_source == "payload_ts"
    assert rows[1].sol == 0.1
    assert rows[2].event_type == "complete"
    assert rows[3].validation_error == "invalid_json"
    assert rows[4].validation_error == "unsupported_topic"
    assert [rows[i].validation_error for i in (0, 1, 2)] == [None, None, None]
    assert rows[0].event_date == "2026.08.22"


def test_identity_does_not_collapse_distinct_logs_in_a_transaction(spark, envelopes):
    first = envelopes[1]
    second = {**first, "offset": 99}
    result = normalize_events(spark.createDataFrame([first, second], ENVELOPE_SCHEMA))
    ids = {r.doc_id for r in result.select("doc_id").collect()}
    assert ids == {"pump.trade:0:1", "pump.trade:0:99"}


def test_file_stream_checkpoint_restart(spark, envelopes, tmp_path):
    source, output, checkpoint = (tmp_path / name for name in ("input", "output", "checkpoint"))
    source.mkdir()
    serializable = [{**r, "kafka_timestamp": r["kafka_timestamp"].isoformat()} for r in envelopes]
    (source / "events.json").write_text("\n".join(json.dumps(r) for r in serializable) + "\n")
    args = arguments(["--source", "files", "--sink", "json", "--input", str(source),
                      "--output", str(output), "--checkpoint", str(checkpoint), "--available-now"])
    for _ in range(2):
        query = start_query(spark, args)
        query.awaitTermination(90)
        assert not query.isActive and query.exception() is None
    actual = spark.read.json(str(output))
    assert actual.count() == len(envelopes)
    assert actual.select("doc_id").distinct().count() == len(envelopes)
    assert actual.where("validation_error IS NOT NULL").count() == 2


def test_elasticsearch_actions_keep_ids_and_quarantine_errors():
    rows = [
        SimpleNamespace(doc_id="pump.trade:0:7", event_date="2026.08.22",
                        validation_error=None, document='{"mint":"synthetic-token"}'),
        SimpleNamespace(doc_id="pump.trade:0:8", event_date="2026.08.22",
                        validation_error="invalid_json", document='{"validation_error":"invalid_json"}'),
    ]
    actions = list(bulk_actions(rows, "speed-test"))
    assert actions[0]["_id"] == "pump.trade:0:7"
    assert actions[0]["_index"] == "speed-test-2026.08.22"
    assert actions[0]["_source"]["mint"] == "synthetic-token"
    assert actions[1]["_index"] == "speed-test-invalid-2026.08.22"
    assert actions[1]["_op_type"] == "index"


def test_cli_writes_native_spark_progress_json(envelopes, tmp_path):
    source = tmp_path / "input"
    source.mkdir()
    rows = [{**r, "kafka_timestamp": r["kafka_timestamp"].isoformat()} for r in envelopes]
    (source / "events.json").write_text("\n".join(json.dumps(r) for r in rows) + "\n")
    progress = tmp_path / "progress.json"
    result = subprocess.run([
        sys.executable, "-m", "speed.stream", "--master", "local[2]",
        "--source", "files", "--sink", "json", "--input", str(source),
        "--output", str(tmp_path / "output"), "--checkpoint", str(tmp_path / "checkpoint"),
        "--available-now", "--progress-json", str(progress),
    ], capture_output=True, text=True, timeout=90)
    assert result.returncode == 0, result.stderr
    report = json.loads(progress.read_text())
    assert report["source"] == "files" and report["sink"] == "json"
    assert sum(p["numInputRows"] for p in report["recent_progress"]) == len(envelopes)
    assert report["recent_progress"][0]["id"]
