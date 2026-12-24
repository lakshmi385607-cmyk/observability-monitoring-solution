import importlib
import json
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
import yaml
from opentelemetry.sdk.logs import LoggerProvider
from opentelemetry.sdk.logs.export import InMemoryLogRecordExporter, SimpleLogRecordProcessor
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from obsexport.sources import databricks_runs, demo_runs, snowflake_runs
from obsexport.telemetry import OTelHandler, Recorder

ROOT = Path(__file__).parents[1]
T0 = datetime(2030, 1, 1, tzinfo=timezone.utc)
T1 = T0 + timedelta(seconds=30)


class FakeConn:
    def __init__(self, rows):
        self.rows = rows

    def cursor(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return None

    def execute(self, sql, params):
        self.params = params

    def fetchall(self):
        return self.rows

    def __iter__(self):
        return iter(self.rows)


ROWS = [("q1", "WH", "SUCCESS", T0, T1, 100, None), ("q2", "WH", "FAIL", T0, T1, None, "boom")]


def test_snowflake_mapping():
    ok, bad = snowflake_runs(FakeConn(ROWS), T0, T1)
    assert (ok.status, ok.duration_s, ok.error) == ("success", 30, None)
    assert (bad.status, bad.bytes_scanned, bad.error) == ("failed", 0, "boom")


def test_databricks_mapping():
    rows = [(1, 9, "SUCCEEDED", T0, T1), (2, 9, "TIMED_OUT", T0, T1)]
    ok, bad = databricks_runs(FakeConn(rows), T0, T1)
    assert ok.status == "success" and ok.resource == "9"
    assert bad.error == "TIMED_OUT"


def test_demo_is_deterministic_and_in_window():
    runs = list(demo_runs(T0, T1))
    assert runs == list(demo_runs(T0, T1))
    assert all(T0 <= r.end < T1 and r.start <= r.end for r in runs)


def test_recorder_emits_all_three_signals(caplog):
    reader, spans = InMemoryMetricReader(), InMemorySpanExporter()
    traces = TracerProvider()
    traces.add_span_processor(SimpleSpanProcessor(spans))
    meter = MeterProvider(metric_readers=[reader]).get_meter("t")
    recorder = Recorder(meter, traces.get_tracer("t"), logging.getLogger("pipeline"))
    with caplog.at_level(logging.INFO):
        assert recorder.record(snowflake_runs(FakeConn(ROWS), T0, T1)) == 2

    metrics = reader.get_metrics_data().resource_metrics[0].scope_metrics[0].metrics
    points = {m.name: m.data.data_points for m in metrics}
    assert sum(p.value for p in points["pipeline.runs"]) == 2
    assert all("run_id" not in p.attributes for p in points["pipeline.runs"])
    done = spans.get_finished_spans()
    assert [s.end_time - s.start_time for s in done] == [30 * 10**9] * 2
    assert not done[1].status.is_ok
    assert [r.levelname for r in caplog.records] == ["INFO", "ERROR"]


def test_logs_carry_trace_context_and_attributes():
    exporter, provider = InMemoryLogRecordExporter(), LoggerProvider()
    provider.add_log_record_processor(SimpleLogRecordProcessor(exporter))
    logger = logging.Logger("isolated")
    logger.addHandler(OTelHandler(provider.get_logger("t")))
    meter = MeterProvider().get_meter("t")
    Recorder(meter, TracerProvider().get_tracer("t"), logger).record(
        snowflake_runs(FakeConn(ROWS), T0, T1)
    )
    failed = exporter.get_finished_logs()[1].log_record
    assert failed.trace_id and failed.attributes["status"] == "failed"
    assert "boom" in failed.body


def test_entry_point_imports():
    importlib.import_module("obsexport.__main__")


@pytest.mark.parametrize("path", [*ROOT.glob("config/**/*.yml"), *ROOT.glob("k8s/*.yaml")], ids=str)
def test_yaml_parses(path):
    assert all(yaml.safe_load_all(path.read_text()))


def test_dashboard_uses_provisioned_sources():
    base = ROOT / "config/grafana"
    sources = yaml.safe_load((base / "provisioning/datasources/sources.yml").read_text())
    uids = {s["uid"] for s in sources["datasources"]}
    board = json.loads((base / "dashboards/pipelines.json").read_text())
    assert {p["datasource"]["uid"] for p in board["panels"]} <= uids
