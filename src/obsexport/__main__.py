"""Polls the configured sources and exports over OTLP/HTTP.

OBS_SOURCES       comma-separated: demo, snowflake, databricks (default: demo)
OBS_INTERVAL      seconds between polls (default: 60)
OBS_LAG_MINUTES   how far behind now to read, for late-arriving views (default: 0)
"""

import logging
import os
import signal
import threading
from datetime import datetime, timedelta, timezone

from opentelemetry.exporter.otlp.proto.http.log_exporter import OTLPLogExporter
from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.logs import LoggerProvider
from opentelemetry.sdk.logs.export import BatchLogRecordProcessor
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

from . import sources
from .telemetry import OTelHandler, Recorder

log = logging.getLogger("obsexport")


def read(name: str, since: datetime, until: datetime) -> list[sources.Run]:
    if name == "demo":
        return list(sources.demo_runs(since, until))
    connect, fetch = {
        "snowflake": (sources.connect_snowflake, sources.snowflake_runs),
        "databricks": (sources.connect_databricks, sources.databricks_runs),
    }[name]
    conn = connect()
    try:
        return list(fetch(conn, since, until))
    finally:
        conn.close()


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    resource = Resource.create({"service.name": "obsexport"})
    reader = PeriodicExportingMetricReader(OTLPMetricExporter(), export_interval_millis=15000)
    meters = MeterProvider(resource=resource, metric_readers=[reader])
    traces = TracerProvider(resource=resource)
    traces.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
    logs = LoggerProvider(resource=resource)
    logs.add_log_record_processor(BatchLogRecordProcessor(OTLPLogExporter()))
    run_log = logging.getLogger("pipeline")
    run_log.addHandler(OTelHandler(logs.get_logger("pipeline")))
    recorder = Recorder(meters.get_meter("obsexport"), traces.get_tracer("obsexport"), run_log)

    names = [s.strip() for s in os.getenv("OBS_SOURCES", "demo").split(",") if s.strip()]
    interval = float(os.getenv("OBS_INTERVAL", "60"))
    lag = timedelta(minutes=float(os.getenv("OBS_LAG_MINUTES", "0")))
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())

    begin = datetime.now(timezone.utc) - lag - timedelta(seconds=interval)
    cursor = dict.fromkeys(names, begin)
    while not stop.is_set():
        until = datetime.now(timezone.utc) - lag
        for name in names:
            try:
                n = recorder.record(read(name, cursor[name], until))
                cursor[name] = until  # only advance on success, so a failed window is retried
                log.info("exported %d runs from %s", n, name)
            except Exception:
                log.exception("reading %s failed; will retry", name)
        stop.wait(interval)
    for provider in (meters, traces, logs):
        provider.shutdown()


if __name__ == "__main__":
    main()
