"""Turns `Run` records into one metric set, one trace span and one log line each."""

import logging
from collections.abc import Iterable
from datetime import datetime, timezone

from opentelemetry import context as otel_context
from opentelemetry.logs import Logger, LogRecord, SeverityNumber
from opentelemetry.metrics import Meter
from opentelemetry.trace import SpanKind, Status, StatusCode, Tracer, set_span_in_context

from .sources import Run


def to_ns(t: datetime) -> int:
    if t.tzinfo is None:
        t = t.replace(tzinfo=timezone.utc)  # both platforms are queried in UTC
    return int(t.timestamp() * 1e9)


class OTelHandler(logging.Handler):
    """Forwards standard log records, with their run attributes, to OpenTelemetry."""

    FIELDS = ("platform", "resource", "status", "run_id", "duration_s")

    def __init__(self, logger: Logger):
        super().__init__()
        self._otel = logger

    def emit(self, record: logging.LogRecord) -> None:
        error = record.levelno >= logging.ERROR
        self._otel.emit(
            LogRecord(
                timestamp=int(record.created * 1e9),
                context=otel_context.get_current(),
                severity_number=SeverityNumber.ERROR if error else SeverityNumber.INFO,
                severity_text=record.levelname,
                body=record.getMessage(),
                attributes={k: getattr(record, k) for k in self.FIELDS if hasattr(record, k)},
            )
        )


class Recorder:
    def __init__(self, meter: Meter, tracer: Tracer, logger: logging.Logger):
        self.tracer, self.logger = tracer, logger
        self.runs = meter.create_counter("pipeline.runs", description="Finished runs")
        self.bytes = meter.create_counter("pipeline.scanned", unit="By")
        self.duration = meter.create_histogram("pipeline.duration", unit="s")

    def record(self, runs: Iterable[Run]) -> int:
        n = 0
        for run in runs:
            # run_id stays out of metric labels to keep cardinality bounded.
            labels = {"platform": run.platform, "resource": run.resource, "status": run.status}
            self.runs.add(1, labels)
            self.bytes.add(run.bytes_scanned, labels)
            self.duration.record(run.duration_s, labels)

            span = self.tracer.start_span(
                f"{run.platform} run", kind=SpanKind.CLIENT, start_time=to_ns(run.start),
                attributes={**labels, "run_id": run.run_id},
            )
            if run.error:
                span.set_status(Status(StatusCode.ERROR, run.error))
            level = logging.ERROR if run.error else logging.INFO
            extra = {**labels, "run_id": run.run_id, "duration_s": run.duration_s}
            context = set_span_in_context(span)
            self._log(level, run, extra, context)
            span.end(end_time=to_ns(run.end))
            n += 1
        return n

    def _log(self, level: int, run: Run, extra: dict, context) -> None:
        token = otel_context.attach(context)  # links the log line to its trace
        try:
            detail = f": {run.error}" if run.error else ""
            self.logger.log(level, "%s run %s%s", run.resource, run.status, detail, extra=extra)
        finally:
            otel_context.detach(token)
