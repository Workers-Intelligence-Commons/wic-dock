"""Traces, metrics and logs in OpenTelemetry form, sent over OTLP when an
OTEL_EXPORTER_OTLP_*ENDPOINT variable names a collector.

What is recorded here may leave the machine. Never pass a key, a file's bytes,
a caller's name, a run's name, a token, an IP address, a raw URL or the message
of an exception. These go to the lines on the terminal alone, which are written
with `logging` and never sent."""

import contextlib
import logging
import os
import threading
import time
import traceback
import uuid
from contextvars import ContextVar
from importlib.metadata import version
from pathlib import Path

from opentelemetry import logs, metrics, trace
from opentelemetry.context import Context
from opentelemetry.exporter.otlp.proto.http.log_exporter import OTLPLogExporter
from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.metrics import Observation
from opentelemetry.sdk.logs import LoggerProvider
from opentelemetry.sdk.logs.export import BatchLogRecordProcessor
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import NonRecordingSpan, SpanContext, SpanKind, StatusCode, TraceFlags
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

PACKAGE = Path(__file__).resolve().parent
SEVERITY = {logging.INFO: logs.SeverityNumber.INFO, logging.WARNING: logs.SeverityNumber.WARN,
            logging.ERROR: logs.SeverityNumber.ERROR}
CALL_SECONDS = (0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 60)
MAX_CALL_SPANS = 500  # of one request, which can read a file piece by piece for hours: past them, only metrics count
TRACED = 0.001  # seconds: a small read of a folder makes a dozen shorter calls, each quicker than its own trace
LAST = 5  # seconds an absent collector may delay the stop

_tracer, _meter = trace.get_tracer("dock"), metrics.get_meter("dock")
_propagator = TraceContextTextMapPropagator()
_calls_told = False  # whether anything takes what is measured of calls: a request makes several
_call_spans = ContextVar("dock_call_spans", default=None)  # [how many more the request under way may have]

_call_duration = _meter.create_histogram(
    "dock.call.duration", unit="s", description="Duration of calls to the folder or the bucket that keeps the files.",
    explicit_bucket_boundaries_advisory=CALL_SECONDS)
_moved = _meter.create_counter(
    "dock.storage.io", unit="By", description="Bytes read from and written to the folder or the bucket.")
_busy = _meter.create_counter(
    "dock.requests.busy", unit="{request}", description="Requests refused because too many were under way.")
_cut = _meter.create_counter(
    "dock.connections.cut", unit="{connection}", description="Connections the dock cut, by reason.")


# Start and stop

class Telemetry:
    """What one process sends with, from start to close."""

    def __init__(self, providers):
        self._providers = providers

    def close(self):
        """Send what is left, all at once so that an absent collector delays the stop only once."""
        event("dock stopped")
        ending = [threading.Thread(target=one.shutdown, daemon=True) for one in self._providers]
        for one in ending:
            one.start()
        limit = time.monotonic() + LAST
        for one in ending:
            one.join(max(0.0, limit - time.monotonic()))


def _sends(signal) -> bool:
    if os.environ.get(f"OTEL_{signal}_EXPORTER", "").strip().lower() == "none":
        return False
    return any(os.environ.get(name) for name in (f"OTEL_EXPORTER_OTLP_{signal}_ENDPOINT", "OTEL_EXPORTER_OTLP_ENDPOINT"))


def start() -> Telemetry:
    """Set up what this process sends. Called once, in the process that answers."""
    said = version("wic-dock")
    resource = Resource.create({"service.version": said, "service.instance.id": str(uuid.uuid4())})
    if resource.attributes.get("service.name", "").startswith("unknown_service"):
        resource = resource.merge(Resource({"service.name": "wic-dock"}))
    how = {"resource": resource, "shutdown_on_exit": False}
    global _calls_told
    _calls_told = _sends("TRACES") or _sends("METRICS")

    traces = TracerProvider(**how)  # also with no collector: the terminal's lines carry the trace they belong to
    if _sends("TRACES"):
        traces.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
    trace.set_tracer_provider(traces)
    providers = [traces]
    if _sends("METRICS"):
        providers.append(MeterProvider(metric_readers=[PeriodicExportingMetricReader(OTLPMetricExporter())], **how))
        metrics.set_meter_provider(providers[-1])
        _observe()
    if _sends("LOGS"):
        providers.append(LoggerProvider(**how))
        providers[-1].add_log_record_processor(BatchLogRecordProcessor(OTLPLogExporter()))
        logs.set_logger_provider(providers[-1])
    event("dock started", {"service.version": said})
    return Telemetry(providers)


def _observe():
    def memory(_options):
        with contextlib.suppress(OSError):
            yield Observation(int(Path("/proc/self/statm").read_text().split()[1]) * os.sysconf("SC_PAGE_SIZE"))

    def processor(_options):
        times = os.times()
        yield Observation(times.user, {"cpu.mode": "user"})
        yield Observation(times.system, {"cpu.mode": "system"})
    _meter.create_observable_up_down_counter("process.memory.usage", [memory], "By", "Resident memory of the process.")
    _meter.create_observable_counter("process.cpu.time", [processor], "s", "Processor time used by the process.")


# Events

def error_type(error) -> str:
    kind = type(error)
    return kind.__qualname__ if kind.__module__ == "builtins" else f"{kind.__module__}.{kind.__qualname__}"


def _place(error) -> str:
    """The dock's own lines the error went through, outermost first."""
    frames = ((Path(one.filename), one) for one in traceback.extract_tb(error.__traceback__))
    return " > ".join(f"{path.relative_to(PACKAGE)}:{one.lineno} {one.name}" for path, one in frames
                      if path.is_relative_to(PACKAGE))


def event(message, attributes=None, level=logging.INFO, error=None):
    """Send one event. The message is a fixed text: what varies goes in the attributes."""
    fields = dict(attributes or {})
    if error is not None:
        fields |= {"exception.type": error_type(error), "dock.error.place": _place(error)}
    logs.get_logger("dock").emit(timestamp=time.time_ns(), severity_number=SEVERITY[level],
                                 severity_text=logging.getLevelName(level), body=message, attributes=fields)


def trace_shown() -> str:
    """The trace under way, as a line on the terminal ends with it."""
    context = trace.get_current_span().get_span_context()
    return f" trace={trace.format_trace_id(context.trace_id)}" if context.is_valid else ""


# Traces

def fail(span, kind):
    span.set_attribute("error.type", kind)
    span.set_status(StatusCode.ERROR)


def called_from(traceparent) -> Context:
    """The context that continues a caller's trace, recorded even when the caller asks that it is not, or an empty one
    that starts a new trace."""
    given = _propagator.extract({"traceparent": traceparent} if traceparent else {}, context=Context())
    caller = trace.get_current_span(given).get_span_context()
    if not caller.is_valid:
        return Context()
    recorded = SpanContext(caller.trace_id, caller.span_id, is_remote=True, trace_flags=TraceFlags(TraceFlags.SAMPLED))
    return trace.set_span_in_context(NonRecordingSpan(recorded), Context())


@contextlib.contextmanager
def request(method, parent):
    """Trace one request. What fails it is told by its type only."""
    budget = _call_spans.set([MAX_CALL_SPANS])
    try:
        with _tracer.start_as_current_span(method, context=parent, kind=SpanKind.SERVER,
                                           attributes={"http.request.method": method}, record_exception=False,
                                           set_status_on_exception=False) as span:
            try:
                yield span
            except Exception as error:
                fail(span, error_type(error))
                raise
    finally:
        _call_spans.reset(budget)


@contextlib.contextmanager
def call(operation, ordinary=()):
    """Time one call to what keeps the files. A request's trace shows it when it fails or takes at least TRACED.
    ordinary: the exceptions that are an answer, such as that there is no such file."""
    if not _calls_told:
        yield
        return
    at, began, failure = time.time_ns(), time.perf_counter(), None
    try:
        yield
    except Exception as error:
        failure = None if isinstance(error, ordinary) else error_type(error)
        raise
    finally:
        seconds, budget = time.perf_counter() - began, _call_spans.get()
        called(operation, seconds, failure)
        if budget is not None and budget[0] > 0 and (seconds >= TRACED or failure):
            budget[0] -= 1
            span = _tracer.start_span(f"storage {operation}", kind=SpanKind.CLIENT, start_time=at,
                                      attributes={"dock.call.operation": operation})
            if failure:
                fail(span, failure)
            span.end(at + int(seconds * 1e9))


# Metrics

def called(operation, seconds, failure=None):
    _call_duration.record(seconds, {"dock.call.operation": operation} | ({"error.type": failure} if failure else {}))


def moved(direction, count):
    _moved.add(count, {"dock.io.direction": direction})


def busy():
    _busy.add(1)


def cut(reason):
    _cut.add(1, {"dock.cut.reason": reason})
