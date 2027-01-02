"""What a running dock sends to an OpenTelemetry collector, read from the bytes that leave it."""

import json
import shutil
import socket
import threading
import time
from collections import Counter, defaultdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest
from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import ExportMetricsServiceRequest
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest

from tests.conftest import TOKEN, until
from tests.test_s3 import KEYS, between, s3  # noqa: F401

SECRETS = {name: f"zq{name}{number}" for number, name in enumerate(
    ("content", "key", "folder", "run", "log", "writer", "stage", "maker", "record", "path", "query", "header"), 7310)}


class Collector:
    """Takes OTLP over HTTP, and keeps every request it gets."""

    def __init__(self):
        received = self.received = defaultdict(list)

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                received[self.path].append(self.rfile.read(int(self.headers["Content-Length"])))
                self.send_response(200)
                self.end_headers()

            def log_message(self, *_args):
                pass
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def spans(self):
        return [span for body in self.received["/v1/traces"] for one in
                ExportTraceServiceRequest.FromString(body).resource_spans for scope in one.scope_spans for span in scope.spans]

    def logs(self):
        return [(said(one.resource), record) for body in self.received["/v1/logs"] for one in
                ExportLogsServiceRequest.FromString(body).resource_logs for scope in one.scope_logs
                for record in scope.log_records]

    def points(self, name):
        """[(attributes, last point)] of each series of a metric."""
        last = {}
        for body in self.received["/v1/metrics"]:
            for one in ExportMetricsServiceRequest.FromString(body).resource_metrics:
                for metric in (metric for scope in one.scope_metrics for metric in scope.metrics if metric.name == name):
                    for point in getattr(metric, metric.WhichOneof("data")).data_points:
                        last[json.dumps(said(point), sort_keys=True)] = (said(point), point)
        return list(last.values())


def said(owner) -> dict:
    return {pair.key: getattr(pair.value, pair.value.WhichOneof("value")) for pair in owner.attributes}


@pytest.fixture
def collector():
    made = Collector()
    yield made
    made.server.shutdown()
    made.server.server_close()


@pytest.fixture(params=["folder", pytest.param("bucket", marks=pytest.mark.docker)])
def store(request, program, tmp_path):
    """The settings of a store, and what takes it away."""
    if request.param == "folder":
        return {}, lambda: shutil.move(program.folder / "dock", tmp_path / "gone")
    between = request.getfixturevalue("between")  # noqa: F811
    return {"DOCK_STORE": f"s3://wic-test/{SECRETS['folder']}", "DOCK_STORE_ACCESS_KEY_ID": KEYS["access_key_id"],
            "DOCK_STORE_SECRET_ACCESS_KEY": KEYS["secret_access_key"],
            "DOCK_STORE_ENDPOINT_URL": between.url,
            "XDG_CACHE_HOME": str(tmp_path / "cache")}, lambda: setattr(between, "fault", lambda method, path: 403)


def sending(url) -> dict:
    return {"OTEL_EXPORTER_OTLP_ENDPOINT": url, "OTEL_METRIC_EXPORT_INTERVAL": "300", "OTEL_BSP_SCHEDULE_DELAY": "100",
            "OTEL_BLRP_SCHEDULE_DELAY": "100"}


def test_a_dock_sends_linked_traces_counts_and_logs_and_names_nothing_it_keeps(program, collector, store, link):
    settings, take_away = store
    program.start(**settings, **sending(collector.url), DOCK_MAX_REQUESTS="4", DOCK_STALL_SECONDS="5")
    content = f"a line, {SECRETS['content']}\n".encode() * 2000
    key = {"key": f"{SECRETS['folder']}/{SECRETS['key']}"}
    trace, parent = "a" * 32, "b" * 16
    with program.client() as client:
        client.headers.update({"User-Agent": SECRETS["header"], "X-Forwarded-For": SECRETS["header"]})
        assert client.put("/v1/file", params=key, content=content,
                          headers={"traceparent": f"00-{trace}-{parent}-00"}).is_success  # which asks not to be recorded
        assert client.get("/v1/file", params=key, headers={"traceparent": SECRETS["header"]}).content == content
        assert client.get("/v1/file", params={"key": SECRETS["path"]}).status_code == 404
        assert client.get("/v1/files", params={"prefix": SECRETS["folder"]}).is_success
        assert client.put("/v1/record", params={"key": "r"}, json={"a": SECRETS["record"]}).is_success
        run = f"/v1/runs/{SECRETS['run']}/files/{SECRETS['log']}"
        assert client.post(f"{run}/lines", params={"writer": SECRETS["writer"], "sequence": 1}, content=content).is_success
        assert client.get(run).content == content
        assert client.put(f"/v1/results/{SECRETS['stage']}/f1", params={"made_by": SECRETS["maker"]}, content=content).is_success
        assert client.put("/v1/file", params=key, headers={"Authorization": f"Bearer {SECRETS['header']}"}).status_code == 401
        assert client.get(f"/{SECRETS['path']}", params={"q": SECRETS["query"]}).status_code == 404
        half = [link(program.url).ask("PUT", f"/v1/file?key={SECRETS['key']}{n}", "Content-Length: 9", body=b"a")
                for n in range(5)]  # one more than the dock takes at once
        answers = [one.rest() for one in half]
        refused = sum(answer.startswith(b"HTTP/1.1 503") for answer in answers)
        stalled = answers.count(b"")
        assert refused and stalled and refused + stalled == 5
        take_away()
        until(lambda: client.delete("/v1/file", params=key).status_code == 503, 60)
    time.sleep(0.5)
    program.process.terminate()
    assert program.process.wait(60) == 0

    sent = b"\n".join(body for bodies in collector.received.values() for body in bodies)
    private = SECRETS | {"token": TOKEN, "caller": "tests", "address": "127.0.0.1"}
    assert [name for name, value in private.items() if value.encode() in sent] == []
    assert SECRETS["key"] in program.log.read_text()  # the terminal, which goes nowhere, does name it
    assert f"trace={trace}" in program.log.read_text()

    spans = collector.spans()
    named = {span.name: span for span in spans}
    first = next(span for span in spans if span.name == "PUT /v1/file" and span.trace_id.hex() == trace)
    assert first.parent_span_id.hex() == parent
    if settings:  # a folder answers too fast for its calls to be worth a place in the trace
        assert "storage write" in {span.name for span in spans if span.parent_span_id == first.span_id}
    assert {"GET /v1/file", "GET /v1/files", "PUT /v1/record", "POST /v1/runs/{run}/files/{name}/lines",
            "PUT /v1/results/{stage}/{fingerprint}", "GET"} <= set(named)
    assert not any("health" in span.name for span in spans)
    missing = [span for span in spans if said(span).get("http.response.status_code") == 404]
    assert missing and all(span.status.code != 2 for span in missing)
    assert not [span for span in spans if said(span).get("error.type", "").endswith("Absent")]

    counts = Counter()
    for series, point in collector.points("http.server.request.duration"):
        counts[series.get("http.route"), series["http.response.status_code"]] += point.count
    assert counts["/v1/runs/{run}/files/{name}", 200] == counts["/v1/record", 200] == 1
    assert {series["dock.cut.reason"]: point.as_int for series, point in collector.points("dock.connections.cut")} == \
        {"stopped sending": stalled}
    [(_, busy)] = collector.points("dock.requests.busy")
    assert busy.as_int == refused
    moved = {series["dock.io.direction"]: point.as_int for series, point in collector.points("dock.storage.io")}
    assert moved["write"] > 0 and moved["read"] > 0
    calls = {series["dock.call.operation"] for series, _ in collector.points("dock.call.duration")}
    assert {"write", "read", "look", "walk"} <= calls
    for name in ("http.server.active_requests", "process.memory.usage", "process.cpu.time"):
        assert collector.points(name), name

    events = defaultdict(list)
    for resource, record in collector.logs():
        assert resource["service.name"] == "wic-dock"
        events[record.body.string_value].append(record)
    assert len(events["dock started"]) == len(events["dock stopped"]) == 1
    failure = said(events["storage failed a request"][-1])
    assert failure["http.route"] == "/v1/file" and "controllers/http/guard.py" in failure["dock.error.place"]


def test_a_dock_that_cannot_start_says_so_to_its_collector(program, collector):
    with pytest.raises(AssertionError, match="does not exist"):
        program.start(DOCK_STORE="file:///nowhere/zqnowhere", **sending(collector.url))
    assert "dock did not start" in [record.body.string_value for _, record in collector.logs()]
    assert b"zqnowhere" not in b"".join(body for bodies in collector.received.values() for body in bodies)


def test_an_absent_collector_changes_no_answer_and_does_not_hold_the_stop(program):
    with socket.create_server(("127.0.0.1", 0)) as free:
        port = free.getsockname()[1]
    program.start(**sending(f"http://127.0.0.1:{port}"))
    slowest = 0.0
    with program.client() as client:
        for number in range(60):
            began = time.monotonic()
            assert client.put("/v1/file", params={"key": f"k{number}"}, content=b"x").is_success
            slowest = max(slowest, time.monotonic() - began)
        time.sleep(1)
        assert client.get("/v1/file?key=k1").content == b"x"
    began = time.monotonic()
    program.process.terminate()
    assert program.process.wait(30) == 0 and time.monotonic() - began < 10
    assert slowest < 1
