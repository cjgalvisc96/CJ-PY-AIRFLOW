from datetime import timedelta
from types import SimpleNamespace

import pytest
from opentelemetry import metrics, trace
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import StatusCode

from airflow_pipelines.common import observability as obs


@pytest.fixture
def spans(monkeypatch):
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    monkeypatch.setattr(obs, "get_tracer", lambda: provider.get_tracer("test"))
    return exporter


@pytest.fixture
def metric_reader(monkeypatch):
    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])
    monkeypatch.setattr(obs, "get_meter", lambda: provider.get_meter("test"))
    return reader


def _points(reader, name):
    data = reader.get_metrics_data()
    return [
        point
        for rm in data.resource_metrics
        for sm in rm.scope_metrics
        for metric in sm.metrics
        if metric.name == name
        for point in metric.data.data_points
    ]


@pytest.fixture
def global_providers(monkeypatch):
    """Capture set_*_provider calls instead of mutating the process-wide OTel globals."""
    state = {"tracer": trace.NoOpTracerProvider(), "meter": metrics.NoOpMeterProvider()}
    monkeypatch.setattr(trace, "get_tracer_provider", lambda: state["tracer"])
    monkeypatch.setattr(trace, "set_tracer_provider", lambda p: state.__setitem__("tracer", p))
    monkeypatch.setattr(metrics, "get_meter_provider", lambda: state["meter"])
    monkeypatch.setattr(metrics, "set_meter_provider", lambda p: state.__setitem__("meter", p))
    return state


def test_no_endpoint_means_noop(global_providers):
    assert obs.configure_telemetry() is False
    assert obs.configure_telemetry() is False  # cached
    obs.flush_telemetry()  # no-op, must not raise
    assert isinstance(global_providers["tracer"], trace.NoOpTracerProvider)


def test_endpoint_installs_otlp_providers(monkeypatch, global_providers):
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:1")
    assert obs.configure_telemetry() is True
    tracer_provider = global_providers["tracer"]
    meter_provider = global_providers["meter"]
    assert isinstance(tracer_provider, TracerProvider)
    assert isinstance(meter_provider, MeterProvider)
    assert tracer_provider.resource.attributes["service.name"] == "airflow-pipelines"

    flushed = []
    monkeypatch.setattr(tracer_provider, "force_flush", lambda *a, **k: flushed.append("t"))
    monkeypatch.setattr(meter_provider, "force_flush", lambda *a, **k: flushed.append("m"))
    obs.flush_telemetry()
    assert flushed == ["t", "m"]
    assert obs.configure_telemetry() is True  # cached
    meter_provider.shutdown()
    tracer_provider.shutdown()


def test_existing_sdk_providers_are_reused(monkeypatch, global_providers):
    """Inside a task Airflow already installed SDK providers: they must not be replaced."""
    airflow_tracer, airflow_meter = TracerProvider(), MeterProvider()
    global_providers.update(tracer=airflow_tracer, meter=airflow_meter)
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:1")
    assert obs.configure_telemetry() is True
    assert global_providers["tracer"] is airflow_tracer
    assert global_providers["meter"] is airflow_meter


def test_flush_skips_providers_without_force_flush(monkeypatch, global_providers):
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:1")
    global_providers.update(tracer=TracerProvider(), meter=MeterProvider())
    obs.configure_telemetry()
    global_providers.update(tracer=object(), meter=object())
    obs.flush_telemetry()  # objects without force_flush are ignored


def test_get_tracer_and_meter_work_without_endpoint():
    assert obs.get_tracer() is not None
    assert obs.get_meter() is not None
    with obs.span("adhoc", key="value"):
        pass


def test_traced_records_successful_span(spans):
    @obs.traced("unit.ok", component="test")
    def add(a, b):
        return a + b

    assert add(1, 2) == 3
    (span,) = spans.get_finished_spans()
    assert span.name == "unit.ok"
    assert span.attributes["component"] == "test"
    assert span.status.status_code != StatusCode.ERROR


def test_traced_records_failures(spans):
    @obs.traced()
    def boom():
        raise RuntimeError("nope")

    with pytest.raises(RuntimeError):
        boom()
    (span,) = spans.get_finished_spans()
    assert span.name.endswith("boom")
    assert span.status.status_code == StatusCode.ERROR
    assert span.events[0].name == "exception"


def test_record_rows(metric_reader):
    obs.record_rows("orders", "loaded", 5, file="a")
    (point,) = _points(metric_reader, "pipeline.rows")
    assert point.value == 5
    assert dict(point.attributes) == {"pipeline": "orders", "stage": "loaded", "file": "a"}


def test_on_task_failure_counts_and_logs(metric_reader, caplog):
    ti = SimpleNamespace(dag_id="d", task_id="t", try_number=2)
    obs.on_task_failure({"task_instance": ti, "run_id": "r1", "exception": ValueError("x")})
    (point,) = _points(metric_reader, "pipeline.task.failures")
    assert dict(point.attributes) == {"dag_id": "d", "task_id": "t"}
    assert "dag_id=d task_id=t run_id=r1 try=2" in caplog.text


def test_on_task_failure_with_minimal_context(metric_reader):
    obs.on_task_failure({"dag": SimpleNamespace(dag_id="from_dag")})
    (point,) = _points(metric_reader, "pipeline.task.failures")
    assert dict(point.attributes) == {"dag_id": "from_dag", "task_id": "unknown"}


def test_on_dag_run_finished(metric_reader):
    obs.on_dag_run_finished({"dag_run": SimpleNamespace(dag_id="d", state="success")})
    obs.on_dag_run_finished({"dag": SimpleNamespace(dag_id="d2")})
    attrs = sorted(
        tuple(sorted(p.attributes.items()))
        for p in _points(metric_reader, "pipeline.dagrun.finished")
    )
    assert attrs == [
        (("dag_id", "d"), ("state", "success")),
        (("dag_id", "d2"), ("state", "unknown")),
    ]


def test_default_args():
    args = obs.default_args("team", retries=3)
    assert args["owner"] == "team"
    assert args["retries"] == 3
    assert args["retry_delay"] == timedelta(seconds=30)
    assert args["on_failure_callback"] is obs.on_task_failure
