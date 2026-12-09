"""OpenTelemetry instrumentation for *our* task code.

Airflow itself exports scheduler/executor metrics and DAG-run/task traces through its
native ``[metrics] otel_on`` / ``[traces] otel_on`` settings. This module adds the
business-level signals that Airflow cannot know about:

* spans around expensive steps (API calls, embeddings, warehouse loads), and
* counters such as rows processed / rows rejected, labelled by pipeline and stage.

Everything is exported over OTLP/HTTP to the OpenTelemetry Collector, which fans out
to Prometheus (metrics) and Jaeger (traces). If ``OTEL_EXPORTER_OTLP_ENDPOINT`` is not
set (unit tests, a laptop without the stack) the OTel API falls back to no-op
providers, so instrumentation never breaks a task.
"""

from __future__ import annotations

import functools
import logging
import os
from collections.abc import Callable, Mapping
from datetime import timedelta
from typing import Any, TypeVar

from opentelemetry import metrics, trace
from opentelemetry.trace import Status, StatusCode

log = logging.getLogger(__name__)

SERVICE_NAME = "airflow-pipelines"
F = TypeVar("F", bound=Callable[..., Any])

_state: dict[str, bool] = {"configured": False, "exporting": False}


def configure_telemetry(service_name: str = SERVICE_NAME) -> bool:
    """Make sure SDK providers exporting over OTLP exist. Returns True when exporting is active.

    Inside an Airflow task process, Airflow (``[traces] otel_on`` / ``[metrics] otel_on``) has
    already installed global SDK providers: we reuse them, so our business spans become children
    of Airflow's task span (one trace per task in Jaeger). Elsewhere (CLI, scripts) we install
    our own providers.
    """
    if _state["configured"]:
        return _state["exporting"]
    _state["configured"] = True

    if not os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT"):
        log.debug("OTEL_EXPORTER_OTLP_ENDPOINT not set: telemetry is a no-op")
        return False

    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider

    resource = Resource.create({"service.name": os.environ.get("OTEL_SERVICE_NAME", service_name)})

    if not isinstance(trace.get_tracer_provider(), TracerProvider):
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
        from opentelemetry.sdk.trace.export import BatchSpanProcessor

        tracer_provider = TracerProvider(resource=resource)
        tracer_provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
        trace.set_tracer_provider(tracer_provider)

    if not isinstance(metrics.get_meter_provider(), MeterProvider):
        from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
        from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader

        reader = PeriodicExportingMetricReader(OTLPMetricExporter(), export_interval_millis=10_000)
        metrics.set_meter_provider(MeterProvider(resource=resource, metric_readers=[reader]))

    _state["exporting"] = True
    return True


def flush_telemetry() -> None:
    """Force-export buffered spans/metrics.

    Airflow runs each task in a short-lived process, so without an explicit flush the
    batch processors could be killed before exporting.
    """
    if not _state["exporting"]:
        return
    for provider in (trace.get_tracer_provider(), metrics.get_meter_provider()):
        force_flush = getattr(provider, "force_flush", None)
        if force_flush is not None:
            force_flush()


def _reset_for_tests() -> None:
    _state.update(configured=False, exporting=False)


def get_tracer() -> trace.Tracer:
    configure_telemetry()
    return trace.get_tracer(SERVICE_NAME)


def get_meter() -> metrics.Meter:
    configure_telemetry()
    return metrics.get_meter(SERVICE_NAME)


def span(name: str, **attributes: Any):
    """Context manager for an ad-hoc span inside a function."""
    return get_tracer().start_as_current_span(name, attributes=attributes)


def traced(span_name: str | None = None, **static_attributes: Any) -> Callable[[F], F]:
    """Decorator that wraps a function in a span and records failures on it."""

    def decorator(func: F) -> F:
        name = span_name or f"{func.__module__}.{func.__qualname__}"

        @functools.wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            with get_tracer().start_as_current_span(name, attributes=static_attributes) as span:
                try:
                    return func(*args, **kwargs)
                except Exception as exc:
                    span.record_exception(exc)
                    span.set_status(Status(StatusCode.ERROR, str(exc)))
                    raise
                finally:
                    flush_telemetry()

        return wrapper  # type: ignore[return-value]

    return decorator


def record_rows(pipeline: str, stage: str, count: int, **attributes: str) -> None:
    """Count records that went through a pipeline stage (exported as ``pipeline_rows_total``)."""
    get_meter().create_counter(
        "pipeline.rows", unit="1", description="Records processed per pipeline stage"
    ).add(count, {"pipeline": pipeline, "stage": stage, **attributes})


def _context_attributes(context: Mapping[str, Any]) -> dict[str, str]:
    ti = context.get("task_instance") or context.get("ti")
    dag = context.get("dag")
    return {
        "dag_id": str(getattr(ti, "dag_id", None) or getattr(dag, "dag_id", "unknown")),
        "task_id": str(getattr(ti, "task_id", "unknown")),
        "run_id": str(context.get("run_id", "unknown")),
        "try_number": str(getattr(ti, "try_number", "unknown")),
    }


def on_task_failure(context: Mapping[str, Any]) -> None:
    """Task ``on_failure_callback``: structured log + failure counter for alerting."""
    attrs = _context_attributes(context)
    log.error(
        "Task failed dag_id=%s task_id=%s run_id=%s try=%s error=%r",
        attrs["dag_id"],
        attrs["task_id"],
        attrs["run_id"],
        attrs["try_number"],
        context.get("exception"),
    )
    get_meter().create_counter("pipeline.task.failures", description="Failed task attempts").add(
        1, {"dag_id": attrs["dag_id"], "task_id": attrs["task_id"]}
    )
    flush_telemetry()


def on_dag_run_finished(context: Mapping[str, Any]) -> None:
    """DAG ``on_success_callback`` / ``on_failure_callback``: count outcomes per DAG."""
    dag_run = context.get("dag_run")
    state = str(getattr(dag_run, "state", "unknown"))
    dag_id = str(
        getattr(dag_run, "dag_id", None) or getattr(context.get("dag"), "dag_id", "unknown")
    )
    log.info("DAG run finished dag_id=%s state=%s", dag_id, state)
    get_meter().create_counter("pipeline.dagrun.finished", description="Finished DAG runs").add(
        1, {"dag_id": dag_id, "state": state}
    )
    flush_telemetry()


def default_args(owner: str, retries: int = 2) -> dict[str, Any]:
    """Production-grade defaults shared by every DAG."""
    return {
        "owner": owner,
        "retries": retries,
        "retry_delay": timedelta(seconds=30),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=10),
        "execution_timeout": timedelta(minutes=30),
        "on_failure_callback": on_task_failure,
    }
