"""Shared OpenTelemetry instrumentation for FastAPI services."""

import atexit
import logging
import os

from fastapi import FastAPI
from opentelemetry import trace

try:
    from opentelemetry.exporter.otlp.proto.grpc.log_exporter import OTLPLogExporter
except ImportError:  # OpenTelemetry 1.39 exposes the exporter under a private module.
    from opentelemetry.exporter.otlp.proto.grpc._log_exporter import OTLPLogExporter
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.logging import LoggingInstrumentor

try:
    from opentelemetry.logs import set_logger_provider
    from opentelemetry.sdk.logs import LoggerProvider
    from opentelemetry.sdk.logs.export import BatchLogRecordProcessor
except ImportError:  # OpenTelemetry 1.39 uses the pre-stable log module paths.
    from opentelemetry._logs import set_logger_provider
    from opentelemetry.sdk._logs import LoggerProvider
    from opentelemetry.sdk._logs.export import BatchLogRecordProcessor
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor


def configure_telemetry(
    app: FastAPI,
    service_name: str,
    instrument_requests: bool = False,
) -> None:
    """Export this service's FastAPI traces and Python logs over OTLP when configured."""
    endpoint = os.getenv('OTEL_EXPORTER_OTLP_ENDPOINT')
    if not endpoint:
        return

    insecure = os.getenv('OTEL_EXPORTER_OTLP_INSECURE', 'true').lower() == 'true'
    resource = Resource.create({'service.name': service_name})

    current_provider = trace.get_tracer_provider()
    if isinstance(current_provider, TracerProvider):
        tracer_provider = current_provider
    else:
        tracer_provider = TracerProvider(resource=resource)
        trace.set_tracer_provider(tracer_provider)
    tracer_provider.add_span_processor(
        BatchSpanProcessor(OTLPSpanExporter(endpoint=endpoint, insecure=insecure))
    )

    logger_provider = LoggerProvider(resource=resource)
    logger_provider.add_log_record_processor(
        BatchLogRecordProcessor(OTLPLogExporter(endpoint=endpoint, insecure=insecure))
    )
    set_logger_provider(logger_provider)

    root_logger = logging.getLogger()
    root_logger.setLevel(min(root_logger.level, logging.INFO))
    LoggingInstrumentor().instrument(
        tracer_provider=tracer_provider,
        inject_trace_context=True,
        log_code_attributes=True,
        log_handler_level=logging.INFO,
    )

    FastAPIInstrumentor.instrument_app(
        app,
        tracer_provider=tracer_provider,
        excluded_urls=os.getenv('OTEL_PYTHON_FASTAPI_EXCLUDED_URLS', '/health'),
    )
    if instrument_requests:
        from opentelemetry.instrumentation.requests import RequestsInstrumentor

        RequestsInstrumentor().instrument(tracer_provider=tracer_provider)

    # Flush batched records and spans when Uvicorn exits or reloads this worker.
    atexit.register(logger_provider.shutdown)
    atexit.register(tracer_provider.shutdown)
