import os
import logging
from opentelemetry._logs import LoggerProvider, set_logger_provider
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import (
    OTLPSpanExporter,
)
from opentelemetry.instrumentation.celery import CeleryInstrumentor
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

from opentelemetry.exporter.otlp.proto.grpc._log_exporter import OTLPLogExporter
from opentelemetry.sdk._logs import LoggerProvider, LoggingHandler
from opentelemetry.sdk._logs.export import BatchLogRecordProcessor


def setup_opentelemetry(app=None, service_name="fastapi-service"):
    # Указываем адрес нашего OTel Collector из docker-compose
    otlp_endpoint = os.getenv(
        "OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-collector:4317"
    )

    resource = Resource.create(attributes={"service.name": service_name})

    # Трейсы
    provider = TracerProvider(resource=resource)
    processor = BatchSpanProcessor(
        OTLPSpanExporter(endpoint=otlp_endpoint, insecure=True)
    )
    provider.add_span_processor(processor)
    trace.set_tracer_provider(provider)

    # Логи
    logger_provider = LoggerProvider(resource=resource)
    set_logger_provider(logger_provider)
    log_exporter = OTLPLogExporter(endpoint=otlp_endpoint, insecure=True)
    logger_provider.add_log_record_processor(BatchLogRecordProcessor(log_exporter))

    # ПОДКЛЮЧЕНИЕ ЛОГОВ PYTHON К OPENTELEMETRY
    handler = LoggingHandler(level=logging.INFO, logger_provider=logger_provider)
    
    root_logger = logging.getLogger()
    root_logger.addHandler(handler)
    root_logger.setLevel(logging.INFO)

    # Перехват логов веб-сервера Uvicorn
    for logger_name in ("uvicorn", "uvicorn.access", "uvicorn.error"):
        uv_logger = logging.getLogger(logger_name)
        uv_logger.addHandler(handler)
        uv_logger.setLevel(logging.INFO)

    # Автоматическая инструментация FastAPI
    if app:
        FastAPIInstrumentor.instrument_app(app)

    # Автоматическая инструментация Celery
    try:
        CeleryInstrumentor().instrument()
    except Exception:
        pass