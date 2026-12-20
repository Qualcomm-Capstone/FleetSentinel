"""Optional observability for the MQTT bridge. Never export payloads or vehicle IDs."""
from time import monotonic

from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk.trace.sampling import TraceIdRatioBased
from opentelemetry.trace import SpanKind, Status, StatusCode
from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, start_http_server


class ObservedWriter:
    def __init__(self, writer, connection, port):
        self.writer = writer
        registry = CollectorRegistry()
        Gauge("fleet_bridge_connected", "MQTT bridge connected", registry=registry).set_function(
            lambda: int(connection.online))
        self.attempts = Counter("fleet_bridge_records", "MQTT records submitted", registry=registry)
        self.errors = Counter("fleet_bridge_errors", "Failed sends", registry=registry)
        self.duration = Histogram("fleet_bridge_delivery_seconds", "Kafka delivery callback latency",
                                  registry=registry)
        self.provider = TracerProvider(resource=Resource.create({"service.name": "mqtt-bridge"}),
                                       sampler=TraceIdRatioBased(0.1))
        self.provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(timeout=3)))
        self.tracer = self.provider.get_tracer("fleet.ingestion")
        self.server, _ = start_http_server(port, registry=registry)

    def send(self, topic, key, payload, headers, completed):
        self.attempts.inc()
        start = monotonic()
        span = self.tracer.start_span("publish " + topic, kind=SpanKind.PRODUCER,
                                     attributes={"messaging.system": "kafka", "messaging.destination.name": topic})

        def delivered(error):
            if error is not None:
                self.errors.inc()
                span.set_status(Status(StatusCode.ERROR))
            else:
                self.duration.observe(monotonic() - start)
            span.end()
            completed(error)

        try:
            self.writer.send(topic, key, payload, headers, delivered)
        except Exception as exc:
            delivered(exc)

    def poll(self):
        self.writer.poll()

    def close(self):
        self.writer.close()
        self.server.shutdown()
        self.provider.shutdown()
