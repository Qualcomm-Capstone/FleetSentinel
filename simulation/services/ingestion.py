"""Launch an isolated Spring ingestion process for the simulator and integration tests."""
from .messaging import ROOT, free_port
from .processes import spring_service


def ingestion(broker, bootstrap, work):
    jar = ROOT / "backend/service-telemetry-ingestion/build/libs/service-telemetry-ingestion-0.1.0.jar"
    if not jar.is_file():
        raise RuntimeError("Build the Spring application with make ingestion-build")
    args = [
        f"--ingestion.pki={broker[1]}",
        f"--ingestion.mqtt-uri=ssl://localhost:{broker[0]}",
        f"--spring.kafka.bootstrap-servers={bootstrap}",
        "--ingestion.topic=telemetry.records",
    ]
    return spring_service(jar, free_port(), args, log=work / "ingestion.log", ready="/ready",
                          start_timeout=60, stop_timeout=10)
