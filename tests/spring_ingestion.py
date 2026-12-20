"""Launch an isolated Spring ingestion process for the simulator and integration tests."""
from contextlib import contextmanager
from pathlib import Path
import socket
import subprocess
import time
import urllib.request


@contextmanager
def ingestion(broker, bootstrap, work):
    jar = Path(__file__).resolve().parents[1] / "backend/service-telemetry-ingestion/build/libs/service-telemetry-ingestion-0.1.0.jar"
    if not jar.is_file():
        raise RuntimeError("Build the Spring application with make ingestion-build")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    with (work / "ingestion.log").open("w") as output:
        process = subprocess.Popen(["java", "-jar", str(jar), "--server.address=127.0.0.1",
            f"--server.port={port}", f"--ingestion.pki={broker[1]}",
            f"--ingestion.mqtt-uri=ssl://localhost:{broker[0]}", f"--spring.kafka.bootstrap-servers={bootstrap}",
            "--ingestion.topic=telemetry.records"], stdout=output, stderr=subprocess.STDOUT)
        try:
            url = f"http://127.0.0.1:{port}"
            for _ in range(240):
                if process.poll() is not None:
                    raise RuntimeError((work / "ingestion.log").read_text()[-3500:])
                try:
                    with urllib.request.urlopen(url + "/ready", timeout=1):
                        break
                except OSError:
                    time.sleep(.25)
            else:
                raise TimeoutError((work / "ingestion.log").read_text()[-1800:])
            yield url
        finally:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
