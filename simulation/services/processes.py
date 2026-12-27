"""Subprocess lifecycle for isolated simulator services."""
from contextlib import contextmanager
import subprocess
import time
import urllib.request

from .messaging import ROOT


def stop_process(process, timeout):
    process.terminate()
    try:
        process.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5)


@contextmanager
def spring_service(jar, port, args, *, log, ready, start_timeout, stop_timeout, jvm=(), env=None):
    url = f"http://127.0.0.1:{port}"
    command = ["java", *jvm, "-jar", str(jar), "--server.address=127.0.0.1", f"--server.port={port}", *args]
    with log.open("w") as output:
        process = subprocess.Popen(command, cwd=ROOT, stdout=output, stderr=subprocess.STDOUT, env=env)
        try:
            deadline = time.monotonic() + start_timeout
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    raise RuntimeError(f"{jar.name} failed to start. See {log}")
                try:
                    with urllib.request.urlopen(url + ready, timeout=1):
                        break
                except OSError:
                    time.sleep(.25)
            else:
                raise TimeoutError(f"{jar.name} startup timed out. See {log}")
            yield url
        finally:
            stop_process(process, stop_timeout)
