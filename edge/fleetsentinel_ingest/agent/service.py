"""POSIX host for a single agent. Embedded simulators supply their own clock."""

from contextlib import contextmanager, closing
from pathlib import Path
import json
import logging
import os
import signal
import sqlite3
import tempfile
import time

from ..receivers.jsonl import JsonLines
from .application import EdgeAgent

DRAIN_SECONDS = 5
STALE_SECONDS = 10


@contextmanager
def stop_signals():
    stopping = False

    def request_stop(*_):
        nonlocal stopping
        stopping = True

    previous = {sig: signal.signal(sig, request_stop) for sig in (signal.SIGINT, signal.SIGTERM)}
    try:
        yield lambda: stopping
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


class StatusReporter:
    """Reporting is best effort, even when the state volume fills up."""

    def __init__(self, path):
        self.path = path
        self.next_report = 0
        self.failed = False

    def report(self, agent, receiver, state="running"):
        now = time.monotonic()
        if state == "running" and now < self.next_report:
            return
        self.next_report = now + 2
        try:
            self._replace(self._snapshot(agent, receiver, state))
        except (OSError, sqlite3.Error) as exc:
            if not self.failed:
                logging.warning("Cannot publish agent status: %s", exc)
            self.failed = True
        else:
            self.failed = False

    @staticmethod
    def _snapshot(agent, receiver, state):
        runtime = agent.runtime
        return dict(
            vehicle=agent.config.vehicle,
            pid=os.getpid(),
            updated=time.time(),
            state=state,
            mqtt_online=state == "running" and agent.connection.online,
            blocked=runtime.blocked,
            unadmitted=runtime.unadmitted,
            rejected=receiver.rejected,
            # A worker whose shutdown timed out may still hold the store lock.
            pending_ack=None if state == "failed" else agent.store.pending(),
            scheduled=None if state == "failed" else agent.store.scheduled(),
            policy_version=agent.collector.policy.version,
        )

    def _replace(self, status):
        out = tempfile.NamedTemporaryFile(dir=self.path.parent, mode="w", delete=False)
        try:
            with out:
                json.dump(status, out)
            os.replace(out.name, self.path)
        finally:
            Path(out.name).unlink(missing_ok=True)


def read_status(path):
    status = json.loads(path.read_text())
    if status["state"] == "running" and time.time() - status["updated"] > STALE_SECONDS:
        status["state"] = "stale"
    return status


def serve(settings, *, exit_on_eof=True):
    reporter = StatusReporter(settings.status_path)
    with stop_signals() as stopping, JsonLines.open(settings.fifo) as receiver:
        with EdgeAgent.open(settings.config) as agent:
            try:
                with closing(agent):
                    _process(agent, receiver, reporter, stopping, exit_on_eof)
            except BaseException:
                reporter.report(agent, receiver, "failed")
                raise
            reporter.report(agent, receiver, "stopped")
            return 0


def _process(agent, receiver, reporter, stopping, exit_on_eof):
    runtime = agent.runtime
    deadline = None
    while True:
        if deadline is None and stopping():
            deadline = time.monotonic() + DRAIN_SECONDS
        receiver.poll(runtime.samples, reading=deadline is None)
        agent.tick()
        reporter.report(agent, receiver)
        if deadline is None and exit_on_eof and receiver.eof and not agent.replay:
            deadline = time.monotonic() + DRAIN_SECONDS
        if deadline is not None:
            if not receiver.buffer and not runtime.unadmitted:
                return
            if time.monotonic() >= deadline:
                raise TimeoutError("shutdown timed out with uncommitted input")
        if runtime.blocked or not receiver.has_complete_line:
            time.sleep(0.05)
