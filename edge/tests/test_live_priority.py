import threading

from fleetsentinel_ingest.clip_upload import ObjectTransport, UploadYielded
from edge.tests.test_clip_upload import setup, uploader


def test_live_preemption_keeps_request_pinned_and_retries_same_part(setup):
    store, raw, transport, clock = setup
    transport.live_priority = threading.Event()
    worker = uploader(setup)
    worker.step()
    transport.fail = UploadYielded()
    worker.step()
    state = worker.status_for_file("stable-file")
    assert state["state"] == "QUEUED" and state["attempts"] == 0
    assert not raw.receipts
    transport.live_priority.set()
    assert not worker.step()
    transport.live_priority.clear()
    transport.fail = None
    worker.step()
    assert len(transport.creates) == 1
    assert len(transport.puts) == 2
    assert transport.puts[0] == transport.puts[1]
    assert not raw.receipts  # PUT alone still does not release the source.


def test_starting_live_interrupts_blocking_socket_only_once():
    class Sock:
        shutdowns = 0
        def shutdown(self, mode):
            self.shutdowns += 1
    class Connection:
        sock = Sock()
        closed = 0
        def close(self):
            self.closed += 1
    transport = ObjectTransport()
    connection = Connection()
    transport._active = connection
    transport.set_live_priority(True)
    transport.set_live_priority(True)
    assert connection.sock.shutdowns == connection.closed == 1
    transport.set_live_priority(False)
    assert not transport.live_priority.is_set()
