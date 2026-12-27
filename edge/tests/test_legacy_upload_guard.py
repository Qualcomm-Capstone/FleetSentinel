import struct
import zlib

import pytest

from fleetsentinel_ingest.clips.upload_guard import require_drained_legacy_uploads
from fleetsentinel_ingest.clips.wal_format import COMMIT_FILE, HEADER, KIND_SEGMENT_REF, SEGMENT_SUFFIX


def test_given_missing_wal_when_cutover_checked_then_no_directory_created(tmp_path):
    root = tmp_path / "missing"
    require_drained_legacy_uploads(root)
    assert not root.exists()


@pytest.mark.parametrize("acknowledged", [False, True])
def test_given_legacy_reference_when_cutover_checked_then_require_ack(tmp_path, acknowledged):
    seq = 7
    payload = b"segment-reference"
    crc = zlib.crc32(struct.pack("<QB", seq, KIND_SEGMENT_REF) + payload)
    record = HEADER.pack(len(payload), crc, seq, KIND_SEGMENT_REF) + payload
    (tmp_path / f"{seq:020d}{SEGMENT_SUFFIX}").write_bytes(record)
    if acknowledged:
        (tmp_path / COMMIT_FILE).write_bytes(struct.pack("<Q", seq))
    before = {p.name: p.read_bytes() for p in tmp_path.iterdir() if p.is_file()}
    if acknowledged:
        require_drained_legacy_uploads(tmp_path)
    else:
        with pytest.raises(RuntimeError, match="unacknowledged"):
            require_drained_legacy_uploads(tmp_path)
    assert before == {p.name: p.read_bytes() for p in tmp_path.iterdir() if p.is_file()}


@pytest.mark.parametrize("filename,data,reason", [
    ("uploads/job.json", b"{}", "intents"),
    ("uploads/job.json.tmp", b"partial", "intents"),
    ("COMMIT", b"broken", "commit pointer"),
    ("00000000000000000000.seg", b"partial", "truncated"),
])
def test_given_pending_or_corrupt_state_when_cutover_checked_then_preserve_and_block(
    tmp_path, filename, data, reason
):
    path = tmp_path / filename
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    with pytest.raises(RuntimeError, match=reason):
        require_drained_legacy_uploads(tmp_path)
    assert path.read_bytes() == data
