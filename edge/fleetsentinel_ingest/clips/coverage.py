CAMERA_MAX_GAP_US = 250_000


def scan_camera_ranges(stream, limit):
    from mcap.records import Channel, Message
    from mcap.stream_reader import StreamReader

    channels, ranges = {}, {}
    records = iter(StreamReader(stream, record_size_limit=256 * 1024**2).records)
    while stream.tell() < limit:
        try:
            record = next(records)
        except StopIteration:
            break
        if stream.tell() > limit:
            raise ValueError("camera index prefix ends inside a record")
        if isinstance(record, Channel):
            channels[record.id] = record.topic
        elif isinstance(record, Message):
            topic = channels[record.channel_id]
            if topic.startswith("/camera/"):
                add_camera_sample(ranges.setdefault(topic, []), record.log_time // 1000)
    return ranges


def add_camera_sample(ranges, timestamp):
    # 구간의 끝은 포함하지 않는다. 마지막 프레임의 실제 시각은 종료 시각보다 1µs 앞선다.
    if ranges and timestamp - (ranges[-1][1] - 1) <= CAMERA_MAX_GAP_US:
        ranges[-1][1] = timestamp + 1
    else:
        ranges.append([timestamp, timestamp + 1])


def video_ranges(snapshots, camera, start, end):
    """같은 장면의 연속된 파일에서만 짧은 프레임 간격을 잇는다. 중간 파일이 유실된 구간은 비워 둔다."""
    result, previous = [], None
    for snapshot in snapshots:
        intervals = snapshot.get("camera_ranges", {}).get("/camera/" + camera, [])
        for index, (lo, hi) in enumerate(intervals):
            if (
                index == 0
                and previous is not None
                and result
                and snapshot.get("previous_file_id") is not None
                and snapshot.get("previous_file_id") == previous.get("file_id")
                and snapshot.get("scene_id") == previous.get("scene_id")
                and previous.get("camera_ranges", {}).get("/camera/" + camera)
                and 0 <= lo - (result[-1][1] - 1) <= CAMERA_MAX_GAP_US
            ):
                result[-1][1] = hi
            else:
                result.append([lo, hi])
        previous = snapshot
    return [[max(start, lo), min(end, hi)] for lo, hi in result if lo < end and hi > start]


def merge_coverage(ranges, start, end):
    coverage = []
    for lo, hi in sorted(ranges):
        if coverage and lo <= coverage[-1][1]:
            coverage[-1][1] = max(coverage[-1][1], hi)
        else:
            coverage.append([lo, hi])

    missing, cursor = [], start
    for lo, hi in coverage:
        if lo > cursor:
            missing.append([cursor, lo])
        cursor = max(cursor, hi)
    if cursor < end:
        missing.append([cursor, end])
    return coverage, missing
