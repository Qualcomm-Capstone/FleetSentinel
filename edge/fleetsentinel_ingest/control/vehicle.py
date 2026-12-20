"""Vehicle-side command handlers. The collector owns the receipt transaction."""

from dataclasses import asdict
import json

from ..mqtt_contract import identity


def validate_clip_command(command):
    if command["type"] == "clip_status":
        identity(command["request_id"])
        return
    start, end = command["start_us"], command["end_us"]
    if (
        type(start) is not int
        or type(end) is not int
        or not 0 <= start < end < 2**63
        or end - start > 60_000_000
    ):
        raise ValueError("clip window must be positive and at most 60 seconds")


def execute(collector, command, now):
    match command["type"]:
        case "live_sync":
            return _live(collector, command)
        case "raw_export_request" | "raw_export_status" | "raw_export_retry":
            return {"export": _export(collector, command, now)}
        case "clip_request" | "clip_status":
            return _clip(collector, command, now)
        case "history_request":
            start, end = command["start_ms"], command["end_ms"]
            if (
                type(start) is not int
                or type(end) is not int
                or not now - collector.store.retention_ms <= start <= end <= now
            ):
                raise ValueError("history window outside retention")
            return {"records": collector.store.defer_history(start, end)}
        case "diagnostic":
            return collector.diagnostics()
        case _:
            raise ValueError("unsupported command type")


def _live(collector, command):
    from ..live.contract import validate_live_command

    if collector.live_edge is None:
        raise ValueError("live media is disabled")
    validate_live_command(command)
    previous = json.loads(collector.store.get_meta("live_desired") or "{}")
    if command["version"] <= previous.get("version", 0):
        raise ValueError("stale live version")
    status = collector.live_edge.status()
    collector.store.set_meta("live_desired", json.dumps(command, sort_keys=True))
    return {"live": status}


def _clip(collector, command, now):
    raw = collector.raw_store
    if raw is None:
        raise ValueError("raw clip collection is disabled")
    validate_clip_command(command)
    if command["type"] == "clip_request":
        clip = raw.request_clip(
            command["command_id"], command["start_us"], command["end_us"], now_us=now * 1000
        )
    else:
        clip = raw.request_status(command["request_id"])
        if clip is None:
            raise ValueError("unknown raw clip request")
    result = {"clip": clip}
    uploader = collector.clip_uploader
    if uploader is not None:
        result["clip_upload_states"] = uploader.diagnostics()
        clip["uploads"] = {key: uploader.status_for_file(key) for key in clip.get("file_ids", [])}
    return result


def _export(collector, command, now):
    exports = collector.raw_exports
    if exports is None:
        raise ValueError("raw export is disabled")
    if command["type"] == "raw_export_request":
        from ..clips.exports import validate_export

        # The snapshot query binds both timestamps before RawExports sees the request.
        validate_export(command)
        return exports.request(command, context=_snapshot(collector, command, now))
    request_id = identity(command["request_id"])
    action = exports.retry if command["type"] == "raw_export_retry" else exports.status
    result = action(request_id)
    if result is None:
        raise ValueError("unknown export request")
    return result


def _snapshot(collector, command, now):
    store = collector.store
    episodes = store.db.execute(
        "SELECT event_us, request_id FROM raw_anomaly_episodes WHERE event_us>=? AND event_us<? ORDER BY event_us",
        (command["start_us"], command["end_us"]),
    )
    return {
        "snapshot_time_us": now * 1000,
        "snapshot_scope": "request_time",
        "collection_policy": asdict(collector.policy),
        "replay": json.loads(store.get_meta("scene_replay") or "{}"),
        "raw_diagnostics": collector.raw_store.diagnostics(),
        "incident_episodes": [dict(event_us=stamp, request_id=request) for stamp, request in episodes],
        "model_version": None,
        "unavailable": [
            "onboard_model_output",
            "model_version",
            "actuator_decisions",
            "diagnostics_at_capture_time",
        ],
    }
