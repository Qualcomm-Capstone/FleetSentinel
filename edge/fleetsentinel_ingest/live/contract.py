import hashlib

CAMERAS = tuple(
    "CAM_" + name for name in ("FRONT", "FRONT_LEFT", "FRONT_RIGHT", "BACK", "BACK_LEFT", "BACK_RIGHT")
)
LIVE_CHANNELS = {"ego_pose", "fleet_status", "vehicle_monitor", "steeranglefeedback", "pose"}


def peer_tag(peer):
    # 상태 보고에 협상용 토큰 원문을 노출하지 않는다.
    return hashlib.sha256(peer.encode()).hexdigest()[:24]


def validate_live_command(command, cameras=CAMERAS):
    if type(command.get("version")) is not int or command["version"] <= 0:
        raise ValueError("invalid live version")
    channels = command.get("channels")
    if not isinstance(channels, list) or len(channels) > len(cameras):
        raise ValueError("invalid live channels")
    seen, peer_ids = set(), set()
    for name, limit in (("uplink_bps", 6_000_000), ("stream_bps", 2_000_000)):
        value = command.get(name, limit)
        if type(value) is not int or not 100_000 <= value <= limit:
            raise ValueError("invalid bitrate budget")
    for channel in channels:
        if not isinstance(channel, dict) or channel.get("camera") not in cameras:
            raise ValueError("unknown live camera")
        peers = channel.get("peers", [])
        if not isinstance(peers, list) or type(channel.get("media", True)) is not bool:
            raise ValueError("invalid publisher targets")
        for peer in peers:
            if (
                not isinstance(peer, str)
                or len(peer) != 48
                or peer in peer_ids
                or any(c not in "0123456789abcdef" for c in peer)
            ):
                raise ValueError("invalid negotiation capability")
            peer_ids.add(peer)
        camera = channel["camera"]
        token = channel.get("publish_token", "")
        if not isinstance(token, str) or len(token) != 48 or any(c not in "0123456789abcdef" for c in token):
            raise ValueError("invalid publish capability")
        if camera in seen:
            raise ValueError("duplicate live camera")
        seen.add(camera)
        stream = channel.get("stream", "")
        prefix = f"live/{command['vehicle_id']}/{camera}/"
        if not isinstance(stream, str):
            raise ValueError("invalid live stream identity")
        suffix = stream.removeprefix(prefix)
        if (
            not stream.startswith(prefix)
            or len(suffix) != 32
            or any(c not in "0123456789abcdef" for c in suffix)
        ):
            raise ValueError("invalid live stream identity")
    return channels
