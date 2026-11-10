"""Shared native-channel adapter for the gRPC and MQTT replay paths."""

def signal_row(sig) -> dict:
    """ChannelSignal → Protobuf VehicleSignal (채널 네이티브).

    **결합형(`SignalRecord`)을 쓰지 않는다.** 그쪽은 ego_pose 시각에 CAN을 최근접 결합한
    파생형이라 19.7Hz로 다운샘플되고, `zoesensors` 943.8Hz의 98.5%가 버려진다
    ([데이터 설계](../../docs/data-design.md) §4.2).

    값은 숫자, 숫자 벡터, 문자열 맵으로 나눈다.

    `vehicle_id`가 없는 것은 의도적이다 — 신원은 전송 봉투(인증서 → Kafka 키)가 정본이고,
    본문에 두 벌을 두면 하류가 어느 쪽을 믿느냐에 따라 구멍이 열린다(SDD S-9).
    """
    num: dict = {}
    vec: dict = {}
    txt: dict = {}
    for k, v in sig.values.items():
        if v is None:
            continue          # 키 부재 = null. lat/lon 변환 실패가 이 경로다
        if isinstance(v, list):
            vec[k] = [float(x) for x in v]
        elif isinstance(v, str):
            txt[k] = v
        else:
            num[k] = float(v)  # 정수도 double로 넓힌다 — 전부 2^53 안이라 무손실
    return {
        "scene_id": sig.scene_id,
        "channel": sig.channel,
        "sensor_time": sig.sensor_time,
        # 원천에 온보드 기록 시각이 따로 없다. 재생기에는 buffering이 없으므로 같은 값을 쓴다.
        "log_time": sig.sensor_time,
        "values_num": num,
        "values_vec": vec,
        "values_str": txt,
    }

