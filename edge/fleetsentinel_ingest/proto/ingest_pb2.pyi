from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class RecordKind(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    RECORD_KIND_UNSPECIFIED: _ClassVar[RecordKind]
    RECORD_KIND_SIGNAL: _ClassVar[RecordKind]
    RECORD_KIND_SEGMENT_REF: _ClassVar[RecordKind]
    RECORD_KIND_PERCEPTION: _ClassVar[RecordKind]
RECORD_KIND_UNSPECIFIED: RecordKind
RECORD_KIND_SIGNAL: RecordKind
RECORD_KIND_SEGMENT_REF: RecordKind
RECORD_KIND_PERCEPTION: RecordKind

class IngestRecord(_message.Message):
    __slots__ = ("seq", "kind", "signal", "perception", "segment_ref")
    SEQ_FIELD_NUMBER: _ClassVar[int]
    KIND_FIELD_NUMBER: _ClassVar[int]
    SIGNAL_FIELD_NUMBER: _ClassVar[int]
    PERCEPTION_FIELD_NUMBER: _ClassVar[int]
    SEGMENT_REF_FIELD_NUMBER: _ClassVar[int]
    seq: int
    kind: RecordKind
    signal: VehicleSignal
    perception: PerceptionObject
    segment_ref: SegmentRef
    def __init__(self, seq: _Optional[int] = ..., kind: _Optional[_Union[RecordKind, str]] = ..., signal: _Optional[_Union[VehicleSignal, _Mapping]] = ..., perception: _Optional[_Union[PerceptionObject, _Mapping]] = ..., segment_ref: _Optional[_Union[SegmentRef, _Mapping]] = ...) -> None: ...

class VehicleSignal(_message.Message):
    __slots__ = ("scene_id", "channel", "sensor_time", "log_time", "values_num", "values_vec", "values_str")
    class ValuesNumEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: float
        def __init__(self, key: _Optional[str] = ..., value: _Optional[float] = ...) -> None: ...
    class ValuesVecEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: DoubleVector
        def __init__(self, key: _Optional[str] = ..., value: _Optional[_Union[DoubleVector, _Mapping]] = ...) -> None: ...
    class ValuesStrEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    SCENE_ID_FIELD_NUMBER: _ClassVar[int]
    CHANNEL_FIELD_NUMBER: _ClassVar[int]
    SENSOR_TIME_FIELD_NUMBER: _ClassVar[int]
    LOG_TIME_FIELD_NUMBER: _ClassVar[int]
    VALUES_NUM_FIELD_NUMBER: _ClassVar[int]
    VALUES_VEC_FIELD_NUMBER: _ClassVar[int]
    VALUES_STR_FIELD_NUMBER: _ClassVar[int]
    scene_id: str
    channel: str
    sensor_time: int
    log_time: int
    values_num: _containers.ScalarMap[str, float]
    values_vec: _containers.MessageMap[str, DoubleVector]
    values_str: _containers.ScalarMap[str, str]
    def __init__(self, scene_id: _Optional[str] = ..., channel: _Optional[str] = ..., sensor_time: _Optional[int] = ..., log_time: _Optional[int] = ..., values_num: _Optional[_Mapping[str, float]] = ..., values_vec: _Optional[_Mapping[str, DoubleVector]] = ..., values_str: _Optional[_Mapping[str, str]] = ...) -> None: ...

class DoubleVector(_message.Message):
    __slots__ = ("values",)
    VALUES_FIELD_NUMBER: _ClassVar[int]
    values: _containers.RepeatedScalarFieldContainer[float]
    def __init__(self, values: _Optional[_Iterable[float]] = ...) -> None: ...

class PerceptionObject(_message.Message):
    __slots__ = ("scene_id", "sample_id", "sensor_time", "track_id", "category", "attribute", "center_x", "center_y", "center_z", "size_w", "size_l", "size_h", "rot_w", "rot_x", "rot_y", "rot_z", "visibility", "num_lidar_pts", "num_radar_pts")
    SCENE_ID_FIELD_NUMBER: _ClassVar[int]
    SAMPLE_ID_FIELD_NUMBER: _ClassVar[int]
    SENSOR_TIME_FIELD_NUMBER: _ClassVar[int]
    TRACK_ID_FIELD_NUMBER: _ClassVar[int]
    CATEGORY_FIELD_NUMBER: _ClassVar[int]
    ATTRIBUTE_FIELD_NUMBER: _ClassVar[int]
    CENTER_X_FIELD_NUMBER: _ClassVar[int]
    CENTER_Y_FIELD_NUMBER: _ClassVar[int]
    CENTER_Z_FIELD_NUMBER: _ClassVar[int]
    SIZE_W_FIELD_NUMBER: _ClassVar[int]
    SIZE_L_FIELD_NUMBER: _ClassVar[int]
    SIZE_H_FIELD_NUMBER: _ClassVar[int]
    ROT_W_FIELD_NUMBER: _ClassVar[int]
    ROT_X_FIELD_NUMBER: _ClassVar[int]
    ROT_Y_FIELD_NUMBER: _ClassVar[int]
    ROT_Z_FIELD_NUMBER: _ClassVar[int]
    VISIBILITY_FIELD_NUMBER: _ClassVar[int]
    NUM_LIDAR_PTS_FIELD_NUMBER: _ClassVar[int]
    NUM_RADAR_PTS_FIELD_NUMBER: _ClassVar[int]
    scene_id: str
    sample_id: str
    sensor_time: int
    track_id: str
    category: str
    attribute: str
    center_x: float
    center_y: float
    center_z: float
    size_w: float
    size_l: float
    size_h: float
    rot_w: float
    rot_x: float
    rot_y: float
    rot_z: float
    visibility: str
    num_lidar_pts: int
    num_radar_pts: int
    def __init__(self, scene_id: _Optional[str] = ..., sample_id: _Optional[str] = ..., sensor_time: _Optional[int] = ..., track_id: _Optional[str] = ..., category: _Optional[str] = ..., attribute: _Optional[str] = ..., center_x: _Optional[float] = ..., center_y: _Optional[float] = ..., center_z: _Optional[float] = ..., size_w: _Optional[float] = ..., size_l: _Optional[float] = ..., size_h: _Optional[float] = ..., rot_w: _Optional[float] = ..., rot_x: _Optional[float] = ..., rot_y: _Optional[float] = ..., rot_z: _Optional[float] = ..., visibility: _Optional[str] = ..., num_lidar_pts: _Optional[int] = ..., num_radar_pts: _Optional[int] = ...) -> None: ...

class MqttTelemetryBatch(_message.Message):
    __slots__ = ("vehicle_id", "boot_id", "stream", "records")
    VEHICLE_ID_FIELD_NUMBER: _ClassVar[int]
    BOOT_ID_FIELD_NUMBER: _ClassVar[int]
    STREAM_FIELD_NUMBER: _ClassVar[int]
    RECORDS_FIELD_NUMBER: _ClassVar[int]
    vehicle_id: str
    boot_id: str
    stream: str
    records: _containers.RepeatedCompositeFieldContainer[MqttTelemetryRecord]
    def __init__(self, vehicle_id: _Optional[str] = ..., boot_id: _Optional[str] = ..., stream: _Optional[str] = ..., records: _Optional[_Iterable[_Union[MqttTelemetryRecord, _Mapping]]] = ...) -> None: ...

class MqttTelemetryRecord(_message.Message):
    __slots__ = ("seq", "report_interval_ms", "signal", "perception")
    SEQ_FIELD_NUMBER: _ClassVar[int]
    REPORT_INTERVAL_MS_FIELD_NUMBER: _ClassVar[int]
    SIGNAL_FIELD_NUMBER: _ClassVar[int]
    PERCEPTION_FIELD_NUMBER: _ClassVar[int]
    seq: int
    report_interval_ms: int
    signal: VehicleSignal
    perception: PerceptionObject
    def __init__(self, seq: _Optional[int] = ..., report_interval_ms: _Optional[int] = ..., signal: _Optional[_Union[VehicleSignal, _Mapping]] = ..., perception: _Optional[_Union[PerceptionObject, _Mapping]] = ...) -> None: ...

class SegmentRef(_message.Message):
    __slots__ = ("segment_id", "scene_id", "blob_uri", "t_start", "t_end", "sensor_channels", "size_bytes", "checksum", "sample_count", "state", "drop_reason", "calibration")
    class State(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        STATE_UNSPECIFIED: _ClassVar[SegmentRef.State]
        UPLOADED: _ClassVar[SegmentRef.State]
        DROPPED: _ClassVar[SegmentRef.State]
    STATE_UNSPECIFIED: SegmentRef.State
    UPLOADED: SegmentRef.State
    DROPPED: SegmentRef.State
    class CalibrationEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    SEGMENT_ID_FIELD_NUMBER: _ClassVar[int]
    SCENE_ID_FIELD_NUMBER: _ClassVar[int]
    BLOB_URI_FIELD_NUMBER: _ClassVar[int]
    T_START_FIELD_NUMBER: _ClassVar[int]
    T_END_FIELD_NUMBER: _ClassVar[int]
    SENSOR_CHANNELS_FIELD_NUMBER: _ClassVar[int]
    SIZE_BYTES_FIELD_NUMBER: _ClassVar[int]
    CHECKSUM_FIELD_NUMBER: _ClassVar[int]
    SAMPLE_COUNT_FIELD_NUMBER: _ClassVar[int]
    STATE_FIELD_NUMBER: _ClassVar[int]
    DROP_REASON_FIELD_NUMBER: _ClassVar[int]
    CALIBRATION_FIELD_NUMBER: _ClassVar[int]
    segment_id: str
    scene_id: str
    blob_uri: str
    t_start: int
    t_end: int
    sensor_channels: _containers.RepeatedScalarFieldContainer[str]
    size_bytes: int
    checksum: str
    sample_count: int
    state: SegmentRef.State
    drop_reason: str
    calibration: _containers.ScalarMap[str, str]
    def __init__(self, segment_id: _Optional[str] = ..., scene_id: _Optional[str] = ..., blob_uri: _Optional[str] = ..., t_start: _Optional[int] = ..., t_end: _Optional[int] = ..., sensor_channels: _Optional[_Iterable[str]] = ..., size_bytes: _Optional[int] = ..., checksum: _Optional[str] = ..., sample_count: _Optional[int] = ..., state: _Optional[_Union[SegmentRef.State, str]] = ..., drop_reason: _Optional[str] = ..., calibration: _Optional[_Mapping[str, str]] = ...) -> None: ...

class DlqEnvelope(_message.Message):
    __slots__ = ("original_payload", "error_class", "error_detail", "source_subscription", "pipeline_step", "processing_time", "attempt", "format_version", "source_partition", "source_offset", "source_key", "source_headers", "vehicle_id", "boot_id", "source_boot_id", "seq", "kind", "stream_id", "report_interval_ms")
    class ErrorClass(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        ERROR_CLASS_UNSPECIFIED: _ClassVar[DlqEnvelope.ErrorClass]
        PARSE_FAILURE: _ClassVar[DlqEnvelope.ErrorClass]
        SCHEMA_VALIDATION_FAILURE: _ClassVar[DlqEnvelope.ErrorClass]
        BUSINESS_RULE_FAILURE: _ClassVar[DlqEnvelope.ErrorClass]
        SINK_WRITE_FAILURE: _ClassVar[DlqEnvelope.ErrorClass]
    ERROR_CLASS_UNSPECIFIED: DlqEnvelope.ErrorClass
    PARSE_FAILURE: DlqEnvelope.ErrorClass
    SCHEMA_VALIDATION_FAILURE: DlqEnvelope.ErrorClass
    BUSINESS_RULE_FAILURE: DlqEnvelope.ErrorClass
    SINK_WRITE_FAILURE: DlqEnvelope.ErrorClass
    class KafkaHeader(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: bytes
        def __init__(self, key: _Optional[str] = ..., value: _Optional[bytes] = ...) -> None: ...
    ORIGINAL_PAYLOAD_FIELD_NUMBER: _ClassVar[int]
    ERROR_CLASS_FIELD_NUMBER: _ClassVar[int]
    ERROR_DETAIL_FIELD_NUMBER: _ClassVar[int]
    SOURCE_SUBSCRIPTION_FIELD_NUMBER: _ClassVar[int]
    PIPELINE_STEP_FIELD_NUMBER: _ClassVar[int]
    PROCESSING_TIME_FIELD_NUMBER: _ClassVar[int]
    ATTEMPT_FIELD_NUMBER: _ClassVar[int]
    FORMAT_VERSION_FIELD_NUMBER: _ClassVar[int]
    SOURCE_PARTITION_FIELD_NUMBER: _ClassVar[int]
    SOURCE_OFFSET_FIELD_NUMBER: _ClassVar[int]
    SOURCE_KEY_FIELD_NUMBER: _ClassVar[int]
    SOURCE_HEADERS_FIELD_NUMBER: _ClassVar[int]
    VEHICLE_ID_FIELD_NUMBER: _ClassVar[int]
    BOOT_ID_FIELD_NUMBER: _ClassVar[int]
    SOURCE_BOOT_ID_FIELD_NUMBER: _ClassVar[int]
    SEQ_FIELD_NUMBER: _ClassVar[int]
    KIND_FIELD_NUMBER: _ClassVar[int]
    STREAM_ID_FIELD_NUMBER: _ClassVar[int]
    REPORT_INTERVAL_MS_FIELD_NUMBER: _ClassVar[int]
    original_payload: bytes
    error_class: DlqEnvelope.ErrorClass
    error_detail: str
    source_subscription: str
    pipeline_step: str
    processing_time: int
    attempt: int
    format_version: int
    source_partition: int
    source_offset: int
    source_key: bytes
    source_headers: _containers.RepeatedCompositeFieldContainer[DlqEnvelope.KafkaHeader]
    vehicle_id: str
    boot_id: str
    source_boot_id: str
    seq: int
    kind: str
    stream_id: str
    report_interval_ms: int
    def __init__(self, original_payload: _Optional[bytes] = ..., error_class: _Optional[_Union[DlqEnvelope.ErrorClass, str]] = ..., error_detail: _Optional[str] = ..., source_subscription: _Optional[str] = ..., pipeline_step: _Optional[str] = ..., processing_time: _Optional[int] = ..., attempt: _Optional[int] = ..., format_version: _Optional[int] = ..., source_partition: _Optional[int] = ..., source_offset: _Optional[int] = ..., source_key: _Optional[bytes] = ..., source_headers: _Optional[_Iterable[_Union[DlqEnvelope.KafkaHeader, _Mapping]]] = ..., vehicle_id: _Optional[str] = ..., boot_id: _Optional[str] = ..., source_boot_id: _Optional[str] = ..., seq: _Optional[int] = ..., kind: _Optional[str] = ..., stream_id: _Optional[str] = ..., report_interval_ms: _Optional[int] = ...) -> None: ...

class Ack(_message.Message):
    __slots__ = ("ack_seq",)
    ACK_SEQ_FIELD_NUMBER: _ClassVar[int]
    ack_seq: int
    def __init__(self, ack_seq: _Optional[int] = ...) -> None: ...
