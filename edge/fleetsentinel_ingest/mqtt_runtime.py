import json
import logging
import queue
import random
import socket
import ssl

import paho.mqtt.client as mqtt
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.properties import Properties

from .clips.mqtt import MAX_CONTROL_BYTES
from .mqtt_contract import MAX_BYTES, STREAMS, canonical

LOG = logging.getLogger(__name__)


class EdgePump:
    """스트림마다 한 배치씩 보내고 서버가 저장을 확인할 때까지 같은 배치를 재전송한다."""

    def __init__(self, store, publish, retry_ms=5000):
        self.store, self.publish, self.retry_ms = store, publish, retry_ms
        self.next_send = {}

    def tick(self, now_ms):
        pending = self.store.pending_streams()
        for stream in STREAMS:
            if stream not in pending or now_ms < self.next_send.get(stream, 0):
                continue
            batch = self.store.batch(stream)
            if batch:
                self.next_send[stream] = now_ms + self.retry_ms
                self.publish(batch.topic(), batch.wire())

    def receive(self, topic, payload):
        prefix = f"fleet/v1/{self.store.vehicle_id}/ack/"
        if not topic.startswith(prefix):
            return False
        ack = json.loads(payload)
        if not isinstance(ack, dict) or ack.get("stream") != topic[len(prefix) :]:
            return False
        if self.store.acknowledge(ack):
            self.next_send.pop(ack["stream"], None)
            return True
        return False


class Connection:
    """MQTT 콜백은 수신 메시지를 큐에 넣고, 에이전트 루프가 꺼내서 명령과 저장 확인을 처리한다."""

    def __init__(self, client_id, host, port, ca, cert, key, subscriptions):
        self.host, self.port = host, port
        self.messages = queue.Queue(maxsize=512)
        self.subscriptions = subscriptions
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id, protocol=mqtt.MQTTv5)
        self.client.tls_set(
            ca_certs=str(ca), certfile=str(cert), keyfile=str(key), tls_version=ssl.PROTOCOL_TLS_CLIENT
        )
        self.client.max_inflight_messages_set(20)
        self.client.max_queued_messages_set(256)
        self.client.reconnect_delay_set(min_delay=random.randint(1, 3), max_delay=60)
        self.client.on_connect = self._connected
        self.client.on_message = self._message
        self.client.on_socket_open = self._socket_open

    @staticmethod
    def _socket_open(client, userdata, sock):
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

    def _connected(self, client, userdata, flags, reason, properties):
        if reason.is_failure:
            LOG.error("MQTT connection rejected: %s", reason)
            return
        for topic in self.subscriptions:
            client.subscribe(topic, qos=1)

    def _message(self, client, userdata, message):
        limit = (
            MAX_CONTROL_BYTES if message.topic.endswith(("/clip/request", "/clip/response")) else MAX_BYTES
        )
        # 구독을 다시 시작할 때 브로커가 보관한 과거 명령이나 응답을 적용하지 않는다.
        if len(message.payload) > limit or message.retain:
            return
        try:
            self.messages.put_nowait((message.topic, bytes(message.payload)))
        except queue.Full:
            LOG.warning("MQTT input queue full; application sender must retry")

    def start(self):
        properties = Properties(PacketTypes.CONNECT)
        # EMQX 5.8 공유 구독은 메모리 세션을 사용한다. 미확인 배치는 차량 DB에서 재전송한다.
        shared = any(topic.startswith("$share/") for topic in self.subscriptions)
        properties.SessionExpiryInterval = 0 if shared else 3600
        properties.MaximumPacketSize = MAX_CONTROL_BYTES + 1024
        self.client.connect_async(
            self.host, self.port, keepalive=60, clean_start=shared, properties=properties
        )
        self.client.loop_start()

    @property
    def online(self):
        return self.client.is_connected()

    def publish(self, topic, payload):
        if not self.online:
            raise ConnectionError("MQTT disconnected")
        properties = Properties(PacketTypes.PUBLISH)
        properties.MessageExpiryInterval = 60
        result = self.client.publish(topic, payload, qos=1, retain=False, properties=properties)
        if result.rc != mqtt.MQTT_ERR_SUCCESS:
            raise ConnectionError(f"MQTT publish failed: {result.rc}")

    def drain(self, callback, limit=128):
        for _ in range(limit):
            try:
                topic, payload = self.messages.get_nowait()
            except queue.Empty:
                break
            try:
                callback(topic, payload)
            except (ValueError, KeyError, TypeError):
                LOG.exception("Invalid MQTT application message on %s", topic)

    def close(self):
        self.client.disconnect()
        self.client.loop_stop()


def edge_receive(collector, pump, connection, topic, payload):
    if topic == f"fleet/v1/{collector.store.vehicle_id}/command":
        result = collector.command(json.loads(payload))
        connection.publish(f"fleet/v1/{collector.store.vehicle_id}/reported", canonical(result))
    elif topic == f"fleet/v1/{collector.store.vehicle_id}/clip/response":
        if collector.clip_uploader is not None:
            collector.clip_uploader.transport.receive(topic, payload)
    else:
        pump.receive(topic, payload)
