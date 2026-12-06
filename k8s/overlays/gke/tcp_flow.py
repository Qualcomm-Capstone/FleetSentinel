"""Read local, accepted IPv4 TCP sockets without NET_ADMIN or packet capture."""
import json
from pathlib import Path
import os
import socket
import struct
import time
from collections import deque
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread

WINDOW = 60
PERIOD = 0.25
# Linux UAPI linux/inet_diag.h and linux/tcp.h, struct tcp_info, in native endian.
NLMSG = struct.Struct("=IHHII")
NETLINK_SOCK_DIAG = 4
SOCK_DIAG_BY_FAMILY = 20
INET_DIAG_INFO = 2
ESTABLISHED = 1
RECEIVERS = json.loads(Path(__file__).with_name("ports.json").read_text())
PORTS = {port for ports in RECEIVERS.values() for port in ports}


def parse_socket(body):
    if len(body) < 72:
        return
    port = struct.unpack_from("!H", body, 4)[0]
    if port not in PORTS:
        return
    peer = socket.inet_ntoa(body[24:28])
    cookie = body[44:52]
    offset = 72
    while offset + 4 <= len(body):
        size, kind = struct.unpack_from("=HH", body, offset)
        if size < 4 or offset + size > len(body):
            raise ValueError("invalid inet_diag attribute")
        if kind == INET_DIAG_INFO and size >= 212:
            info = body[offset+4:offset+size]
            srtt_us = struct.unpack_from("=I", info, 68)[0]
            received = struct.unpack_from("=Q", info, 128)[0]
            sent = struct.unpack_from("=Q", info, 200)[0]
            return (peer, port, cookie), (received, sent, srtt_us)
        offset += (size + 3) & ~3


def snapshot():
    request = struct.pack("=BBBBI48x", socket.AF_INET, socket.IPPROTO_TCP,
                          1 << (INET_DIAG_INFO-1), 0, 1 << ESTABLISHED)
    result = {}
    with socket.socket(socket.AF_NETLINK, socket.SOCK_RAW, NETLINK_SOCK_DIAG) as sock:
        sock.settimeout(2)
        sock.sendto(NLMSG.pack(16+len(request), SOCK_DIAG_BY_FAMILY, 0x301, 1, 0) + request, (0, 0))
        while True:
            data = sock.recv(1 << 18)
            offset = 0
            while offset + NLMSG.size <= len(data):
                size, kind, flags, _, _ = NLMSG.unpack_from(data, offset)
                if size < 16 or size + offset > len(data) or flags & 0x10:
                    raise ValueError("incomplete netlink dump")
                if kind == 3:
                    return result
                if kind == 2:
                    raise OSError(-struct.unpack_from("=i", data, offset+16)[0], "inet_diag")
                row = parse_socket(data[offset+16:offset+size])
                if row:
                    result[row[0]] = row[1]
                offset += (size + 3) & ~3


class Flows:
    def __init__(self):
        self.previous = None
        self.events = deque()
        self.started = None

    def observe(self, now, sockets):
        if self.previous is None:
            self.started = now
        else:
            for key, (rx, tx, rtt) in sockets.items():
                prev_rx, prev_tx, _ = self.previous.get(key, (0, 0, 0))
                incoming, outgoing = rx-prev_rx, tx-prev_tx
                if min(incoming, outgoing) >= 0 and incoming + outgoing:
                    self.events.append((now, key[:2], incoming, outgoing, rtt))
        self.previous = sockets
        while self.events and self.events[0][0] <= now-WINDOW:
            self.events.popleft()

    def metrics(self, now, uid):
        totals = {}
        for stamp, pair, rx, tx, rtt in self.events:
            # Retain both boundaries so an IP reused within this window cannot inherit bytes.
            item = totals.setdefault(pair, [0, 0, 0, 0, 0, stamp])
            item[0] += rx
            item[1] += tx
            if rtt:
                item[2] += rtt
                item[3] += 1
            item[4] = stamp
        seconds = max(PERIOD, min(WINDOW, now-self.started))
        yield f'fleet_tcp_observer_timestamp_seconds{{server_uid="{uid}"}} {now}'
        for (ip, port), (rx, tx, rtt, n, stamp, first) in totals.items():
            tags = f'{{client_ip="{ip}",server_uid="{uid}",server_port="{port}"}}'
            yield f'fleet_tcp_in_bytes_per_second{tags} {rx/seconds}'
            yield f'fleet_tcp_out_bytes_per_second{tags} {tx/seconds}'
            yield f'fleet_tcp_first_activity_seconds{tags} {first}'
            yield f'fleet_tcp_last_activity_seconds{tags} {stamp}'
            yield f'fleet_tcp_rtt_samples{tags} {n}'
            if n:
                yield f'fleet_tcp_srtt_seconds{tags} {rtt/n/1e6}'


class Handler(BaseHTTPRequestHandler):
    payload = b""

    def do_GET(self):
        if self.path != "/metrics":
            self.send_error(404)
            return
        content = Handler.payload
        self.send_response(200 if content else 503)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        self.wfile.write(content)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    PORTS = set(RECEIVERS[os.environ["RECEIVER"]])
    flows = Flows()
    server = HTTPServer(("0.0.0.0", 9417), Handler)
    Thread(target=server.serve_forever, daemon=True).start()
    while True:
        try:
            sockets = snapshot()
            now = time.time()
            flows.observe(now, sockets)
            Handler.payload = ("\n".join(flows.metrics(now, os.environ["POD_UID"]))+"\n").encode()
        except (OSError, ValueError) as error:
            Handler.payload = b""
            flows = Flows()
            print(error, flush=True)
            time.sleep(2)
        time.sleep(PERIOD)
