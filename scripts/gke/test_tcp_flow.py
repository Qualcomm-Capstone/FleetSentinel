"""Run with python3 scripts/gke/test_tcp_flow.py, no cluster needed."""
import socket
import struct
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "k8s/overlays/gke"))
from tcp_flow import Flows, parse_socket


class Meter(unittest.TestCase):
    def test_linux_layout(self):
        msg = bytearray(72 + 4 + 208)
        struct.pack_into("!H", msg, 4, 9092)
        msg[24:28] = socket.inet_aton("10.1.2.3")
        msg[44:52] = b"12345678"
        struct.pack_into("=HH", msg, 72, 212, 2)
        struct.pack_into("=I", msg, 76 + 68, 125)
        struct.pack_into("=Q", msg, 76 + 128, 2**35)
        struct.pack_into("=Q", msg, 76 + 200, 20)
        self.assertEqual(parse_socket(msg), (("10.1.2.3", 9092, b"12345678"), (2**35, 20, 125)))
        struct.pack_into("!H", msg, 4, 6123)
        self.assertEqual(parse_socket(msg)[0][1], 6123)
        struct.pack_into("!H", msg, 4, 9417)
        self.assertIsNone(parse_socket(msg))

    def test_reused_ip_exposes_window_boundaries(self):
        flow = Flows()
        flow.observe(0, {})
        flow.observe(10, {("10.0.0.1", 6123, 1): (60000, 0, 1000)})
        flow.observe(15, {})
        flow.observe(40, {("10.0.0.1", 6123, 2): (60, 0, 5000)})

        def metrics(now):
            return {line.split("{")[0]: float(line.split()[-1]) for line in flow.metrics(now, "uid")}

        self.assertEqual(metrics(60)["fleet_tcp_first_activity_seconds"], 10)
        self.assertEqual(metrics(60)["fleet_tcp_last_activity_seconds"], 40)
        flow.observe(70, {})
        self.assertEqual(metrics(70)["fleet_tcp_first_activity_seconds"], 40)
        self.assertEqual(metrics(70)["fleet_tcp_in_bytes_per_second"], 1)
        self.assertEqual(metrics(70)["fleet_tcp_srtt_seconds"], 0.005)

    def test_deltas_reconnect_and_expiry(self):
        flow = Flows()
        a, b = ("10.0.0.3", 8123, 1), ("10.0.0.3", 8123, 2)
        flow.observe(0, {a: (100, 200, 200)})
        flow.observe(2, {a: (100, 200, 200)})
        self.assertEqual(len(list(flow.metrics(2, "uid"))), 1)
        flow.observe(5, {a: (140, 220, 1000)})
        flow.observe(10, {b: (60, 0, 3000)})
        samples = {line.split("{")[0]: float(line.split()[-1]) for line in flow.metrics(10, "uid")}
        self.assertEqual(samples["fleet_tcp_in_bytes_per_second"], 10)
        self.assertEqual(samples["fleet_tcp_out_bytes_per_second"], 2)
        self.assertEqual(samples["fleet_tcp_srtt_seconds"], .002)
        self.assertEqual(samples["fleet_tcp_rtt_samples"], 2)
        flow.observe(65, {})
        self.assertEqual(len(flow.events), 1)
        flow.observe(70, {})
        self.assertEqual(len(list(flow.metrics(70, "uid"))), 1)


if __name__ == "__main__":
    unittest.main()
