"""Pawan
Step 4-6 integration tests: incident lifecycle + reliability engine.

Starts the real UDP server in a subprocess on a free port with a short
ACK timeout (CENRS_ACK_TIMEOUT=0.3, so 3 attempts take ~1s instead of
~9s), then drives it with plain UDP sockets - the Step 7 checklist:

    python -m tests.test_step4        (from the repo root)

Scenarios: role/registration checks on PUBLISH, ALL-wildcard matching,
INFO = send-once, CRITICAL with no ACK = exactly 3 sends then silence,
CRITICAL with ACK = 1 send, duplicate ACK = no crash, non-owner update,
update to CRITICAL re-arms ACK tracking, close -> ALL_CLEAR always
ACK-tracked, update after close, STATUS_REPORT, ATTACH_REQ, garbage.
"""
import os
import socket
import subprocess
import sys
import time
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def free_port():
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class Client:
    """One registered-identity UDP socket with a small receive buffer.

    The server identifies senders by (IP, UDP port), so each test client
    binds its own port and always sends from it - like the real client.
    """

    def __init__(self, server_port):
        self.server = ("127.0.0.1", server_port)
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.settimeout(0.1)
        self.port = self.sock.getsockname()[1]
        self.received = []          # list of decoded message strings

    def send(self, text):
        self.sock.sendto(text.encode(), self.server)

    def poll(self, seconds):
        """Collect everything that arrives for `seconds`."""
        end = time.time() + seconds
        while time.time() < end:
            try:
                data, _ = self.sock.recvfrom(65535)
                self.received.append(data.decode())
            except socket.timeout:
                pass

    def wait_for(self, prefix, timeout=3.0):
        """Return the first received message starting with `prefix`."""
        end = time.time() + timeout
        while time.time() < end:
            for msg in self.received:
                if msg.startswith(prefix):
                    return msg
            self.poll(0.1)
        raise AssertionError(f"no {prefix!r} received; got {self.received}")

    def count(self, prefix):
        return sum(1 for m in self.received if m.startswith(prefix))

    def close(self):
        self.sock.close()


class Step4Tests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.port = free_port()
        env = dict(os.environ, CENRS_ACK_TIMEOUT="0.3")
        cls.server = subprocess.Popen(
            [sys.executable, "-m", "server.udp_handler", str(cls.port)],
            cwd=ROOT, env=env,
            stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
        # Wait until the server answers a registration.
        probe = Client(cls.port)
        for _ in range(50):
            probe.received.clear()
            probe.send("REGISTER|900|Probe|SUBSCRIBER|127.0.0.1|"
                       f"{probe.port}|6000")
            probe.poll(0.2)
            if probe.count("REGISTERED"):
                break
        probe.send(f"DE-REGISTER|901|Probe")
        probe.close()

    @classmethod
    def tearDownClass(cls):
        cls.server.terminate()
        cls.server.wait(timeout=5)

    def setUp(self):
        self.pub = Client(self.port)    # CampusSecurity, BOTH
        self.sub = Client(self.port)    # Alice, SUBSCRIBER, HALL/FIRE
        self.wild = Client(self.port)   # Wendy, SUBSCRIBER, ALL/ALL
        self.other = Client(self.port)  # Oscar, SUBSCRIBER, EV/SECURITY
        self.pub.send(f"REGISTER|1|CampusSecurity|BOTH|127.0.0.1|"
                      f"{self.pub.port}|6100")
        self.sub.send(f"REGISTER|2|Alice|SUBSCRIBER|127.0.0.1|"
                      f"{self.sub.port}|6001")
        self.wild.send(f"REGISTER|3|Wendy|SUBSCRIBER|127.0.0.1|"
                       f"{self.wild.port}|6003")
        self.other.send(f"REGISTER|4|Oscar|SUBSCRIBER|127.0.0.1|"
                        f"{self.other.port}|6004")
        for c in (self.pub, self.sub, self.wild, self.other):
            c.wait_for("REGISTERED")
        self.sub.send("SUBSCRIBE|5|HALL|FIRE")
        self.wild.send("SUBSCRIBE|6|ALL|ALL")
        self.other.send("SUBSCRIBE|7|EV|SECURITY")
        self.sub.wait_for("SUBSCRIBED")
        self.wild.wait_for("SUBSCRIBED")
        self.other.wait_for("SUBSCRIBED")
        for c in (self.pub, self.sub, self.wild, self.other):
            c.received.clear()

    def tearDown(self):
        for c in (self.pub, self.sub, self.wild, self.other):
            c.close()

    # ---------- helpers ----------
    def publish(self, severity="INFO", rq=10, client=None,
                title="Fire_Alarm", desc="Evacuate_Building",
                attach="evacuation_map.pdf"):
        (client or self.pub).send(
            f"PUBLISH_ALERT|{rq}|FIRE|HALL|{severity}|{title}|{desc}|{attach}")

    def ack_all_alerts(self, client, name):
        """ACK every distinct ALERT/ALL_CLEAR RQ a client has received."""
        seen = set()
        for msg in list(client.received):
            parts = msg.split("|")
            if parts[0] in ("ALERT", "ALERT_UPDATE", "ALL_CLEAR"):
                key = (parts[0], parts[1], parts[2], parts[3])
                if key not in seen:
                    seen.add(key)
                    client.send(f"ALERT_ACK|{parts[1]}|{parts[2]}|{parts[3]}|{name}")

    # ---------- Step 4: publish + matching ----------
    def test_publish_info_matching_and_wildcards(self):
        self.publish("INFO")
        accepted = self.pub.wait_for("ALERT_ACCEPTED")
        incident = accepted.split("|")[2]
        self.assertTrue(incident.startswith("INC"))

        alert = self.sub.wait_for("ALERT|")
        parts = alert.split("|")
        # ALERT RQ Incident Version Category Location Severity Title Desc Attach
        self.assertEqual(parts[2], incident)
        self.assertEqual(parts[3], "1")
        self.assertEqual(parts[4:7], ["FIRE", "HALL", "INFO"])
        self.assertEqual(parts[9], "evacuation_map.pdf")
        self.wild.wait_for("ALERT|")                    # ALL/ALL matches
        self.other.poll(0.5)
        self.assertEqual(self.other.count("ALERT|"), 0)  # EV/SECURITY does not

        # INFO is send-once: no retransmission after 2 timeouts.
        self.sub.received.clear()
        self.sub.poll(0.8)
        self.assertEqual(self.sub.count("ALERT|"), 0)

    def test_publish_denied_for_subscriber_and_stranger(self):
        self.publish("INFO", rq=11, client=self.sub)
        self.assertTrue(self.sub.wait_for("ALERT_DENIED")
                        .endswith("Unauthorized_Role"))
        stranger = Client(self.port)
        self.publish("INFO", rq=12, client=stranger)
        self.assertTrue(stranger.wait_for("ALERT_DENIED")
                        .endswith("Not_Registered"))
        stranger.close()
        self.publish("LOUD", rq=13)
        self.assertTrue(self.pub.wait_for("ALERT_DENIED")
                        .endswith("Invalid_Severity"))

    # ---------- Step 5: reliability ----------
    def test_critical_no_ack_exactly_three_attempts(self):
        self.publish("CRITICAL")
        self.pub.wait_for("ALERT_ACCEPTED")
        self.sub.wait_for("ALERT|")
        first = [m for m in self.sub.received if m.startswith("ALERT|")][0]
        self.sub.poll(1.5)   # 0.3s timeout x 3 attempts + margin
        sends = [m for m in self.sub.received if m.startswith("ALERT|")]
        self.assertEqual(len(sends), 3)                 # exactly 3 total
        self.assertTrue(all(m == first for m in sends))  # same RQ#, same bytes
        self.sub.poll(0.7)
        sends = [m for m in self.sub.received if m.startswith("ALERT|")]
        self.assertEqual(len(sends), 3)                 # then silence (UNCONFIRMED)

    def test_critical_with_ack_one_send_and_duplicate_ack_safe(self):
        self.publish("CRITICAL")
        self.pub.wait_for("ALERT_ACCEPTED")
        alert = self.sub.wait_for("ALERT|")
        rq, incident, version = alert.split("|")[1:4]
        self.sub.send(f"ALERT_ACK|{rq}|{incident}|{version}|Alice")
        self.sub.send(f"ALERT_ACK|{rq}|{incident}|{version}|Alice")  # duplicate
        self.sub.received.clear()
        self.sub.poll(1.0)
        self.assertEqual(self.sub.count("ALERT|"), 0)   # ACK stopped retries
        # Server is still alive and responsive after the duplicate ACK.
        self.sub.send("SUBSCRIBE|20|LB|FIRE")
        self.sub.wait_for("SUBSCRIBED")

    # ---------- Step 4: update + close ----------
    def test_update_owner_rules_and_critical_rearm(self):
        self.publish("INFO")
        incident = self.pub.wait_for("ALERT_ACCEPTED").split("|")[2]
        self.sub.wait_for("ALERT|")

        # A BOTH user who did not create it cannot update it.
        mallory = Client(self.port)
        mallory.send(f"REGISTER|30|Mallory|BOTH|127.0.0.1|{mallory.port}|6200")
        mallory.wait_for("REGISTERED")
        mallory.send(f"UPDATE_ALERT|31|{incident}|WARNING|X|Y")
        self.assertTrue(mallory.wait_for("ALERT_DENIED")
                        .endswith("Not_Incident_Owner"))
        mallory.close()

        self.pub.send(f"UPDATE_ALERT|32|INC999|WARNING|X|Y")
        self.assertTrue(self.pub.wait_for("ALERT_DENIED")
                        .endswith("Unknown_Incident"))

        # Owner updates to CRITICAL: version 2, ALERT_UPDATE is ACK-tracked.
        self.pub.send(f"UPDATE_ALERT|33|{incident}|CRITICAL|"
                      "Fire_Controlled|Remain_Outside_Building")
        updated = self.pub.wait_for("ALERT_UPDATED")
        self.assertEqual(updated.split("|")[2:], [incident, "2"])
        upd = self.sub.wait_for("ALERT_UPDATE|")
        self.assertEqual(upd.split("|")[3:5], ["2", "CRITICAL"])
        self.sub.poll(1.2)
        retries = [m for m in self.sub.received if m.startswith("ALERT_UPDATE|")]
        self.assertGreaterEqual(len(retries), 2)  # no ACK -> retransmitted

    def test_close_all_clear_always_acked_then_incident_closed(self):
        self.publish("INFO")   # INFO: the ALERT itself needs no ACK...
        incident = self.pub.wait_for("ALERT_ACCEPTED").split("|")[2]
        self.sub.wait_for("ALERT|")
        self.wild.wait_for("ALERT|")

        self.pub.send(f"CLOSE_ALERT|40|{incident}|Building_Reopened")
        closed = self.pub.wait_for("ALERT_CLOSED")
        self.assertEqual(closed.split("|")[2], incident)
        clear = self.sub.wait_for("ALL_CLEAR|")
        self.assertEqual(clear.split("|")[3], "2")     # close bumps version
        # ...but ALL_CLEAR retransmits until ACKed, even for an INFO incident.
        self.sub.poll(0.75)
        self.assertGreaterEqual(self.sub.count("ALL_CLEAR|"), 2)
        self.ack_all_alerts(self.sub, "Alice")
        self.ack_all_alerts(self.wild, "Wendy")
        self.sub.received.clear()
        self.sub.poll(0.8)
        self.assertEqual(self.sub.count("ALL_CLEAR|"), 0)

        self.pub.send(f"UPDATE_ALERT|41|{incident}|WARNING|X|Y")
        self.assertTrue(self.pub.wait_for("ALERT_DENIED")
                        .endswith("Incident_Closed"))
        self.sub.send(f"STATUS_REPORT|42|{incident}|Alice|SAFE")
        self.assertTrue(self.sub.wait_for("STATUS_REJECTED")
                        .endswith("Incident_Closed"))

    # ---------- STATUS_REPORT + ATTACH_REQ ----------
    def test_status_report_and_attach_req(self):
        self.publish("WARNING")
        incident = self.pub.wait_for("ALERT_ACCEPTED").split("|")[2]

        self.sub.send(f"STATUS_REPORT|50|{incident}|Alice|SAFE")
        self.sub.wait_for("STATUS_RECORDED")
        self.sub.send("STATUS_REPORT|51|INC999|Alice|SAFE")
        self.assertTrue(self.sub.wait_for("STATUS_REJECTED")
                        .endswith("Unknown_Incident"))
        self.sub.send(f"STATUS_REPORT|52|{incident}|Alice|HIDING")
        self.assertTrue(self.sub.wait_for("STATUS_REJECTED")
                        .endswith("Invalid_Status"))

        self.sub.send(f"ATTACH_REQ|53|{incident}|evacuation_map.pdf")
        info = self.sub.wait_for("ATTACH_INFO")
        parts = info.split("|")
        self.assertEqual(parts[2], incident)
        self.assertEqual(parts[3], "CampusSecurity")
        self.assertEqual(parts[5], "6100")            # publisher's TCP port
        self.assertEqual(parts[6], "evacuation_map.pdf")

        self.sub.send(f"ATTACH_REQ|54|{incident}|other.pdf")
        self.assertTrue(self.sub.wait_for("ATTACH_DENIED")
                        .endswith("Attachment_Mismatch"))

        # Publisher de-registers -> Publisher_Unavailable.
        self.pub.send("DE-REGISTER|55|CampusSecurity")
        self.pub.wait_for("UNREGISTERED")
        self.sub.send(f"ATTACH_REQ|56|{incident}|evacuation_map.pdf")
        self.assertTrue(self.sub.wait_for("ATTACH_DENIED")
                        .endswith("Publisher_Unavailable"))

    def test_garbage_still_handled(self):
        self.sub.send("FOO|60")
        self.sub.wait_for("ERROR")
        self.sub.send("SUBSCRIBE|61|LB|FIRE")
        self.sub.wait_for("SUBSCRIBED")


if __name__ == "__main__":
    unittest.main(verbosity=2)
