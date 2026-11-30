import os
import shutil
import socket
import tempfile
import unittest

from common import config
from common.protocol import build, parse, dec
from server.db import SQLiteStorage
from server.tcp_handler import TCPServer


class StorageTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.path = os.path.join(self.tmp, "test.db")
        self.s = SQLiteStorage(self.path)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def populate(self):
        self.s.add_user("Alice", "SUBSCRIBER", "127.0.0.1", 5001, 6001)
        self.s.add_user("Security", "PUBLISHER", "127.0.0.1", 5002, 6100)
        self.s.add_subscription("Alice", "HALL", "FIRE")
        iid = self.s.create_incident("Security", "FIRE", "HALL", "CRITICAL",
                                     "FIRE_ALARM", "EVACUATE_BUILDING", None)
        self.s.update_incident(iid, "CRITICAL", "FIRE_ALARM", "MONITOR_UPDATES")
        self.s.set_delivery_status(iid, 2, "Alice", "PENDING")
        return iid

    def restart(self):
        self.s = SQLiteStorage(self.path)

    def test_state_survives_restart(self):
        iid = self.populate()
        self.restart()
        self.assertEqual({u["name"] for u in self.s.list_users()}, {"Alice", "Security"})
        self.assertEqual(self.s.list_subscriptions("Alice"), [("HALL", "FIRE")])
        inc = self.s.get_incident(iid)
        self.assertEqual((inc["version"], inc["description"]), (2, "MONITOR_UPDATES"))
        self.assertEqual(self.s.get_delivery_status(iid, 2, "Alice"), "PENDING")

    def test_incident_id_starts_at_101_and_continues(self):
        iid = self.populate()
        self.assertEqual(iid, "INC101")
        self.restart()
        self.assertEqual(self.s.create_incident("Security", "FIRE", "HALL", "INFO",
                                                "FIRE_ALARM", "MONITOR_UPDATES", None), "INC102")

    def test_rq_counter_persists(self):
        self.assertEqual([self.s.next_rq(), self.s.next_rq()], [1, 2])
        self.restart()
        self.assertEqual(self.s.next_rq(), 3)

    def test_closed_incident_not_active_after_restart(self):
        iid = self.populate()
        self.assertEqual(self.s.close_incident(iid, "FIRE_CONTROLLED"), 3)
        self.restart()
        self.assertEqual(self.s.list_active_incidents(), [])
        inc = self.s.get_incident(iid)
        self.assertEqual((inc["status"], inc["close_reason"]),
                         (config.INCIDENT_CLOSED, "FIRE_CONTROLLED"))

    def test_duplicate_user_and_subscription(self):
        self.assertTrue(self.s.add_user("Alice", "SUBSCRIBER", "127.0.0.1", 5001, 6001))
        self.assertFalse(self.s.add_user("Alice", "SUBSCRIBER", "127.0.0.1", 5001, 6001))
        self.assertTrue(self.s.add_subscription("Alice", "HALL", "FIRE"))
        self.assertFalse(self.s.add_subscription("Alice", "HALL", "FIRE"))
        self.assertTrue(self.s.remove_subscription("Alice", "HALL", "FIRE"))
        self.assertFalse(self.s.remove_subscription("Alice", "HALL", "FIRE"))

    def test_remove_user_removes_subscriptions(self):
        self.populate()
        self.s.remove_user("Alice")
        self.assertIsNone(self.s.get_user("Alice"))
        self.assertEqual(self.s.list_subscriptions("Alice"), [])

    def test_wildcard_matching(self):
        self.s.add_user("Bob", "SUBSCRIBER", "127.0.0.1", 5003, 6003)
        self.s.add_subscription("Bob", "ALL", "ALL")
        self.assertEqual(self.s.get_matching_subscribers("LB", "WEATHER"), ["Bob"])

    def test_status_report_keeps_latest(self):
        iid = self.populate()
        self.s.record_status_report(iid, "Alice", "NEED_HELP")
        self.s.record_status_report(iid, "Alice", "SAFE")
        self.restart()
        self.assertEqual(self.s.get_status_report(iid, "Alice"), "SAFE")

    def test_unknown_incident_raises_keyerror(self):
        with self.assertRaises(KeyError):
            self.s.update_incident("INC999", "ALERT", "x", "y")


class TCPTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.s = SQLiteStorage(os.path.join(self.tmp, "test.db"))
        self.s.add_user("Alice", "SUBSCRIBER", "127.0.0.1", 5001, 6001)
        self.s.add_subscription("Alice", "HALL", "FIRE")
        self.iid = self.s.create_incident("Security", "FIRE", "HALL", "CRITICAL",
                                          "FIRE ALARM", "Evacuate now, floor 3", None)
        self.s.create_incident("Security", "WEATHER", "LB", "INFO", "x", "y", None)
        self.server = TCPServer(self.s, "127.0.0.1", 0)
        self.server.start()

    def tearDown(self):
        self.server.stop()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def ask(self, payload):
        with socket.create_connection(("127.0.0.1", self.server.port), timeout=5) as c:
            c.sendall(payload + b"\n")
            data = b""
            while not data.endswith(b"\n"):
                chunk = c.recv(4096)
                if not chunk:
                    break
                data += chunk
        return parse(data.strip())

    def test_only_matching_active_incidents_returned(self):
        msg_type, fields = self.ask(build("GET_ACTIVE_ALERTS", 7, "Alice"))
        self.assertEqual((msg_type, fields[0], fields[1]), ("ACTIVE_ALERTS", "7", "1"))
        rec = fields[2].split(",")
        self.assertEqual(rec[0], self.iid)
        self.assertEqual(dec(rec[5]), "FIRE ALARM")
        self.assertEqual(dec(rec[6]), "Evacuate now, floor 3")

    def test_unknown_user_gets_error(self):
        msg_type, fields = self.ask(build("GET_ACTIVE_ALERTS", 8, "Nobody"))
        self.assertEqual((msg_type, fields[0]), ("ERROR", "8"))

    def test_malformed_request_gets_error(self):
        msg_type, _ = self.ask(build("GET_ACTIVE_ALERTS", 9))
        self.assertEqual(msg_type, "ERROR")


if __name__ == "__main__":
    unittest.main()
