"""tests/test_recovery.py - Member B's tests.

Run from the repository root:   python -m unittest discover tests

Covers: SQLite persistence and crash recovery, the GET_ACTIVE_ALERTS TCP service
(framing, encoding, error handling, concurrency) and STATUS_REPORT validation.
Each test uses its own temporary database, so nothing touches data/cenrs.db.
"""
import os
import shutil
import socket
import tempfile
import threading
import time
import unittest
from unittest import mock

from common import config
from common.protocol import SEP, build, parse, dec
from server import status_report, tcp_handler
from server.db import SQLiteStorage
from server.tcp_handler import TCPServer, encode_record, MAX_REQUEST


class StorageTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.path = os.path.join(self.tmp, "test.db")
        self.s = SQLiteStorage(self.path)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def populate(self):
        """Two users, one subscription and one incident updated to version 2."""
        self.s.add_user("Alice", "SUBSCRIBER", "127.0.0.1", 5001, 6001)
        self.s.add_user("Security", "PUBLISHER", "127.0.0.1", 5002, 6100)
        self.s.add_subscription("Alice", "HALL", "FIRE")
        iid = self.s.create_incident("Security", "FIRE", "HALL", "CRITICAL",
                                     "FIRE_ALARM", "EVACUATE_BUILDING", None)
        self.s.update_incident(iid, "CRITICAL", "FIRE_ALARM", "MONITOR_UPDATES")
        self.s.set_delivery_status(iid, 2, "Alice", "PENDING")
        return iid

    def restart(self):
        """Simulate a server restart: a brand new object on the same file."""
        self.s = SQLiteStorage(self.path)





    # persistence / recovery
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

    def test_status_report_keeps_latest(self):
        iid = self.populate()
        self.s.record_status_report(iid, "Alice", "NEED_HELP")
        self.s.record_status_report(iid, "Alice", "SAFE")
        self.restart()
        self.assertEqual(self.s.get_status_report(iid, "Alice"), "SAFE")

    def test_attachment_metadata_and_publisher_survive_restart(self):
        self.s.add_user("Security", "PUBLISHER", "127.0.0.1", 5002, 6100)
        iid = self.s.create_incident("Security", "FIRE", "HALL", "INFO", "t", "d",
                                     "evacuation_map.pdf")
        self.restart()
        inc = self.s.get_incident(iid)
        self.assertEqual((inc["attachment"], inc["publisher"]),
                         ("evacuation_map.pdf", "Security"))

    def test_recovery_summary_reports_counts(self):
        self.populate()
        summary = self.s.recovery_summary()
        self.assertIn("2 users", summary)
        self.assertIn("1 active incidents", summary)
        self.assertIn("1 pending deliveries", summary)

    def test_recover_stale_deliveries(self):
        """PENDING has no timer after a crash -> UNCONFIRMED. ACKED is left alone."""
        iid = self.populate()   # Alice / version 2 is PENDING
        self.s.set_delivery_status(iid, 1, "Alice", "ACKED")
        self.restart()
        self.assertEqual(self.s.recover_stale_deliveries(), 1)
        self.assertEqual(self.s.get_delivery_status(iid, 2, "Alice"), "UNCONFIRMED")
        self.assertEqual(self.s.get_delivery_status(iid, 1, "Alice"), "ACKED")
        self.assertEqual(self.s.recover_stale_deliveries(), 0)   # nothing left to change





    # users and subscriptions
    def test_duplicate_user_and_subscription(self):
        self.assertTrue(self.s.add_user("Alice", "SUBSCRIBER", "127.0.0.1", 5001, 6001))
        self.assertFalse(self.s.add_user("Alice", "SUBSCRIBER", "127.0.0.1", 5001, 6001))
        self.assertTrue(self.s.add_subscription("Alice", "HALL", "FIRE"))
        self.assertFalse(self.s.add_subscription("Alice", "HALL", "FIRE"))
        self.assertTrue(self.s.remove_subscription("Alice", "HALL", "FIRE"))
        self.assertFalse(self.s.remove_subscription("Alice", "HALL", "FIRE"))

    def test_subscription_for_unknown_user_rejected(self):
        self.assertFalse(self.s.add_subscription("Ghost", "HALL", "FIRE"))

    def test_remove_user_removes_subscriptions_but_keeps_incidents(self):
        iid = self.populate()
        self.s.remove_user("Security")   # the publisher de-registers
        self.assertIsNone(self.s.get_user("Security"))
        self.assertIsNotNone(self.s.get_incident(iid))   # incident outlives its publisher
        self.s.remove_user("Alice")
        self.assertEqual(self.s.list_subscriptions("Alice"), [])

    def test_get_user_by_addr(self):
        self.populate()
        self.assertEqual(self.s.get_user_by_addr("127.0.0.1", 5001)["name"], "Alice")
        self.assertIsNone(self.s.get_user_by_addr("127.0.0.1", 9999))

    def test_wildcard_matching(self):
        """Spec 2.2: HALL/FIRE matches HALL/FIRE, ALL/FIRE, HALL/ALL and ALL/ALL."""
        for i, (loc, cat) in enumerate([("HALL", "FIRE"), ("ALL", "FIRE"),
                                        ("HALL", "ALL"), ("ALL", "ALL"),
                                        ("LB", "FIRE"), ("HALL", "POWER")]):
            name = f"U{i}"
            self.s.add_user(name, "SUBSCRIBER", "127.0.0.1", 5100 + i, 6100 + i)
            self.s.add_subscription(name, loc, cat)
        self.assertEqual(sorted(self.s.get_matching_subscribers("HALL", "FIRE")),
                         ["U0", "U1", "U2", "U3"])




    # incidents
    def test_unknown_incident_raises_keyerror(self):
        with self.assertRaises(KeyError):
            self.s.update_incident("INC999", "WARNING", "x", "y")
        with self.assertRaises(KeyError):
            self.s.close_incident("INC999", "x")

    def test_failed_create_does_not_burn_an_incident_id(self):
        """Counter bump and INSERT are one transaction: a failed INSERT rolls both back."""
        with self.assertRaises(Exception):
            self.s.create_incident("Security", "FIRE", "HALL", "INFO", None, "d", None)
        self.assertEqual(self.s.create_incident("Security", "FIRE", "HALL", "INFO",
                                                "t", "d", None), "INC101")

    def test_concurrent_creates_give_unique_ids(self):
        ids, lock = [], threading.Lock()

        def worker():
            iid = self.s.create_incident("Security", "FIRE", "HALL", "INFO", "t", "d", None)
            with lock:
                ids.append(iid)

        threads = [threading.Thread(target=worker) for _ in range(20)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(len(set(ids)), 20)

    def test_active_incidents_in_creation_order_past_inc999(self):
        """Text sorting would put INC1000 before INC999; rowid order must not."""
        self.s = SQLiteStorage(os.path.join(self.tmp, "order.db"), first_incident=998)
        made = [self.s.create_incident("Security", "FIRE", "HALL", "INFO", "t", "d", None)
                for _ in range(4)]
        self.assertEqual(made, ["INC998", "INC999", "INC1000", "INC1001"])
        self.assertEqual([i["incident_id"] for i in self.s.list_active_incidents()], made)





    # delivery
    def test_list_recipients_includes_user_who_unsubscribed(self):
        """Spec 2.7: ALL_CLEAR goes to users who RECEIVED the alert, even if they no
        longer match."""
        iid = self.populate()
        self.s.set_delivery_status(iid, 1, "Alice", "ACKED")
        self.s.remove_subscription("Alice", "HALL", "FIRE")
        self.assertEqual(self.s.get_matching_subscribers("HALL", "FIRE"), [])
        self.assertEqual(self.s.list_recipients(iid), ["Alice"])
        self.assertEqual(self.s.list_recipients("INC999"), [])


class TCPTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.s = SQLiteStorage(os.path.join(self.tmp, "test.db"))
        self.s.add_user("Alice", "SUBSCRIBER", "127.0.0.1", 5001, 6001)
        self.s.add_subscription("Alice", "HALL", "FIRE")
        self.iid = self.s.create_incident("Security", "FIRE", "HALL", "CRITICAL",
                                          "FIRE ALARM", "Evacuate now, floor 3", None)
        self.s.create_incident("Security", "WEATHER", "LB", "INFO", "x", "y", None)  # no match
        self.server = TCPServer(self.s, "127.0.0.1", 0)
        self.server.start()

    def tearDown(self):
        self.server.stop()
        self.server.join(timeout=3)
        shutil.rmtree(self.tmp, ignore_errors=True)

    def raw(self, payload, half_close=False, split_at=None):
        """Send bytes, read until the server closes, return the reply split into lines."""
        with socket.create_connection(("127.0.0.1", self.server.port), timeout=5) as c:
            if split_at:
                c.sendall(payload[:split_at])
                time.sleep(0.3)   # the server must wait for the rest
                c.sendall(payload[split_at:])
            else:
                c.sendall(payload)
            if half_close:
                c.shutdown(socket.SHUT_WR)
            data = b""
            while True:
                chunk = c.recv(4096)
                if not chunk:
                    break
                data += chunk
        return data.decode().split("\n")[:-1] if data.endswith(b"\n") else data.decode().split("\n")

    def ask(self, name="Alice", rq=7):
        return self.raw(build("GET_ACTIVE_ALERTS", rq, name) + b"\n")




    # the happy path
    def test_header_then_one_record_per_line(self):
        lines = self.ask()
        self.assertEqual(lines[0], "ACTIVE_ALERTS|7|1")
        self.assertEqual(len(lines), 2)
        rec = lines[1].split(SEP)
        self.assertEqual(len(rec), 9)
        # Incident_ID|Version|Category|Location|Severity|Status|Title|Description|Attachment
        self.assertEqual(rec[:6], [self.iid, "1", "FIRE", "HALL", "CRITICAL", "ACTIVE"])
        self.assertEqual(dec(rec[6]), "FIRE ALARM")
        self.assertEqual(dec(rec[7]), "Evacuate now, floor 3")
        self.assertEqual(rec[8], "NONE")

    def test_zero_incidents_is_header_only(self):
        self.s.add_user("Nobody", "SUBSCRIBER", "127.0.0.1", 5009, 6009)
        self.assertEqual(self.ask("Nobody"), ["ACTIVE_ALERTS|7|0"])

    def test_three_incidents_three_lines(self):
        for _ in range(2):
            self.s.create_incident("Security", "FIRE", "HALL", "INFO", "t", "d", None)
        lines = self.ask()
        self.assertEqual(lines[0], "ACTIVE_ALERTS|7|3")
        self.assertEqual(len(lines), 4)

    def test_closed_incident_excluded(self):
        self.s.close_incident(self.iid, "done")
        self.assertEqual(self.ask(), ["ACTIVE_ALERTS|7|0"])

    def test_wildcard_subscriber_gets_every_active_incident(self):
        self.s.add_user("Bob", "SUBSCRIBER", "127.0.0.1", 5003, 6003)
        self.s.add_subscription("Bob", "ALL", "ALL")
        self.assertEqual(self.ask("Bob")[0], "ACTIVE_ALERTS|7|2")

    def test_attachment_name_is_returned_encoded(self):
        self.s.create_incident("Security", "FIRE", "HALL", "INFO", "t", "d", "evac map.pdf")
        lines = self.ask()
        self.assertEqual(dec(lines[2].split(SEP)[8]), "evac map.pdf")

    def test_special_characters_cannot_break_framing(self):
        nasty = "a,b|c;d\nline2 100% done"
        self.s.create_incident("Security", "FIRE", "HALL", "INFO", nasty, nasty, None)
        lines = self.ask()
        self.assertEqual(lines[0], "ACTIVE_ALERTS|7|2")
        self.assertEqual(len(lines), 3)               # the newline did not add a line
        rec = lines[2].split(SEP)
        self.assertEqual(len(rec), 9)                 # the '|' did not add a field
        self.assertEqual((dec(rec[6]), dec(rec[7])), (nasty, nasty))

    def test_encode_record_directly(self):
        inc = self.s.get_incident(self.iid)
        self.assertEqual(encode_record(inc).split(SEP)[5], "ACTIVE")




    # errors
    def test_unknown_user_gets_error(self):
        self.assertEqual(self.ask("Nobody", 8), ["ERROR|8|Not_Registered"])

    def test_malformed_request_gets_error(self):
        self.assertEqual(self.raw(build("GET_ACTIVE_ALERTS", 9) + b"\n"),
                         ["ERROR|9|Malformed_Message"])

    def test_wrong_message_type_gets_error(self):
        self.assertEqual(self.raw(build("HELLO", 5, "Alice") + b"\n"),
                         ["ERROR|5|Malformed_Message"])

    def test_empty_connection_does_not_crash_server(self):
        socket.create_connection(("127.0.0.1", self.server.port), timeout=5).close()
        time.sleep(0.2)
        self.assertEqual(self.ask()[0], "ACTIVE_ALERTS|7|1")

    # TCP boundary handling (report item)
    def test_request_split_across_two_sends(self):
        payload = build("GET_ACTIVE_ALERTS", 7, "Alice") + b"\n"
        self.assertEqual(self.raw(payload, split_at=6)[0], "ACTIVE_ALERTS|7|1")

    def test_request_without_newline_is_still_processed(self):
        payload = build("GET_ACTIVE_ALERTS", 7, "Alice")
        self.assertEqual(self.raw(payload, half_close=True)[0], "ACTIVE_ALERTS|7|1")

    def test_oversized_request_is_refused_with_error(self):
        lines = self.raw(b"A" * (MAX_REQUEST + 50_000))
        self.assertEqual(lines, ["ERROR|0|Malformed_Message"])

    def test_silent_client_times_out_with_error(self):
        with mock.patch.object(tcp_handler, "CLIENT_TIMEOUT", 0.3):
            with socket.create_connection(("127.0.0.1", self.server.port), timeout=5) as c:
                self.assertEqual(c.recv(4096), b"ERROR|0|Malformed_Message\n")

    def test_ten_simultaneous_connections(self):
        results, lock = [], threading.Lock()

        def worker():
            r = self.ask()[0]
            with lock:
                results.append(r)

        threads = [threading.Thread(target=worker) for _ in range(10)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(results, ["ACTIVE_ALERTS|7|1"] * 10)


class StatusReportTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.s = SQLiteStorage(os.path.join(self.tmp, "test.db"))
        self.s.add_user("Alice", "SUBSCRIBER", "127.0.0.1", 5001, 6001)
        self.s.add_user("Security", "PUBLISHER", "127.0.0.1", 5002, 6100)
        self.iid = self.s.create_incident("Security", "FIRE", "HALL", "CRITICAL", "t", "d", None)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def report(self, *fields):
        """fields are the 4 protocol fields: RQ#, Incident_ID, Name, Status."""
        msg_type, rest = parse(status_report.process(self.s, [str(f) for f in fields]))
        return msg_type, rest

    def test_success_is_recorded(self):
        self.assertEqual(self.report(91, self.iid, "Alice", "SAFE"), ("STATUS_RECORDED", ["91"]))
        self.assertEqual(self.s.get_status_report(self.iid, "Alice"), "SAFE")

    def test_latest_report_wins(self):
        self.report(91, self.iid, "Alice", "NEED_HELP")
        self.report(92, self.iid, "Alice", "SAFE")
        self.assertEqual(self.s.get_status_report(self.iid, "Alice"), "SAFE")

    def test_wrong_field_count(self):
        self.assertEqual(self.report(91, self.iid, "Alice"),
                         ("STATUS_REJECTED", ["91", config.Malformed_Message]))

    def test_no_fields_at_all(self):
        msg_type, rest = parse(status_report.process(self.s, []))
        self.assertEqual((msg_type, rest), ("STATUS_REJECTED", ["0", config.Malformed_Message]))

    def test_unregistered_name(self):
        self.assertEqual(self.report(91, self.iid, "Ghost", "SAFE")[1][1], config.Not_Registered)

    def test_publisher_only_is_refused(self):
        self.assertEqual(self.report(91, self.iid, "Security", "SAFE")[1][1],
                         config.Unauthorized_Role)

    def test_bad_status_value(self):
        self.assertEqual(self.report(91, self.iid, "Alice", "HAPPY")[1][1], config.Invalid_Status)

    def test_unknown_incident(self):
        self.assertEqual(self.report(91, "INC999", "Alice", "SAFE")[1][1], config.Unknown_Incident)

    def test_closed_incident(self):
        self.s.close_incident(self.iid, "done")
        self.assertEqual(self.report(91, self.iid, "Alice", "SAFE")[1][1], config.Incident_Closed)
        self.assertIsNone(self.s.get_status_report(self.iid, "Alice"))


if __name__ == "__main__":
    unittest.main()
