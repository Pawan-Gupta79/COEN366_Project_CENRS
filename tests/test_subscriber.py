"""Test the subscriber using local UDP and TCP sockets.

Small server or publisher to check alert acknowledgments,
file transfers, and active alert sync while the team integrates its parts.
"""

import logging
import socket
import tempfile
import unittest
from pathlib import Path
from threading import Thread
from types import SimpleNamespace

from client.main import Subscriber
from client.state import AlertState
from client.tcp_downloader import download
from client.udp_listener import UDPListener
from common.protocol import build, checksum, parse


LOG = logging.getLogger("subscriber_tests")


class SubscriberTests(unittest.TestCase):
    def test_duplicate_alert_is_acknowledged_again(self):
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as server:
            server.bind(("127.0.0.1", 0))
            server.settimeout(2)
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            sock.bind(("127.0.0.1", 0))
            state = AlertState()
            client = UDPListener(sock, server.getsockname(), "Alice", state, LOG, True)
            client.start()
            try:
                data = build(
                    "ALERT", 83, "INC102", 1, "FIRE", "HALL",
                    "CRITICAL", "Fire%20alarm", "Leave%20now", "map.pdf",
                )

                # The client drops the first ACK. The next two messages are
                # retries of the same alert and should both get an ACK.
                server.sendto(data, sock.getsockname())
                server.sendto(data, sock.getsockname())
                server.sendto(data, sock.getsockname())

                expected = build("ALERT_ACK", 83, "INC102", 1, "Alice")
                self.assertEqual(server.recv(4096), expected)
                self.assertEqual(server.recv(4096), expected)
                self.assertEqual(state.listing()["INC102"]["title"], "Fire alarm")
                self.assertFalse(state.receive("INC102", 1, {"title": "Duplicate"}))

                clear = build("ALL_CLEAR", 84, "INC102", 2, "Building%20reopened")
                server.sendto(clear, sock.getsockname())
                self.assertEqual(
                    server.recv(4096), build("ALERT_ACK", 84, "INC102", 2, "Alice")
                )
                self.assertEqual(state.listing(), {})
            finally:
                client.close()

    def test_file_transfer(self):
        # Include a newline in the binary data to check that the client
        # reads the file by byte count once it has read the header.
        payload = b"\x00\nPDF\xff|" * 10000

        for case in ("valid", "corrupt", "short"):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as folder:
                contents = payload[:-10] if case == "short" else payload
                digest = "00000000" if case == "corrupt" else checksum(payload)
                header = build("ATTACH_DATA", 4, "INC102", "map%20one.pdf", len(payload), digest)
                expected = "Checksum_Mismatch" if case == "corrupt" else "Transfer_Incomplete"
                received = []

                def request_peer(address):
                    path = Path(folder) / "INC102" / "map one.pdf"
                    if case == "valid":
                        saved = download(
                            address, "4", "Alice", "INC102", "map one.pdf", folder, LOG
                        )
                        self.assertEqual(saved.read_bytes(), payload)
                    else:
                        with self.assertRaisesRegex(ValueError, expected):
                            download(
                                address, "4", "Alice", "INC102", "map one.pdf", folder, LOG
                            )
                        self.assertFalse(path.exists())

                def publisher(sock):
                    with sock.makefile("rb") as stream:
                        received.append(parse(stream.readline()))
                        sock.sendall(header + b"\n" + contents)

                        # End the file stream while keeping the connection
                        # open to receive the subscriber's result.
                        sock.shutdown(socket.SHUT_WR)
                        received.append(parse(stream.readline()))

                self.run_peer(publisher, request_peer)
                self.assertEqual(
                    received[0],
                    ("GET_ATTACHMENT", ["4", "Alice", "INC102", "map%20one.pdf"]),
                )
                self.assertEqual(
                    received[1][0], "ATTACH_OK" if case == "valid" else "ATTACH_ERROR"
                )
                if case != "valid":
                    self.assertEqual(received[1][1][-1], expected)

    def test_sync_loads_records_and_removes_expired_entries(self):
        def sync_server(sock):
            with sock.makefile("rb") as stream:
                message, fields = parse(stream.readline())
                self.assertEqual((message, fields), ("GET_ACTIVE_ALERTS", ["1", "Alice"]))
                sock.sendall(
                    b"ACTIVE_ALERTS|1|1\n"
                    b"INCIDENT|INC102|2|FIRE|HALL|CRITICAL|ACTIVE|Fire%20alarm|Leave|map.pdf\n"
                )

        def sync_client(address):
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
                sock.bind(("127.0.0.1", 0))
                args = SimpleNamespace(
                    name="Alice", server_tcp_port=address[1], drop_first_ack=False
                )
                client = Subscriber(args, sock, address, "127.0.0.1", LOG)

                # Start with an incident that is missing from the server's
                # list and check that sync removes it from the active alerts.
                client.state.receive("INC101", 1, {"title": "Old incident"})
                client.sync()
                self.assertNotIn("INC101", client.state.listing())
                self.assertEqual(client.state.listing()["INC102"]["version"], 2)

        self.run_peer(sync_server, sync_client)

    def run_peer(self, handler, client):
        errors = []
        with socket.create_server(("127.0.0.1", 0)) as listener:
            listener.settimeout(6)

            def serve():
                try:
                    connection, _ = listener.accept()
                    with connection:
                        connection.settimeout(6)
                        handler(connection)
                except (OSError, ValueError, AssertionError) as error:
                    errors.append(error)

            thread = Thread(target=serve)
            thread.start()
            try:
                client(listener.getsockname())
            finally:
                thread.join()

            # Report assertions from the server thread in the test result.
            if errors:
                raise errors[0]