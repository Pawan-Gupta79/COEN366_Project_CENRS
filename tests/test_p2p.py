import os
import socket
import threading
import unittest
import zlib

from client.tcp_file_server import TCPFileServer, compute_crc32, recv_line

SHARED_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "shared_files"))


def recv_exact(sock, num_bytes):
    # Read up to num_bytes from TCP socket (stops early if server disconnects)
    data = bytearray()
    while len(data) < num_bytes:
        chunk = sock.recv(min(4096, num_bytes - len(data)))
        if not chunk:
            break
        data.extend(chunk)
    return bytes(data)


def mock_download(host, port, rq_num, subscriber_name, incident_id, file_name):
    # Simulates a subscriber downloading one attachment over TCP
    sock = socket.create_connection((host, port), timeout=5.0)
    try:
        req = f"GET_ATTACHMENT {rq_num} {subscriber_name} {incident_id} {file_name}\n"
        sock.sendall(req.encode("utf-8"))

        header = recv_line(sock)
        parts = header.split()

        if parts and parts[0] == "ATTACH_ERROR":
            return {"status": "server_error", "header": header, "reason": parts[4]}

        if len(parts) != 6 or parts[0] != "ATTACH_DATA":
            return {"status": "bad_header", "header": header}

        _, resp_rq, resp_inc, resp_file, size_str, expected_crc = parts
        file_size = int(size_str)

        data = recv_exact(sock, file_size)
        if len(data) < file_size:
            return {
                "status": "truncated",
                "expected_size": file_size,
                "received_size": len(data),
            }

        actual_crc = f"{zlib.crc32(data) & 0xFFFFFFFF:08X}"
        if actual_crc != expected_crc:
            err = f"ATTACH_ERROR {resp_rq} {resp_inc} {resp_file} Checksum_Mismatch\n"
            sock.sendall(err.encode("utf-8"))
            return {
                "status": "checksum_mismatch",
                "expected_crc": expected_crc,
                "actual_crc": actual_crc,
            }

        ok = f"ATTACH_OK {resp_rq} {resp_inc} {resp_file}\n"
        sock.sendall(ok.encode("utf-8"))
        return {
            "status": "ok",
            "data": data,
            "checksum": actual_crc,
            "file_size": file_size,
        }
    finally:
        sock.close()


class TestTCPFileServer(unittest.TestCase):
    def setUp(self):
        self.server = TCPFileServer(host="127.0.0.1", port=0, shared_dir=SHARED_DIR)
        self.server.start()
        self.server.register_attachment("INC102", "evacuation_map.pdf")

    def tearDown(self):
        self.server.stop()

    def test_happy_path_download(self):
        expected_path = os.path.join(SHARED_DIR, "evacuation_map.pdf")
        expected_crc = compute_crc32(expected_path)
        with open(expected_path, "rb") as f:
            expected_bytes = f.read()

        result = mock_download(
            "127.0.0.1", self.server.port, 1, "Alice", "INC102", "evacuation_map.pdf"
        )

        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["file_size"], len(expected_bytes))
        self.assertEqual(result["checksum"], expected_crc)
        self.assertEqual(result["data"], expected_bytes)

    def test_concurrent_downloads(self):
        expected_crc = compute_crc32(os.path.join(SHARED_DIR, "evacuation_map.pdf"))
        num_clients = 5
        results = [None] * num_clients
        errors = []

        def worker(idx):
            try:
                results[idx] = mock_download(
                    "127.0.0.1",
                    self.server.port,
                    10 + idx,
                    f"Subscriber_{idx}",
                    "INC102",
                    "evacuation_map.pdf",
                )
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(num_clients)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10.0)

        self.assertEqual(errors, [])
        for res in results:
            self.assertIsNotNone(res)
            self.assertEqual(res["status"], "ok")
            self.assertEqual(res["checksum"], expected_crc)

    def test_unknown_and_closed_incident(self):
        res1 = mock_download(
            "127.0.0.1", self.server.port, 20, "Bob", "INC999", "evacuation_map.pdf"
        )
        self.assertEqual(res1["status"], "server_error")
        self.assertEqual(res1["reason"], "Unknown_Incident")

        # Closing an incident removes its attachment
        self.server.remove_attachment("INC102")
        res2 = mock_download(
            "127.0.0.1", self.server.port, 21, "Bob", "INC102", "evacuation_map.pdf"
        )
        self.assertEqual(res2["status"], "server_error")
        self.assertEqual(res2["reason"], "Unknown_Incident")

    def test_filename_mismatch(self):
        result = mock_download(
            "127.0.0.1", self.server.port, 22, "Bob", "INC102", "floor_plan.txt"
        )
        self.assertEqual(result["status"], "server_error")
        self.assertEqual(result["reason"], "File_Mismatch")

    def test_missing_file_on_disk(self):
        self.server.register_attachment("INC103", "does_not_exist.pdf")
        result = mock_download(
            "127.0.0.1", self.server.port, 23, "Bob", "INC103", "does_not_exist.pdf"
        )
        self.assertEqual(result["status"], "server_error")
        self.assertEqual(result["reason"], "File_Not_Found")

    def test_path_traversal_rejected(self):
        result = mock_download(
            "127.0.0.1", self.server.port, 24, "Eve", "INC102", "../README.md"
        )
        self.assertEqual(result["status"], "server_error")
        self.assertEqual(result["reason"], "Invalid_File_Name")

    def test_malformed_request(self):
        sock = socket.create_connection(("127.0.0.1", self.server.port), timeout=5.0)
        try:
            sock.sendall(b"BAD_COMMAND 25\n")
            reply = recv_line(sock)
        finally:
            sock.close()

        self.assertEqual(reply, "ATTACH_ERROR 25 NONE NONE Malformed_Request")

    def test_register_ignores_none_and_empty(self):
        self.server.register_attachment("INC200", None)
        self.server.register_attachment("INC201", "")
        self.server.register_attachment("INC202", "NONE")
        self.assertNotIn("INC200", self.server.attachments)
        self.assertNotIn("INC201", self.server.attachments)
        self.assertNotIn("INC202", self.server.attachments)

    def test_publisher_offline(self):
        port = self.server.port
        self.server.stop()

        with self.assertRaises(ConnectionRefusedError):
            mock_download("127.0.0.1", port, 30, "Alice", "INC102", "evacuation_map.pdf")

    def test_corrupted_checksum(self):
        self.server.corrupt_checksum = True
        result = mock_download(
            "127.0.0.1", self.server.port, 31, "Alice", "INC102", "evacuation_map.pdf"
        )
        self.assertEqual(result["status"], "checksum_mismatch")
        self.assertNotEqual(result["expected_crc"], result["actual_crc"])

    def test_truncated_transfer(self):
        self.server.truncate_transfer = True
        result = mock_download(
            "127.0.0.1", self.server.port, 32, "Alice", "INC102", "evacuation_map.pdf"
        )
        self.assertEqual(result["status"], "truncated")
        self.assertLess(result["received_size"], result["expected_size"])


if __name__ == "__main__":
    unittest.main()
