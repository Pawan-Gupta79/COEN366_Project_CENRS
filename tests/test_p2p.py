import os
import socket
import sys
import threading
import unittest
import zlib

# Ensure repo root is on sys.path when running tests/test_p2p.py directly
REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

#Member D

from client.tcp_file_server import TCPFileServer, compute_crc32, recv_line
from common.protocol import build, dec, enc, parse #match protocol framing in tcp_downloader.py

SHARED_DIR = os.path.join(REPO_ROOT, "shared_files") #path to shared files


def recv_exact(sock, num_bytes): #receive exact number of bytes
    # Read up to num_bytes from TCP socket (stops early if server disconnects)
    data = bytearray() #create byte array
    while len(data) < num_bytes: #while data is less than num_bytes
        chunk = sock.recv(min(4096, num_bytes - len(data))) #receive chunk of file
        if not chunk: #if chunk is empty
            break #break
        data.extend(chunk) #extend data with chunk
    return bytes(data) #return data


def mock_download(host, port, rq_num, subscriber_name, incident_id, file_name): #mock download function
    # Simulates a subscriber downloading one attachment over TCP
    sock = socket.create_connection((host, port), timeout=5.0) #create connection to server
    try:
        req = build("GET_ATTACHMENT", rq_num, subscriber_name, incident_id, enc(file_name)) + b"\n" #build protocol request
        sock.sendall(req)

        header = recv_line(sock) #receive header from server
        msg_type, parts = parse(header.encode("utf-8")) #parse protocol header

        if msg_type == "ATTACH_ERROR" and len(parts) == 4: #if error message
            return {"status": "server_error", "header": header, "reason": dec(parts[3])} #return error message

        if msg_type != "ATTACH_DATA" or len(parts) != 5: #if request is not valid
            return {"status": "bad_header", "header": header} #return bad header

        resp_rq, resp_inc, resp_file_enc, size_str, expected_crc = parts #unpack parsed header fields
        file_size = int(size_str) #convert file size to integer

        data = recv_exact(sock, file_size) #receive exact number of bytes
        if len(data) < file_size: #if data is less than file size
            return {
                "status": "truncated", #truncated message
                "expected_size": file_size, #expected size
                "received_size": len(data), #received size
            }

        actual_crc = f"{zlib.crc32(data) & 0xFFFFFFFF:08X}" #compute CRC32
        if actual_crc != expected_crc: #if CRC32 does not match
            err = build("ATTACH_ERROR", resp_rq, resp_inc, resp_file_enc, "Checksum_Mismatch") + b"\n" #build protocol error
            sock.sendall(err) #send error message
            return {
                "status": "checksum_mismatch", #checksum mismatch
                "expected_crc": expected_crc, #expected CRC32
                "actual_crc": actual_crc, #actual CRC32
            }

        ok = build("ATTACH_OK", resp_rq, resp_inc, resp_file_enc) + b"\n" #build protocol ok message
        sock.sendall(ok) #send ok message
        return {
            "status": "ok", #ok
            "data": data, #data
            "checksum": actual_crc, #CRC32
            "file_size": file_size, #file size
        }
    finally:
        sock.close() #close socket


class TestTCPFileServer(unittest.TestCase): #test TCP file server
    def setUp(self): 
        self.server = TCPFileServer(host="127.0.0.1", port=0, shared_dir=SHARED_DIR) #create TCP file server
        self.server.start() #start TCP file server
        self.server.register_attachment("INC102", "evacuation_map.pdf") #register attachment

    def tearDown(self):
        self.server.stop() #stop TCP file server

    def test_happy_path_download(self):
        expected_path = os.path.join(SHARED_DIR, "evacuation_map.pdf") #path to expected file
        expected_crc = compute_crc32(expected_path) #compute CRC32
        with open(expected_path, "rb") as f: #open expected file
            expected_bytes = f.read() #read expected file

        result = mock_download(
            "127.0.0.1", self.server.port, 1, "Alice", "INC102", "evacuation_map.pdf"
        ) #mock download

        self.assertEqual(result["status"], "ok") #check status
        self.assertEqual(result["file_size"], len(expected_bytes)) #check file size
        self.assertEqual(result["checksum"], expected_crc) #check CRC32
        self.assertEqual(result["data"], expected_bytes) #check data

    def test_concurrent_downloads(self):
        expected_crc = compute_crc32(os.path.join(SHARED_DIR, "evacuation_map.pdf")) #compute CRC32
        num_clients = 5 #number of clients
        results = [None] * num_clients #results
        errors = []

        def worker(idx): #worker function
            try: #try
                results[idx] = mock_download( #mock download
                    "127.0.0.1", #host
                    self.server.port, #port
                    10 + idx, #request number
                    f"Subscriber_{idx}", #subscriber name
                    "INC102", #incident id
                    "evacuation_map.pdf", #file name
                )
            except Exception as e: #exception handling
                errors.append(e) #append error to errors list

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(num_clients)] #create threads
        for t in threads: #for each thread
            t.start() #start thread
        for t in threads: #for each thread
            t.join(timeout=10.0) #wait for thread to finish

        self.assertEqual(errors, []) #check if there are no errors
        for res in results: #for each result
            self.assertIsNotNone(res) #check if result is not None
            self.assertEqual(res["status"], "ok") #check status
            self.assertEqual(res["checksum"], expected_crc) #check CRC32

    def test_unknown_and_closed_incident(self): #test unknown and closed incident
        res1 = mock_download(
            "127.0.0.1", self.server.port, 20, "Bob", "INC999", "evacuation_map.pdf" # mock download with unknown incident
        )
        self.assertEqual(res1["status"], "server_error") #check status
        self.assertEqual(res1["reason"], "Unknown_Incident") #check reason

        # Closing an incident removes its attachment
        self.server.remove_attachment("INC102") #remove attachment
        res2 = mock_download( #mock download
            "127.0.0.1", self.server.port, 21, "Bob", "INC102", "evacuation_map.pdf" # mock download with closed incident
        )
        self.assertEqual(res2["status"], "server_error") #check status
        self.assertEqual(res2["reason"], "Unknown_Incident") #check reason

    def test_filename_mismatch(self): #test filename mismatch
        result = mock_download(
            "127.0.0.1", self.server.port, 22, "Bob", "INC102", "floor_plan.txt" # mock download with filename mismatch
        )
        self.assertEqual(result["status"], "server_error") #check status
        self.assertEqual(result["reason"], "File_Mismatch") #check reason

    def test_missing_file_on_disk(self): #test missing file on disk
        self.server.register_attachment("INC103", "does_not_exist.pdf") #register attachment
        result = mock_download(
            "127.0.0.1", self.server.port, 23, "Bob", "INC103", "does_not_exist.pdf" # mock download with missing file on disk
        )
        self.assertEqual(result["status"], "server_error") #check status
        self.assertEqual(result["reason"], "File_Not_Found") #check reason

    def test_path_traversal_rejected(self): #test path traversal
        result = mock_download(
            "127.0.0.1", self.server.port, 24, "Eve", "INC102", "../README.md" # mock download with path traversal
        )
        self.assertEqual(result["status"], "server_error") #check status
        self.assertEqual(result["reason"], "Invalid_File_Name") #check reason

    def test_malformed_request(self): #test malformed request
        sock = socket.create_connection(("127.0.0.1", self.server.port), timeout=5.0) #create connection
        try: #try
            sock.sendall(build("BAD_COMMAND", 25) + b"\n") #send malformed protocol command
            reply = recv_line(sock) #receive reply
        finally: #finally
            sock.close() #close socket

        msg_type, fields = parse(reply.encode("utf-8")) #parse protocol error reply
        self.assertEqual(msg_type, "ATTACH_ERROR") #check message type
        self.assertEqual(fields, ["25", "NONE", "NONE", "Malformed_Request"]) #check error fields

    def test_register_ignores_none_and_empty(self): #test register ignores none and empty
        self.server.register_attachment("INC200", None) #register attachment with none
        self.server.register_attachment("INC201", "") #register attachment with empty string
        self.server.register_attachment("INC202", "NONE") #register attachment with NONE
        self.assertNotIn("INC200", self.server.attachments) #check if attachment is not in server
        self.assertNotIn("INC201", self.server.attachments) #check if attachment is not in server
        self.assertNotIn("INC202", self.server.attachments) #check if attachment is not in server

    def test_publisher_offline(self): #test publisher offline
        port = self.server.port #get port
        self.server.stop() #stop server

        with self.assertRaises(ConnectionRefusedError): #test connection refused error
            mock_download("127.0.0.1", port, 30, "Alice", "INC102", "evacuation_map.pdf")

    def test_corrupted_checksum(self): #test corrupted checksum
        self.server.corrupt_checksum = True #set corrupt checksum
        result = mock_download(
            "127.0.0.1", self.server.port, 31, "Alice", "INC102", "evacuation_map.pdf" # mock download with corrupted checksum
        )
        self.assertEqual(result["status"], "checksum_mismatch") #check status
        self.assertNotEqual(result["expected_crc"], result["actual_crc"]) #check CRC32 mismatch

    def test_truncated_transfer(self): #test truncated transfer
        self.server.truncate_transfer = True #set truncated transfer
        result = mock_download(
            "127.0.0.1", self.server.port, 32, "Alice", "INC102", "evacuation_map.pdf" # mock download with truncated transfer
        )
        self.assertEqual(result["status"], "truncated") #check status
        self.assertLess(result["received_size"], result["expected_size"]) #check received size is less than expected size


if __name__ == "__main__":
    unittest.main()