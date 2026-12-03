import os
import socket
import sys
import threading
import time
import zlib

# Make sure imports work when running this script directly
REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from client.tcp_file_server import TCPFileServer, recv_line

SHARED_DIR = os.path.join(REPO_ROOT, "shared_files")


def recv_exact(sock, num_bytes):
    data = bytearray()
    while len(data) < num_bytes:
        chunk = sock.recv(min(4096, num_bytes - len(data)))
        if not chunk:
            break
        data.extend(chunk)
    return bytes(data)


def download_attachment(host, port, rq_num, subscriber_name, incident_id, file_name):
    print(f"[{subscriber_name}] Connecting to publisher at {host}:{port}...")
    try:
        sock = socket.create_connection((host, port), timeout=5.0)
    except ConnectionRefusedError:
        print(f"[{subscriber_name}] FAILED: Could not connect (publisher offline)")
        return

    try:
        req = f"GET_ATTACHMENT {rq_num} {subscriber_name} {incident_id} {file_name}\n"
        sock.sendall(req.encode("utf-8"))
        print(f"[{subscriber_name}] Sent: {req.strip()}")

        header = recv_line(sock)
        print(f"[{subscriber_name}] Received header: {header}")
        parts = header.split()

        if parts and parts[0] == "ATTACH_ERROR":
            print(f"[{subscriber_name}] Server refused download: {parts[4]}")
            return

        if len(parts) != 6 or parts[0] != "ATTACH_DATA":
            print(f"[{subscriber_name}] Unexpected response from publisher")
            return

        _, resp_rq, resp_inc, resp_file, size_str, expected_crc = parts
        file_size = int(size_str)

        data = recv_exact(sock, file_size)
        if len(data) < file_size:
            print(
                f"[{subscriber_name}] FAILED: Truncated transfer "
                f"(received {len(data)} of {file_size} bytes)"
            )
            return

        actual_crc = f"{zlib.crc32(data) & 0xFFFFFFFF:08X}"
        if actual_crc != expected_crc:
            err = f"ATTACH_ERROR {resp_rq} {resp_inc} {resp_file} Checksum_Mismatch\n"
            sock.sendall(err.encode("utf-8"))
            print(
                f"[{subscriber_name}] FAILED: Checksum mismatch "
                f"(expected {expected_crc}, got {actual_crc}) -> Sent: {err.strip()}"
            )
            return

        ok = f"ATTACH_OK {resp_rq} {resp_inc} {resp_file}\n"
        sock.sendall(ok.encode("utf-8"))
        print(
            f"[{subscriber_name}] SUCCESS: Downloaded {len(data)} bytes "
            f"(CRC32={actual_crc}) -> Sent: {ok.strip()}"
        )
    finally:
        sock.close()


def banner(title):
    print("\n" + "=" * 65)
    print(title)
    print("=" * 65)


def main():
    server = TCPFileServer(host="127.0.0.1", port=6100, shared_dir=SHARED_DIR)
    server.start()
    server.register_attachment("INC102", "evacuation_map.pdf")

    try:
        # 1. Concurrent downloads
        banner("DEMO 1: Concurrent Downloads (3 subscribers at the same time)")
        names = ["Alice", "Bob", "Charlie"]
        threads = []
        for idx, name in enumerate(names, start=1):
            t = threading.Thread(
                target=download_attachment,
                args=("127.0.0.1", server.port, idx, name, "INC102", "evacuation_map.pdf"),
            )
            threads.append(t)
            t.start()
        for t in threads:
            t.join()
        time.sleep(0.15)

        # 2. Missing file on disk
        banner("DEMO 2: Missing File on Publisher")
        server.register_attachment("INC103", "missing_map.pdf")
        download_attachment("127.0.0.1", server.port, 10, "Alice", "INC103", "missing_map.pdf")
        time.sleep(0.15)

        # 3. Publisher offline
        banner("DEMO 3: Publisher Offline")
        offline_port = server.port
        server.stop()
        download_attachment("127.0.0.1", offline_port, 20, "Bob", "INC102", "evacuation_map.pdf")

        # Restart publisher for the remaining failure demos
        server = TCPFileServer(host="127.0.0.1", port=6100, shared_dir=SHARED_DIR)
        server.start()
        server.register_attachment("INC102", "evacuation_map.pdf")

        # 4. Corrupted checksum
        banner("DEMO 4: Corrupted Checksum")
        server.corrupt_checksum = True
        download_attachment("127.0.0.1", server.port, 30, "Alice", "INC102", "evacuation_map.pdf")
        server.corrupt_checksum = False
        time.sleep(0.15)

        # 5. Truncated transfer
        banner("DEMO 5: Truncated Transfer")
        server.truncate_transfer = True
        download_attachment("127.0.0.1", server.port, 40, "Charlie", "INC102", "evacuation_map.pdf")
        server.truncate_transfer = False
        time.sleep(0.15)

    finally:
        server.stop()

    print("\nAll P2P demo scenarios completed.")


if __name__ == "__main__":
    main()
