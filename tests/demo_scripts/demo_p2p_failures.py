import os
import socket
import sys
import threading
import time
import zlib

#Member D

# Make sure imports work when running this script directly
REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path: #check if REPO_ROOT is in sys.path
    sys.path.insert(0, REPO_ROOT) #insert REPO_ROOT into sys.path

from client.tcp_file_server import TCPFileServer, recv_line #import TCPFileServer and recv_line
from common.protocol import build, dec, enc, parse #match protocol framing in tcp_downloader.py

SHARED_DIR = os.path.join(REPO_ROOT, "shared_files") #define shared directory


def recv_exact(sock, num_bytes):
    data = bytearray()
    while len(data) < num_bytes:
        chunk = sock.recv(min(4096, num_bytes - len(data))) #receive data
        if not chunk: #check if chunk is empty
            break
        data.extend(chunk) #extend data
    return bytes(data) #return data


def download_attachment(host, port, rq_num, subscriber_name, incident_id, file_name): #download attachment
    print(f"[{subscriber_name}] Connecting to publisher at {host}:{port}...") #print subscriber name and port
    try:
        sock = socket.create_connection((host, port), timeout=5.0) #create connection
    except ConnectionRefusedError:
        print(f"[{subscriber_name}] FAILED: Could not connect (publisher offline)") #print connection refused error
        return

    try:
        req = build("GET_ATTACHMENT", rq_num, subscriber_name, incident_id, enc(file_name)) + b"\n" #build protocol request
        sock.sendall(req) #send request
        print(f"[{subscriber_name}] Sent: {req.decode('utf-8').strip()}") #print request

        header = recv_line(sock) #receive header
        print(f"[{subscriber_name}] Received header: {header}") #print header
        msg_type, parts = parse(header.encode("utf-8")) #parse protocol header

        if msg_type == "ATTACH_ERROR" and len(parts) == 4: #check if ATTACH_ERROR
            print(f"[{subscriber_name}] Server refused download: {dec(parts[3])}") #print server refused download
            return

        if msg_type != "ATTACH_DATA" or len(parts) != 5: #check if ATTACH_DATA
            print(f"[{subscriber_name}] Unexpected response from publisher") #print unexpected response from publisher
            return

        resp_rq, resp_inc, resp_file_enc, size_str, expected_crc = parts #unpack parsed header fields
        file_size = int(size_str)

        data = recv_exact(sock, file_size) #receive data
        if len(data) < file_size: #check if data is less than file size
            print(
                f"[{subscriber_name}] FAILED: Truncated transfer "
                f"(received {len(data)} of {file_size} bytes)"
            )
            return

        actual_crc = f"{zlib.crc32(data) & 0xFFFFFFFF:08X}" #calculate CRC32
        if actual_crc != expected_crc: #check if actual CRC32 matches expected CRC32
            err = build("ATTACH_ERROR", resp_rq, resp_inc, resp_file_enc, "Checksum_Mismatch") + b"\n" #build protocol error
            sock.sendall(err) #send error
            print(
                f"[{subscriber_name}] FAILED: Checksum mismatch " #print checksum mismatch
                f"(expected {expected_crc}, got {actual_crc}) -> Sent: {err.decode('utf-8').strip()}"
            )
            return

        ok = build("ATTACH_OK", resp_rq, resp_inc, resp_file_enc) + b"\n" #build protocol ok response
        sock.sendall(ok)
        print(
            f"[{subscriber_name}] SUCCESS: Downloaded {len(data)} bytes " #print success
            f"(CRC32={actual_crc}) -> Sent: {ok.decode('utf-8').strip()}"
        )
    finally:
        sock.close() #close socket


def banner(title): #define banner
    print("\n" + "=" * 65) #print banner
    print(title) #print title
    print("=" * 65) #print banner


def main(): #define main
    server = TCPFileServer(host="127.0.0.1", port=6100, shared_dir=SHARED_DIR) #create server
    server.start() #start server
    server.register_attachment("INC102", "evacuation_map.pdf") #register attachment

    try:
        # 1. Concurrent downloads
        banner("DEMO 1: Concurrent Downloads (3 subscribers at the same time)") #print banner
        names = ["Alice", "Bob", "Charlie"]
        threads = []
        for idx, name in enumerate(names, start=1): #loop through names
            t = threading.Thread(
                target=download_attachment, #set target to download_attachment
                args=("127.0.0.1", server.port, idx, name, "INC102", "evacuation_map.pdf"), #set arguments
            )
            threads.append(t) #add thread to list
            t.start() #start thread
        for t in threads: #loop through threads
            t.join()
        time.sleep(0.15)

        # 2. Missing file on disk
        banner("DEMO 2: Missing File on Publisher") #print banner
        server.register_attachment("INC103", "missing_map.pdf") #register attachment with missing file on publisher
        download_attachment("127.0.0.1", server.port, 10, "Alice", "INC103", "missing_map.pdf") #download attachment with missing file on publisher
        time.sleep(0.15) #wait for 0.15 seconds

        # 3. Publisher offline
        banner("DEMO 3: Publisher Offline") #print banner
        offline_port = server.port #get port
        server.stop() #stop server
        download_attachment("127.0.0.1", offline_port, 20, "Bob", "INC102", "evacuation_map.pdf") #download attachment with publisher offline

        # Restart publisher for the remaining failure demos
        server = TCPFileServer(host="127.0.0.1", port=6100, shared_dir=SHARED_DIR) #create server
        server.start() #start server
        server.register_attachment("INC102", "evacuation_map.pdf") #register attachment

        # 4. Corrupted checksum
        banner("DEMO 4: Corrupted Checksum") #print banner
        server.corrupt_checksum = True #corrupt checksum
        download_attachment("127.0.0.1", server.port, 30, "Alice", "INC102", "evacuation_map.pdf") #download attachment with corrupted checksum
        server.corrupt_checksum = False #reset checksum
        time.sleep(0.15) #wait for 0.15 seconds

        # 5. Truncated transfer
        banner("DEMO 5: Truncated Transfer") #print banner
        server.truncate_transfer = True #truncate transfer
        download_attachment("127.0.0.1", server.port, 40, "Charlie", "INC102", "evacuation_map.pdf") #download attachment with truncated transfer
        server.truncate_transfer = False #reset truncate transfer
        time.sleep(0.15) #wait for 0.15 seconds

    finally:
        server.stop()

    print("\nAll P2P demo scenarios completed.")


if __name__ == "__main__":
    main()