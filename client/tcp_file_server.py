import os 
import socket
import threading
import zlib 

CHUNK_SIZE = 4096 #read 4KB buffer at a time

def compute_crc32(file_path): #compute CRC32 for a file, used for error checking
    crc = 0
    with open(file_path, "rb") as f:#open file in binary read mode
        while True:#read file in chunks
            chunk = f.read(CHUNK_SIZE)
            if not chunk: #if chunk is empty, break
                break
            crc = zlib.crc32(chunk, crc) #compute CRC32
    return f"{crc & 0xFFFFFFFF:08X}"#return CRC32 as 8-digit hex string


def recv_line(sock, max_bytes=4096): #receive a line from the socket
    buf = bytearray() #allocate buffer for incoming data
    while len(buf) < max_bytes: #read one byte at a time until max_bytes is reached
        chunk = sock.recv(1) #receive one byte from the socket
        if not chunk: #if chunk is empty, break
            break
        if chunk == b"\n": #if chunk is newline, decode and return
            return buf.decode("utf-8", errors="replace").strip()
        buf.extend(chunk) #append chunk to buffer
    return buf.decode("utf-8", errors="replace").strip() #decode and return

class TCPFileServer: #TCP File Server
    def __init__(self, host= "0.0.0.0", port = 6100,
    shared_dir = "shared_files"): #initialize server
        self.host = host #host
        self.port = port #port
        self.shared_dir = shared_dir #shared directory
        os.makedirs(self.shared_dir, exist_ok=True)
        self.server_socket = None
        self.running = False
        self.accept_thread = None
        self.attachments = {} # maps Incident_ID -> File_Name
        self.lock = threading.Lock()
        self.corrupt_checksum = False
        self.truncate_transfer = False

    def register_attachment(self, incident_id, file_name):
        if not file_name or file_name.upper() == "NONE":
            return
        with self.lock:
            self.attachments[incident_id] = file_name

    def remove_attachment(self, incident_id):
        with self.lock:
            self.attachments.pop(incident_id, None)

    def start(self):
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_socket.bind((self.host, self.port))
        self.port = self.server_socket.getsockname()[1]
        self.server_socket.listen(10)
        self.server_socket.settimeout(1.0)

        self.running = True
        self.accept_thread = threading.Thread(target=self._accept_loop, daemon=True)
        self.accept_thread.start()
        print(f"[TCP File Server] Listening on {self.host}:{self.port}")

    def stop(self):
        self.running = False
        if self.server_socket:
            try:
                self.server_socket.close()
            except OSError:
                pass
        if self.accept_thread and self.accept_thread.is_alive():
            self.accept_thread.join(timeout=2.0)
        print("[TCP File Server] Stopped")

    def _accept_loop(self):
        while self.running:
            try:
                conn, addr = self.server_socket.accept()
            except socket.timeout:
                continue
            except OSError:
                break

            # spawn one thread per subscriber download
            t = threading.Thread(target=self._handle_client, args=(conn, addr), daemon=True)
            t.start()

    def _send_error(self, conn, rq_num, incident_id, file_name, reason):
        msg = f"ATTACH_ERROR {rq_num} {incident_id} {file_name} {reason}\n"
        conn.sendall(msg.encode("utf-8"))
        print(f"[TCP File Server] Sent: {msg.strip()}")

    def _handle_client(self, conn, addr):
        conn.settimeout(15.0)
        try:
            request = recv_line(conn)
            if not request:
                return
            print(f"[TCP File Server] Received from {addr}: {request}")

            parts = request.split()
            if len(parts) != 5 or parts[0] != "GET_ATTACHMENT":
                rq = parts[1] if len(parts) > 1 else "0"
                self._send_error(conn, rq, "NONE", "NONE", "Malformed_Request")
                return

            _, rq_num, subscriber_name, incident_id, file_name = parts

            # reject path traversal attempts like ../secret.txt
            safe_name = os.path.basename(file_name)
            if safe_name != file_name or ".." in file_name:
                self._send_error(conn, rq_num, incident_id, file_name, "Invalid_File_Name")
                return

            with self.lock:
                expected_file = self.attachments.get(incident_id)

            if expected_file is None:
                self._send_error(conn, rq_num, incident_id, file_name, "Unknown_Incident")
                return

            if expected_file != file_name:
                self._send_error(conn, rq_num, incident_id, file_name, "File_Mismatch")
                return

            # make sure file exists inside shared_dir
            file_path = os.path.join(self.shared_dir, safe_name)
            if not os.path.isfile(file_path):
                self._send_error(conn, rq_num, incident_id, file_name, "File_Not_Found")
                return

            file_size = os.path.getsize(file_path)
            checksum = compute_crc32(file_path)
            if self.corrupt_checksum:
                checksum = "00000000" if checksum != "00000000" else "FFFFFFFF"

            # send header then raw file bytes
            header = f"ATTACH_DATA {rq_num} {incident_id} {file_name} {file_size} {checksum}\n"
            conn.sendall(header.encode("utf-8"))
            print(f"[TCP File Server] Sending {file_name} ({file_size} bytes, CRC32={checksum}) to {subscriber_name}")

            bytes_left = file_size // 2 if self.truncate_transfer else file_size
            with open(file_path, "rb") as f:
                while bytes_left > 0:
                    chunk = f.read(min(CHUNK_SIZE, bytes_left))
                    if not chunk:
                        break
                    conn.sendall(chunk)
                    bytes_left -= len(chunk)

            if self.truncate_transfer:
                print(f"[TCP File Server] Simulating truncated transfer for {subscriber_name}")
                return

            # wait for ATTACH_OK or ATTACH_ERROR from subscriber
            reply = recv_line(conn)
            if reply:
                print(f"[TCP File Server] Reply from {subscriber_name}: {reply}")
            else:
                print(f"[TCP File Server] {subscriber_name} disconnected before confirmation")

        except socket.timeout:
            print(f"[TCP File Server] Connection timed out with {addr}")
        except OSError as e:
            print(f"[TCP File Server] Transfer error with {addr}: {e}")
        finally:
            conn.close()