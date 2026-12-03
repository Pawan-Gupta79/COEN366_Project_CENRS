import os 
import socket
import threading
import zlib 

from common.protocol import build, dec, enc, parse #use shared protocol framing and filename encoding

#Member D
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
        self.server_socket = None #socket for incoming connections
        self.running = False #server running flag
        self.accept_thread = None #thread for accepting connections
        self.attachments = {} # maps Incident_ID -> File_Name
        self.lock = threading.Lock() #lock for thread safety
        self.corrupt_checksum = False #corrupt checksum flag for testing protocol
        self.truncate_transfer = False #truncate transfer flag for testing protocol

    def register_attachment(self, incident_id, file_name): #register attachment
        if not file_name or file_name.upper() == "NONE": #if file name is empty or NONE
            return
        with self.lock: #lock for thread safety
            self.attachments[incident_id] = file_name #map incident id to file name

    def remove_attachment(self, incident_id): #remove attachment
        with self.lock: #lock for thread safety
            self.attachments.pop(incident_id, None) #remove attachment

    def start(self): #start server
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM) #create socket IPv4 and TCP
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1) #set socket options allows server to reuse port
        self.server_socket.bind((self.host, self.port)) #bind socket to IP and Port
        self.port = self.server_socket.getsockname()[1] #get port number
        self.server_socket.listen(10) #listen for connections (at most 10 pending connections)
        self.server_socket.settimeout(1.0) #set timeout to 1 second
        self.running = True #set running flag
        self.accept_thread = threading.Thread(target=self._accept_loop, daemon=True) #create accept thread
        self.accept_thread.start() #start accept thread
        print(f"[TCP File Server] Listening on {self.host}:{self.port}") #print listening message

    def stop(self): #stop server
        self.running = False #set running flag to false
        if self.server_socket: #if server socket exists
            try:
                self.server_socket.close() #close server socket
            except OSError:
                pass #ignore if socket is already closed
        if self.accept_thread and self.accept_thread.is_alive(): #if accept thread exists
            self.accept_thread.join(timeout=2.0) #wait for accept thread to finish
        print("[TCP File Server] Stopped")

    def _accept_loop(self): #accept loop
        while self.running: #while server is running
            try:
                conn, addr = self.server_socket.accept() #accept connection
            except socket.timeout:
                continue
            except OSError:
                break

            # spawn one thread per subscriber download
            t = threading.Thread(target=self._handle_client, args=(conn, addr), daemon=True) #spawn a new thread for each client
            t.start() #start the thread

    def _send_error(self, conn, rq_num, incident_id, file_name, reason): #send error message to client
        encoded_name = "NONE" if file_name == "NONE" else enc(file_name) #encode file name to match tcp_downloader identity
        msg = build("ATTACH_ERROR", rq_num, incident_id, encoded_name, reason) + b"\n" #build protocol error message
        conn.sendall(msg) #send error message
        print(f"[TCP File Server] Sent: {msg.decode('utf-8').strip()}") #print error message

    def _handle_client(self, conn, addr): #handle client connection
        conn.settimeout(15.0) #set timeout to 15 seconds
        try:
            request = recv_line(conn) #receive request from client
            if not request: #if no request
                return
            print(f"[TCP File Server] Received from {addr}: {request}") #print request

            try:
                msg_type, parts = parse(request.encode("utf-8")) #parse delimited protocol line
            except ValueError:
                self._send_error(conn, "0", "NONE", "NONE", "Malformed_Request") #send error on invalid framing
                return

            if msg_type != "GET_ATTACHMENT" or len(parts) != 4: #validate command and 4 payload fields
                rq = parts[0] if parts else "0" #get request number
                self._send_error(conn, rq, "NONE", "NONE", "Malformed_Request") #send error message
                return

            rq_num, subscriber_name, incident_id, encoded_file = parts #unpack parsed request fields
            file_name = dec(encoded_file) #decode encoded file name from subscriber

            # reject path traversal attempts like ../secret.txt
            safe_name = os.path.basename(file_name) #get file name
            if safe_name != file_name or ".." in file_name: #if file name is not safe
                self._send_error(conn, rq_num, incident_id, file_name, "Invalid_File_Name") #send error message
                return

            with self.lock: #lock for thread safety
                expected_file = self.attachments.get(incident_id) #get expected file name

            if expected_file is None: #if expected file is None
                self._send_error(conn, rq_num, incident_id, file_name, "Unknown_Incident") #send error message
                return

            if expected_file != file_name: #if expected file does not match file name
                self._send_error(conn, rq_num, incident_id, file_name, "File_Mismatch") #send error message
                return

            # make sure file exists inside shared_dir
            file_path = os.path.join(self.shared_dir, safe_name) #get file path
            if not os.path.isfile(file_path): #if file does not exist
                self._send_error(conn, rq_num, incident_id, file_name, "File_Not_Found") #send error message
                return

            file_size = os.path.getsize(file_path) #get file size
            checksum = compute_crc32(file_path) #compute CRC32
            if self.corrupt_checksum: #if corrupt checksum flag is set
                checksum = "00000000" if checksum != "00000000" else "FFFFFFFF" #corrupt checksum

            # send protocol header then raw file bytes
            header = build("ATTACH_DATA", rq_num, incident_id, enc(file_name), file_size, checksum) + b"\n" #build protocol header
            conn.sendall(header) #send header bytes
            print(f"[TCP File Server] Sending {file_name} ({file_size} bytes, CRC32={checksum}) to {subscriber_name}") #print header

            bytes_left = file_size // 2 if self.truncate_transfer else file_size #set bytes left to file size or half file size
            with open(file_path, "rb") as f: #open file in binary read mode
                while bytes_left > 0: #while bytes left is greater than 0
                    chunk = f.read(min(CHUNK_SIZE, bytes_left)) #read chunk of file
                    if not chunk: #if chunk is empty
                        break
                    conn.sendall(chunk) #send chunk to client
                    bytes_left -= len(chunk) #decrement bytes left

            if self.truncate_transfer: #if truncate transfer flag is set
                print(f"[TCP File Server] Simulating truncated transfer for {subscriber_name}") #print truncated transfer message
                return

            # wait for ATTACH_OK or ATTACH_ERROR from subscriber
            reply = recv_line(conn) #receive reply from client
            if reply: #if reply is not empty
                try:
                    ack_type, ack_fields = parse(reply.encode("utf-8")) #parse protocol confirmation
                    print(f"[TCP File Server] Reply from {subscriber_name}: {ack_type} {' '.join(ack_fields)}") #print parsed reply
                except ValueError:
                    print(f"[TCP File Server] Reply from {subscriber_name}: {reply}") #print raw reply
            else: #if reply is empty
                print(f"[TCP File Server] {subscriber_name} disconnected before confirmation") #print disconnected message

        except socket.timeout:
            print(f"[TCP File Server] Connection timed out with {addr}") #print timeout message
        except OSError as e:
            print(f"[TCP File Server] Transfer error with {addr}: {e}") #print error message
        finally:
            conn.close() #close connection