import random
import socket
import sys
import threading

from common import config 
from server import storage_interface
from server.db import SQLiteStorage
from common import logger as logmod
from common.protocol import build, parse, encode_list
from server.tcp_handler import TCPServer #to receive same storage object as UDP

HOST = "0.0.0.0"          # all available interfaces
PORT = int(sys.argv[1]) if len(sys.argv) > 1 else config.SERVER_UDP_PORT   # 9000 default
BUFSIZE = 4096            # max bytes read per datagram
LOSS_RATE = 0.0           # 0.0-1.0, simulated outgoing packet loss (demo flag)

log = logmod.setup("server", "server.log")
storage = SQLiteStorage()  #replaced MemoryStorage()
log.info(storage.recovery_summary())
sock = None               # created in main(); shared by all handler threads


def send_udp(payload: bytes, addr) -> None:
    """Every outgoing UDP message goes through here (logging + loss simulation).
    logs outgoing messages.
    Simulates packet loss based on LOSS_RATE.
    Sends the payload to the specified address using sock.sendto."""
    if random.random() < LOSS_RATE:
        logmod.tx(log, addr, payload, dropped=True)
        return
    sock.sendto(payload, addr)   # sendto is safe to call from several threads
    logmod.tx(log, addr, payload)
# ---------------- helpers used by the handlers ----------------
def get_rq(fields):
    """RQ# is always the first field; fall back to "0" if the message is empty."""
    return fields[0] if fields else "0"


def reply(msg_type, rq, addr, *rest):
    send_udp(build(msg_type, rq, *rest), addr)


def is_valid_port(text):
    return text.isdigit() and 1 <= int(text) <= 65535

# Coomented out for now. cannot decide logic on how ot validate ip address
# def is_valid_ip(text):
#     try:
#         ipaddress.ip_address(text)
#         return True
#     except ValueError:
#         return False


def find_user_by_addr(addr):
    """Who sent this datagram? Returns the registered user dict, or None.

    The PDF's SUBSCRIBE / UNSUBSCRIBE (and later PUBLISH_ALERT, UPDATE_ALERT,
    CLOSE_ALERT) carry no Name, so the server identifies the sender by the
    (IP, UDP port) it registered with. ASSUMPTION to document in the report:
    every client sends ALL its UDP messages from its registered UDP socket.
    """
    ip, port = addr[0], addr[1]
    for user in storage.list_users():
        if user["ip"] == ip and user["udp_port"] == port:
            return user
    return None


# ---------------- message handlers: one function per message type ----------------
# Each handler receives (msg_type, fields, addr); fields[0] is always the RQ#.

# REGISTER RQ# Name Role IP_Address UDP_Port# TCP_Port#
# -> REGISTERED RQ# [Location_List] [Category_List]   or   REGISTER-DENIED RQ# Reason
def handle_register(msg_type, fields, addr):
    rq = get_rq(fields)
    deny = lambda reason: reply("REGISTER-DENIED", rq, addr, reason)

    if len(fields) != 6:
        return deny(config.Malformed_Message)
    _, name, role, ip, udp_port, tcp_port = fields

    if not name:
        return deny(config.Malformed_Message)
    if role not in config.ROLES:
        return deny(config.Invalid_Role)
    # if not (is_valid_ip(ip) and is_valid_port(udp_port) and is_valid_port(tcp_port)):
    if not (is_valid_port(udp_port) and is_valid_port(tcp_port)):
        return deny(config.Malformed_Message)
    # add_user returns False if the name exists. Use that return value instead of
    # calling get_user() first: two threads could both pass a get_user() check.
    existing = storage.get_user(name)
    same = existing is not None and (existing["role"], existing["ip"], existing["udp_port"],
                                 existing["tcp_port"]) == (role, ip, int(udp_port), int(tcp_port))
    if not same and not storage.add_user(name, role, ip, int(udp_port), int(tcp_port)):
        return deny(config.Name_Already_Exists)

    log.info(f"Registered {name} ({role}) udp={udp_port} tcp={tcp_port}")
    reply("REGISTERED", rq, addr,
          encode_list(config.LOCATION), encode_list(config.CATEGORY))


# DE-REGISTER RQ# Name
# The PDF says: remove the record if found, otherwise ignore (no reply).
# Team addition: on success we send  UNREGISTERED RQ#  (mention in the report).
def handle_deregister(msg_type, fields, addr):
    if len(fields) != 2:
        log.info(f"DE-REGISTER malformed from {addr}, ignored")
        return
    rq, name = fields
    if storage.get_user(name) is None:
        log.info(f"DE-REGISTER ignored, unknown user {name}")
        return

    storage.remove_user(name)
    log.info(f"De-registered {name}")
    reply("UNREGISTERED", rq, addr)


# SUBSCRIBE RQ# Location Category
# -> SUBSCRIBED RQ#   or   SUBSCRIPTION-DENIED RQ# Reason
def handle_subscribe(msg_type, fields, addr):
    rq = get_rq(fields)
    deny = lambda reason: reply("SUBSCRIPTION-DENIED", rq, addr, reason)

    if len(fields) != 3:
        return deny(config.Malformed_Message)
    _, location, category = fields

    user = find_user_by_addr(addr)
    if user is None:
        return deny(config.Not_Registered)
    if user["role"] not in ("SUBSCRIBER", "BOTH"):
        return deny(config.Unauthorized_Role)
    if location not in config.LOCATION:
        return deny(config.Invalid_Location)
    if category not in config.CATEGORY:
        return deny(config.Invalid_Category)
    if not storage.add_subscription(user["name"], location, category):
        return deny(config.Already_Subscribed)

    log.info(f"Subscribed {user['name']} to {location}/{category}")
    reply("SUBSCRIBED", rq, addr)


# UNSUBSCRIBE RQ# Location Category
# The PDF defines no reply messages for UNSUBSCRIBE. Team design (document it):
# success -> UNSUBSCRIBED RQ#,  failure -> SUBSCRIPTION-DENIED RQ# Reason
def handle_unsubscribe(msg_type, fields, addr):
    rq = get_rq(fields)
    deny = lambda reason: reply("SUBSCRIPTION-DENIED", rq, addr, reason)

    if len(fields) != 3:
        return deny(config.Malformed_Message)
    _, location, category = fields

    user = find_user_by_addr(addr)
    if user is None:
        return deny(config.Not_Registered)
    if location not in config.LOCATION:
        return deny(config.Invalid_Location)
    if category not in config.CATEGORY:
        return deny(config.Invalid_Category)
    if not storage.remove_subscription(user["name"], location, category):
        return deny(config.Not_Subscribed)

    log.info(f"Unsubscribed {user['name']} from {location}/{category}")
    reply("UNSUBSCRIBED", rq, addr)


def handle_publish_alert(msg_type, publish_alert_fields, addr):
    return

def handle_alert_ack(msg_type, alert_ack_fields, addr):
    return

def handle_update_alert(msg_type, update_alerte_fields, addr):
    return

def handle_close_alert(msg_type, close_alert_fields, addr):
    return

def handle_status_report(msg_type, status_report_fields, addr):
    rq = get_rq(status_report_fields)
    deny = lambda reason: reply("STATUS_REJECTED", rq, addr, reason)
    if len(status_report_fields) != 3:
        return deny(config.Malformed_Message)
    _, incident_id, status = status_report_fields
    user = find_user_by_addr(addr)
    if user is None:
        return deny(config.Not_Registered)
    inc = storage.get_incident(incident_id)
    if inc is None:
        return deny(config.Unknown_Incident)
    if inc["status"] != config.INCIDENT_ACTIVE:
        return deny(config.Incident_Closed)
    if status not in config.STATUS_VALUES:
        return deny(config.Malformed_Message)
    storage.record_status_report(incident_id, user["name"], status)
    reply("STATUS_RECORDED", rq, addr)

def handle_attach_req(msg_type, attach_req_fields, addr):
    return


# ---------------- message handlers: one function per message type ----------------
# Each handler receives (msg_type, fields, addr). Person A (Pawan) fills these.
HANDLERS = {

    "REGISTER": handle_register,
    "DE-REGISTER": handle_deregister,
    "SUBSCRIBE": handle_subscribe,
    "UNSUBSCRIBE": handle_unsubscribe,
    ## to add: 
    "PUBLISH_ALERT": handle_publish_alert,
    "ALERT_ACK": handle_alert_ack,
    "UPDATE_ALERT": handle_update_alert,
    "CLOSE_ALERT": handle_close_alert,
    "STATUS_REPORT": handle_status_report,
    "ATTACH_REQ": handle_attach_req,

    # LIST OF ALL msg_type THAT NEEDS TO BE HANDLED
    ## "REGISTER", "DE-REGISTER", # 2.1. Registration and De-registration (Communications through UDP):              
    ## "SUBSCRIBE", "UNSUBSCRIBE", # 2.2. Alert Subscription (UDP)
    ## "PUBLISH_ALERT ",  # 2.3. Publishing an Emergency Incident (UDP)
    # "ALERT_ACK" # 2.5. Reliable Delivery of Critical Alerts (UDP)
    ## "UPDATE_ALERT",  # 2.6 Updating an Existing Incident (UDP)
    ## "CLOSE_ALERT", # 2.7 CLOSING NA INCIDENT
    ## "STATUS_REPORT",   # 2.8 User Safety/Response Status (UDP)
    ## "ATTACH_REQ"  }# 2.9 A Peer-to-Peer Incident Attachments (UDP Coordination + TCP Data Transfer}
    # ...
    # only to handle the ones server will need to handle from client

    # IMPORTANT:
    # Error reasons: a fixed list of reason strings, so everyone uses identical text 
    
    # ERROR_REASONS = (Name_Already_Exists, Invalid_Role, Invalid_Location, 
    # Invalid_Category, Unauthorized_Role, Unknown_Incident, 
    # Incident_Closed, Not_Incident_Owner, Not_Registered, 
    # Malformed_Message, Publisher_Unavailable)

}

class ClientHandler(threading.Thread):
    """Handles ONE received datagram, like the lab's ClientHandler.
    The sender's address is passed in, as the lab notes for UDP."""

    def __init__(self, data: bytes, addr):
        super().__init__(daemon=True)
        self.data = data
        self.addr = addr

    def run(self):
        logmod.rx(log, self.addr, self.data)
        try:
            msg_type, fields = parse(self.data)
            handler = HANDLERS.get(msg_type)
            #Catches and logs exceptions to ensure one bad message doesn't crash the server.
            if handler is None:
                send_udp(build("ERROR", 0, config.Malformed_Message), self.addr)
                return
            handler(msg_type, fields, self.addr)
        except ValueError:
            send_udp(build("ERROR", 0, config.Malformed_Message), self.addr)
        except Exception as e:  # one bad message must never kill the server
            log.info(f"ERROR handling {self.addr}: {e!r}")


def main():
    global sock
    # 1) Create a UDP (datagram) socket
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        log.info("Socket created")
    except socket.error as e:
        print("Failed to create socket. Error:", e)
        sys.exit(1)

    # 2) Bind so clients know where to send
    try:
        sock.bind((HOST, PORT))
    except socket.error as e:
        print("Bind failed. Error:", e)
        sys.exit(1)
    log.info(f"Socket bind complete, waiting for messages on port {PORT}")
    
    tcp_server = TCPServer(storage, HOST, TCP_PORT)
    tcp_server.start()

    client_threads = []   # keep track of threads so they can be joined later
    try:
        while True: # Enters an infinite loop to receive datagrams using sock.recvfrom(BUFSIZE).
            # 3) Block on receive; returns (bytes, (client_ip, client_port))
            data, addr = sock.recvfrom(BUFSIZE)
            # 4) One new thread per datagram, then go straight back to recvfrom
            t = ClientHandler(data, addr)
            t.start()
            client_threads.append(t)
            # drop finished threads so the list doesn't grow forever
            client_threads = [x for x in client_threads if x.is_alive()]
    except KeyboardInterrupt:
        log.info("Server stopped by user")
    finally:
        # 5) Join the threads still running, then close the socket
        for t in client_threads:
            t.join(timeout=2)
        sock.close()


if __name__ == "__main__":
    main()
