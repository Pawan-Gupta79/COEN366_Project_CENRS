import os
import random
import socket
import sys
import threading

from common import config
from server import storage_interface
from server import status_report
from server.db import SQLiteStorage
from common import logger as logmod
from common.protocol import build, parse, encode_list, dec, enc
from server.reliability import ReliabilityEngine
from server.alert_manager import AlertManager
from server.tcp_handler import TCPServer #to receive same storage object as UDP

HOST = "0.0.0.0"          # all available interfaces
PORT = int(sys.argv[1]) if len(sys.argv) > 1 else config.SERVER_UDP_PORT   # 9000 default
BUFSIZE = 4096            # max bytes read per datagram
LOSS_RATE = 0.0           # 0.0-1.0, simulated outgoing packet loss (demo flag)

log = logmod.setup("server", "server.log")
storage = SQLiteStorage()  #replaced MemoryStorage()
log.info(storage.recovery_summary())
log.info(f"marked {storage.recover_stale_deliveries()} stale PENDING deliveries UNCONFIRMED")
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
# helpers used by the handlers


reliability = ReliabilityEngine(
    storage, send_udp, log,
    timeout=float(os.environ.get("CENRS_ACK_TIMEOUT", config.ACK_TIMEOUT)),
    max_attempts=config.MAX_ATTEMPTS)
alerts = AlertManager(storage, reliability, send_udp, log)

def get_rq(fields):
    """RQ# is always the first field; fall back to "0" if the message is empty."""
    return fields[0] if fields else "0"


def reply(msg_type, rq, addr, *rest):
    send_udp(build(msg_type, rq, *rest), addr)


def is_valid_port(text):
    return text.isdigit() and 1 <= int(text) <= 65535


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

# Registration can also return REGISTER-DENIED with the request number and reason.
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
# The PDF defines no reply messages for UNSUBSCRIBE.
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

def handle_publish_alert(msg_type, fields, addr):
    rq = get_rq(fields)
    deny = lambda reason: reply("ALERT_DENIED", rq, addr, reason)

    if len(fields) != 7:
        return deny(config.Malformed_Message)
    _, category, location, severity, title, description, attachment = fields

    user = find_user_by_addr(addr)
    if user is None:
        return deny(config.Not_Registered)
    if user["role"] not in ("PUBLISHER", "BOTH"):
        return deny(config.Unauthorized_Role)
    if location not in config.LOCATION or location == "ALL":
        return deny(config.Invalid_Location)
    if category not in config.CATEGORY or category == "ALL":
        return deny(config.Invalid_Category)
    if severity not in config.ALERT_SEVERITY:
        return deny(config.Invalid_Severity)

    incident_id = storage.create_incident(
        user["name"], category, location, severity,
        dec(title), dec(description), dec(attachment) or "NONE")
    incident = storage.get_incident(incident_id)

    log.info(f"Incident {incident_id} created by {user['name']}: "
             f"{category}/{location}/{severity}")
    reply("ALERT_ACCEPTED", rq, addr, incident_id)
    alerts.distribute("ALERT", incident)


def handle_update_alert(msg_type, fields, addr):
    rq = get_rq(fields)
    deny = lambda reason: reply("ALERT_DENIED", rq, addr, reason)

    if len(fields) != 5:
        return deny(config.Malformed_Message)
    _, incident_id, severity, title, description = fields

    user = find_user_by_addr(addr)
    if user is None:
        return deny(config.Not_Registered)
    incident = storage.get_incident(incident_id)
    if incident is None:
        return deny(config.Unknown_Incident)
    if incident["status"] == config.INCIDENT_CLOSED:
        return deny(config.Incident_Closed)
    if incident["publisher"] != user["name"]:
        return deny(config.Not_Incident_Owner)
    if severity not in config.ALERT_SEVERITY:
        return deny(config.Invalid_Severity)

    new_version = storage.update_incident(
        incident_id, severity, dec(title), dec(description))
    updated = storage.get_incident(incident_id)

    log.info(f"Incident {incident_id} updated by {user['name']} "
             f"to v{new_version} ({severity})")
    reply("ALERT_UPDATED", rq, addr, incident_id, new_version)
    alerts.distribute("ALERT_UPDATE", updated)



def handle_close_alert(msg_type, fields, addr):
    rq = get_rq(fields)
    deny = lambda reason: reply("ALERT_DENIED", rq, addr, reason)

    if len(fields) != 3:
        return deny(config.Malformed_Message)
    _, incident_id, reason = fields

    user = find_user_by_addr(addr)
    if user is None:
        return deny(config.Not_Registered)
    incident = storage.get_incident(incident_id)
    if incident is None:
        return deny(config.Unknown_Incident)
    if incident["status"] == config.INCIDENT_CLOSED:
        return deny(config.Incident_Closed)
    if incident["publisher"] != user["name"]:
        return deny(config.Not_Incident_Owner)

    new_version = storage.close_incident(incident_id, dec(reason))
    closed = storage.get_incident(incident_id)

    log.info(f"Incident {incident_id} closed by {user['name']} "
             f"at v{new_version}: {dec(reason)}")
    reply("ALERT_CLOSED", rq, addr, incident_id)
    alerts.distribute("ALL_CLEAR", closed)


def handle_alert_ack(msg_type, fields, addr):
    if len(fields) != 4:
        log.info(f"ALERT_ACK malformed from {addr}, ignored")
        return
    rq, incident_id, version, name = fields
    reliability.handle_ack(rq, incident_id, version, name)

def handle_status_report(msg_type, fields, addr):
    send_udp(status_report.process(storage, fields), addr)


def handle_attach_req(msg_type, fields, addr):
    rq = get_rq(fields)
    incident_id = fields[1] if len(fields) > 1 else ""
    deny = lambda reason: reply("ATTACH_DENIED", rq, addr, incident_id, reason)

    if len(fields) != 3:
        return deny(config.Malformed_Message)
    _, incident_id, file_name = fields

    incident = storage.get_incident(incident_id)
    if incident is None:
        return deny(config.Unknown_Incident)
    if incident["status"] == config.INCIDENT_CLOSED:
        return deny(config.Incident_Closed)
    if dec(file_name) != incident["attachment"] or incident["attachment"] == "NONE":
        return deny("Attachment_Mismatch")
    publisher = storage.get_user(incident["publisher"])
    if publisher is None:
        return deny(config.Publisher_Unavailable)

    log.info(f"ATTACH_INFO {incident_id}: {publisher['name']} at "
             f"{publisher['ip']}:{publisher['tcp_port']}")
    reply("ATTACH_INFO", rq, addr, incident_id, publisher["name"],
          publisher["ip"], publisher["tcp_port"], enc(incident["attachment"]))



# message handlers: one function per message type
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
    global sock, LOSS_RATE
    if "--loss" in sys.argv:
        i = sys.argv.index("--loss")
        try:
            LOSS_RATE = float(sys.argv[i + 1])
            if not 0.0 <= LOSS_RATE <= 1.0:
                raise ValueError
        except (IndexError, ValueError):
            print("--loss needs a value between 0.0 and 1.0")
            sys.exit(1)
        log.info(f"Packet-loss simulation ON: LOSS_RATE={LOSS_RATE}")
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
    reliability.start()   # Step 5: one scheduler thread for ALL ACK timers

    tcp_server = TCPServer(storage, HOST, config.SERVER_TCP_PORT)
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
        reliability.stop()
        for t in client_threads:
            t.join(timeout=2)
        sock.close()


if __name__ == "__main__":
    main()
