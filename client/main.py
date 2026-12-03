"""Start the subscriber and handle commands entered in the terminal.

Connects the command line to the UDP listener, the incident state,
and the TCP attachment downloader. It also requests active alerts on sync.
"""

import argparse
import ipaddress
import os
import shlex
import socket
from concurrent.futures import ThreadPoolExecutor
from itertools import count

from client.state import AlertState
from client.tcp_downloader import download, read_line, send_line
from client.udp_listener import UDPListener
from client.tcp_file_server import TCPFileServer
from common import config, logger
from common.protocol import dec, decode_list, enc


def port_number(text):
    port = int(text)
    if not 1 <= port <= 65535:
        raise ValueError("Port must be between 1 and 65535")
    return port


class Subscriber:
    def __init__(self, args, sock, server, advertised_ip, log):
        self.args = args
        self.log = log
        self.address = advertised_ip
        self.port = sock.getsockname()[1]
        self.server_tcp = (server[0], args.server_tcp_port)
        self.state = AlertState()
        self.udp = UDPListener(sock, server, args.name, self.state, log, args.drop_first_ack)
        self.numbers = count(1)
        self.registered = False
        self.subscriptions = set()
        self.publisher = Publisher(self) if args.role in ("PUBLISHER", "BOTH") else None  

    def next_rq(self):
        return str(next(self.numbers))

    def request(self, message, expected, *fields):
        # The listener matches replies by request number. Here we check that
        # the reply type is the one that confirms the operation succeeded.
        reply, values = self.udp.request(message, self.next_rq(), *fields)
        if reply != expected:
            raise ValueError(f"{reply} {' '.join(map(dec, values))}".rstrip())
        return values


    def register(self):
        tcp_port = self.args.tcp_port
        if self.publisher:
            self.publisher.start_file_server()
            tcp_port = self.publisher.file_server.port

        locations, categories = self.request(
            "REGISTER", "REGISTERED", self.args.name, self.args.role,
            self.address, self.port, tcp_port,
        )
        self.registered = True
        print("Locations:", ", ".join(decode_list(locations)))
        print("Categories:", ", ".join(decode_list(categories)))

    def deregister(self):
        self.request("DE-REGISTER", "UNREGISTERED", self.args.name)
        self.registered = False
        self.subscriptions.clear()
        self.state.sync({}, self.state.versions())
        if self.publisher:
            self.publisher.cleanup()

    def reconnect(self):
        try:
            self.register()
        except ValueError as error:
            # If this client already registered, the server may still have
            # its registration. Continue with the subscription checks.
            if str(error) != "REGISTER-DENIED Name_Already_Exists" or not self.registered:
                raise

        # Replay the subscriptions in case the server lost them on restart.
        for location, category in sorted(self.subscriptions):
            try:
                self.request("SUBSCRIBE", "SUBSCRIBED", location, category)
            except ValueError as error:
                if str(error) != "SUBSCRIPTION-DENIED Already_Subscribed":
                    raise

        self.sync()

    def sync(self):
        rq = self.next_rq()

        # Save the current versions so we can tell if UDP changed anything
        # while the command thread was waiting for TCP.
        before = self.state.versions()
        records = {}
        address = self.server_tcp

        with socket.create_connection(address, timeout=5) as sock, sock.makefile("rb") as stream:
            send_line(sock, address, self.log, "GET_ACTIVE_ALERTS", rq, self.args.name)
            message, fields = read_line(stream, address, self.log)
            if message != "ACTIVE_ALERTS" or len(fields) != 2 or fields[0] != rq:
                raise ValueError(f"Unexpected sync reply: {message}")

            total = int(fields[1])
            if total < 0:
                raise ValueError("Invalid active alert count")

            # Read the complete list before updating the client. If the
            # connection ends early, keep the state we already have.
            for _ in range(total):
                message, fields = read_line(stream, address, self.log)
                if message != "INCIDENT":
                    raise ValueError(f"Unexpected incident record: {message}")

                identity, version, category, location, severity, status, title, desc, file = fields
                version = int(version)
                if version < 1 or status != "ACTIVE" or identity in records:
                    raise ValueError("Invalid active incident")

                records[identity] = dict(
                    version=version,
                    category=category,
                    location=location,
                    severity=severity,
                    status=status,
                    title=dec(title),
                    description=dec(desc),
                    attachment=dec(file),
                )

        self.state.sync(records, before)
        print(f"Sync complete. Server returned {total} active incident(s).")

    def attach(self, pool, incident, filename=None):
        if filename is None:
            record = self.state.listing().get(incident, {})
            filename = record.get("attachment")
            if filename in (None, "", "-", "NONE"):
                raise ValueError("No attachment listed. Enter the filename explicitly.")

        fields = self.request("ATTACH_REQ", "ATTACH_INFO", incident, enc(filename))

        # The team draft allows an extra UDP port before the filename.
        # This client only needs the publisher's IP and TCP port.
        if len(fields) not in (5, 6):
            raise ValueError("Invalid ATTACH_INFO")

        reply_incident, publisher, ip, tcp_port, *rest = fields
        if reply_incident != incident or dec(rest[-1]) != filename:
            raise ValueError("Attachment reply does not match the request")

        address = str(ipaddress.IPv4Address(ip)), port_number(tcp_port)
        rq = self.next_rq()

        # Run the transfer in a worker so the user can keep entering commands
        # while this file downloads.
        pool.submit(self.download_file, address, rq, incident, filename)
        print(f"Downloading {filename} from {publisher}.")

    def download_file(self, address, rq, incident, filename):
        try:
            path = download(
                address, rq, self.args.name, incident, filename,
                self.args.download_dir, self.log,
            )
        except (OSError, ValueError) as error:
            self.log.info("Download failed for %s: %s", filename, error)
        else:
            self.log.info("Verified attachment saved to %s", path)

    def show_alerts(self):
        alerts = self.state.listing()
        if not alerts:
            print("No active alerts.")

        for incident, alert in sorted(alerts.items()):
            print(
                f"{incident} v{alert['version']} {alert['severity']} "
                f"{alert.get('location', '')} {alert['title']}"
            )
            print(f"  {alert['description']}")
            if alert.get("attachment") not in (None, "", "-", "NONE"):
                print(f"  Attachment: {alert['attachment']}")

    def run(self, pool):
        print("Type help for commands.")
        while True:
            try:
                # Quoting keeps a filename with spaces as one argument.
                words = shlex.split(input(f"{self.args.role.lower()}> "))
                if not words:
                    continue

                command, *values = words
                if command == "quit" and not values:
                    break

                self.run_command(pool, command, values)
            except (EOFError, KeyboardInterrupt):
                break
            except (OSError, ValueError) as error:
                print(f"Error: {error}")

    def run_command(self, pool, command, values):
        if command == "help" and not values:
            if self.args.role in ("SUBSCRIBER", "BOTH"): 
                print("register | deregister | subscribe LOCATION CATEGORY | unsubscribe LOCATION CATEGORY")
                print('status INCIDENT SAFE/NEED_HELP/LEFT_AREA | attach INCIDENT ["FILE NAME"]')
                print("alerts | sync | reconnect | quit")
            if self.publisher:
                print('publish CATEGORY LOCATION SEVERITY "TITLE" "DESCRIPTION" ["FILE_NAME"]')
                print('update INCIDENT_ID SEVERITY "DESCRIPTION" | close INCIDENT_ID | myalerts')
                if self.args.role == "PUBLISHER":
                    print("register | deregister | reconnect | quit")

        elif command == "register" and not values:
            self.register()
        elif command == "deregister" and not values:
            self.deregister()
        elif command in ("subscribe", "unsubscribe") and len(values) == 2:
            location, category = (value.upper() for value in values)

            # Change the local list only after the server confirms the request.
            if command == "subscribe":
                self.request("SUBSCRIBE", "SUBSCRIBED", location, category)
                self.subscriptions.add((location, category))
            else:
                self.request("UNSUBSCRIBE", "UNSUBSCRIBED", location, category)
                self.subscriptions.discard((location, category))
        elif command == "status" and len(values) == 2:
            incident, status = values
            self.request(
                "STATUS_REPORT", "STATUS_RECORDED",
                incident, self.args.name, status.upper(),
            )
        elif command == "attach" and 1 <= len(values) <= 2:
            self.attach(pool, *values)
        elif command == "alerts" and not values:
            self.show_alerts()
        elif command == "sync" and not values:
            self.sync()
        elif command == "reconnect" and not values:
            self.reconnect()
        else:
            if self.publisher and self.publisher.run_command(command, values):
                return
            print("Unknown command or wrong arguments. Type help.")

#member D
class Publisher:
    def __init__(self, client):
        self.client = client
        self.args = client.args
        self.published = {}
        self.file_server = TCPFileServer(
            host = "0.0.0.0",
            port = self.args.tcp_port,
            shared_dir = self.args.shared_dir,
        )

    def start_file_server(self):
        if not self.file_server.running:
            self.file_server.start()

    def stop_file_server(self):
        if self.file_server.running:
            self.file_server.stop()
    
    def cleanup(self):
        for incident_id in list(self.published):
            self.file_server.remove_attachment(incident_id)
        self.published.clear()
        self.stop_file_server()
    
    def publish(self, category, location, severity, title, description, filename="NONE"):
        has_file = (filename or "").upper() not in ("", "-", "NONE")
        if has_file:
            file_path = os.path.join(self.args.shared_dir, filename)
            if not os.path.isfile(file_path):
                raise ValueError(f"File not found in {self.args.shared_dir}: {filename}")
        else:
            filename = "NONE"

        # No self.args.name — server identifies sender via find_user_by_addr(addr)
        values = self.client.request(
            "PUBLISH_ALERT", "ALERT_ACCEPTED",
            category.upper(),
            location.upper(),
            severity.upper(),
            enc(title),
            enc(description),
            enc(filename),
        )
        incident_id = values[0]
        self.published[incident_id] = filename if has_file else None
        if has_file:
            self.file_server.register_attachment(incident_id, filename)
        print(f"Published {incident_id} (attachment: {filename}).")

    def update(self, incident_id, severity, description):
        self.client.request(
            "UPDATE_ALERT", "ALERT_UPDATED",
            incident_id,
            severity.upper(),
            enc(description),
        )
        print(f"Updated {incident_id} -> {severity.upper()}.")

    def close(self, incident_id):
        self.client.request(
            "CLOSE_ALERT", "ALERT_CLOSED",
            incident_id,
        )
        self.published.pop(incident_id, None)
        self.file_server.remove_attachment(incident_id)
        print(f"Closed {incident_id} and removed P2P attachment.")

    def show_published(self):
        if not self.published:
            print("No active published incidents.")
            return
        for incident_id, filename in sorted(self.published.items()):
            print(f"{incident_id} | attachment: {filename or 'NONE'}")

    def run_command(self, command, values):
        if command == "publish" and 5 <= len(values) <= 6:
            self.publish(*values)
        elif command == "update" and len(values) == 3:
            self.update(*values)
        elif command == "close" and len(values) == 1:
            self.close(values[0])
        elif command == "myalerts" and not values:
            self.show_published()
        else:
            return False
        return True

def main():
    parser = argparse.ArgumentParser(description="Run the CENRS subscriber client")
    parser.add_argument("--name", required=True)
    parser.add_argument("--role", choices=("SUBSCRIBER", "PUBLISHER", "BOTH"), default="SUBSCRIBER") 
    parser.add_argument("--server-ip", default=config.SERVER_IP)
    parser.add_argument("--server-udp-port", type=port_number, default=9999)
    parser.add_argument("--server-tcp-port", type=port_number, default=config.SERVER_TCP_PORT)
    parser.add_argument("--udp-port", type=port_number, default=0)
    parser.add_argument("--tcp-port", type=port_number, default=6001)
    parser.add_argument("--shared-dir", default="shared_files")
    parser.add_argument("--client-ip", help="IP address to advertise when registering")
    parser.add_argument("--download-dir", default="received_files")
    parser.add_argument("--drop-first-ack", action="store_true")
    args = parser.parse_args()

    if not args.name or any(char in args.name for char in "|\r\n") or args.name != args.name.strip():
        parser.error("Enter a name without pipes, line breaks, or surrounding spaces.")

    try:
        server = socket.gethostbyname(args.server_ip), args.server_udp_port
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            # Use one UDP port for commands and alerts. The server checks the
            # source address and port against the client's registration.
            sock.bind(("", args.udp_port))

            # Ask the OS which local address it would use to reach the server.
            # This also works when the server is on another machine.
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as route:
                route.connect(server)
                address = args.client_ip or route.getsockname()[0]

            ipaddress.IPv4Address(address)
            role_tag = args.role.lower()
            log = logger.setup(role_tag, f"{role_tag}_{sock.getsockname()[1]}.log") #the tag will be SUBSCRIBER, PUBLISHER, or BOTH
            client = Subscriber(args, sock, server, address, log)
            client.udp.start()
            try:
                with ThreadPoolExecutor(max_workers=4) as pool:
                    client.run(pool)
            finally:
                if client.publisher:
                    client.publisher.stop_file_server()
                client.udp.close()
    except (OSError, ValueError) as error:
        parser.exit(1, f"Subscriber error: {error}\n")


if __name__ == "__main__":
    main()