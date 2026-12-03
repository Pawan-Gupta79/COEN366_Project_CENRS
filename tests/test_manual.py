"""Manual test client. Start the server first, in another terminal:
    python -m server.server

then run this from the repo root:

    python tests/test_manual.py

Restart the server before each run: MemoryStorage lives inside the server process.
"""
import socket

SERVER = ("127.0.0.1", 9999)


def send(msg: str, port: int = 0):
    """Send one datagram FROM `port`. The server identifies SUBSCRIBE/UNSUBSCRIBE
    senders by the (IP, UDP port) they registered with, so a client must send
    from its registered UDP port (like a real client would)."""
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.settimeout(2)
    if port:
        s.bind(("127.0.0.1", port))
    s.sendto(msg.encode(), SERVER)
    try:
        answer = s.recvfrom(4096)[0].decode()
    except socket.timeout:
        answer = "(no reply)"
    finally:
        s.close()
    print(f"{msg:52} -> {answer}")


print("--- registration")
send("REGISTER|1|Alice|SUBSCRIBER|127.0.0.1|5001|6001", 5001)  # REGISTERED|1|lists
send("REGISTER|2|Alice|BOTH|127.0.0.1|5002|6002", 5002)        # REGISTER-DENIED|2|Name_Already_Exists
send("REGISTER|3|Bob|BOSS|127.0.0.1|5003|6003", 5003)          # REGISTER-DENIED|3|Invalid_Role
send("REGISTER|4|Carl|BOTH|127.0.0.1|abc|6004")                # REGISTER-DENIED|4|Malformed_Message
send("REGISTER|5|Pat|PUBLISHER|127.0.0.1|5005|6005", 5005)     # REGISTERED|5|lists
send("REGISTER|6|Dan|BOTH|127.0.0.1|5006", 5006)               # REGISTER-DENIED|6|Malformed_Message

print("--- subscribe")
send("SUBSCRIBE|7|HALL|FIRE", 5001)                            # SUBSCRIBED|7
send("SUBSCRIBE|8|HALL|FIRE", 5001)                            # SUBSCRIPTION-DENIED|8|Already_Subscribed
send("SUBSCRIBE|9|MARS|FIRE", 5001)                            # SUBSCRIPTION-DENIED|9|Invalid_Location
send("SUBSCRIBE|10|HALL|PIZZA", 5001)                          # SUBSCRIPTION-DENIED|10|Invalid_Category
send("SUBSCRIBE|11|HALL|FIRE", 5005)                           # SUBSCRIPTION-DENIED|11|Unauthorized_Role (Pat is a PUBLISHER)
send("SUBSCRIBE|12|HALL|FIRE", 5999)                           # SUBSCRIPTION-DENIED|12|Not_Registered (unknown sender)
send("SUBSCRIBE|13|ALL|ALL", 5001)                             # SUBSCRIBED|13 (wildcards)
send("SUBSCRIBE|14|HALL", 5001)                                # SUBSCRIPTION-DENIED|14|Malformed_Message

print("--- unsubscribe")
send("UNSUBSCRIBE|15|HALL|FIRE", 5001)                         # UNSUBSCRIBED|15
send("UNSUBSCRIBE|16|HALL|FIRE", 5001)                         # SUBSCRIPTION-DENIED|16|Not_Subscribed

print("--- de-register")
send("DE-REGISTER|17|Ghost", 5999)                             # (no reply) - PDF: ignore unknown names
send("DE-REGISTER|18|Alice", 5001)                             # UNREGISTERED|18
send("SUBSCRIBE|19|HALL|FIRE", 5001)                           # SUBSCRIPTION-DENIED|19|Not_Registered

print("--- garbage")
send("FOO|20")                                                 # ERROR|0|Malformed_Message