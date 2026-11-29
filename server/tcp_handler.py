''' this is the UDP server skeleton. the code here is taken from lab 2 and needs modifications'''

import socket
import sys

HOST = '0.0.0.0'   # all available interfaces
PORT = 8888        # arbitrary non-privileged port
BUFSIZE = 1024     # max bytes read per datagram

# 1) Create a UDP (datagram) socket: SOCK_DGRAM = UDP
try:
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    print('Socket created')
except socket.error as e:  
    print('Failed to create socket. Error:', e)
    sys.exit()

# 2) Bind the socket to our IP/port so clients know where to send
try:
    s.bind((HOST, PORT))
except socket.error as e:          
    print('Bind failed. Error:', e)
    sys.exit()

print('Socket bind complete, waiting for messages on port', PORT)

try:
    ds = Datagram
    while True:
        # 3) Receive: returns (bytes, (client_ip, client_port))
        data, addr = s.recvfrom(BUFSIZE)
        # pool.submit(handle_datagram, data, addr)
        message = data.decode('utf-8')

        # 4) Build the echo reply and send it back to whoever sent the message
        reply = 'OK...' + message
        s.sendto(reply.encode('utf-8'), addr)
        print('Message[' + addr[0] + ':' + str(addr[1]) + '] - ' + message.strip())
except KeyboardInterrupt:        
    print('\nServer stopped by user')
finally:
    # 5) Close the socket
    s.close()
