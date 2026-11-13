import os
import socket
import struct
import zlib

PROTOCOL_VERSION = 1
HEADER_FMT = "!BBHIII"  
HEADER_SIZE = struct.calcsize(HEADER_FMT)  

MSG_WORKER_JOIN = 0
MSG_JOIN_ACK = 1
MSG_TASK_DISPATCH = 2
MSG_TASK_RESULT = 3
MSG_ACK_RESULT = 4
MSG_SHUTDOWN = 5

MSG_NAMES = {
    0: "WORKER_JOIN", 1: "JOIN_ACK", 2: "TASK_DISPATCH",
    3: "TASK_RESULT", 4: "ACK_RESULT", 5: "SHUTDOWN",
}


def make_socket(bind_addr=None, timeout=0.2):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    if os.name != "nt":
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    if bind_addr:
        sock.bind(bind_addr)
    sock.settimeout(timeout)
    return sock
