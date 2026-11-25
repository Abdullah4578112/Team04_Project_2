import os
import socket
import struct
import time
import zlib

PROTOCOL_NAME = "TEAM04-RJDAP"
PROTOCOL_VERSION = 2

HEADER_FMT = "!BBHIBBHII"
HEADER_SIZE = struct.calcsize(HEADER_FMT)
MAX_PACKET_SIZE = 512
MAX_PAYLOAD_SIZE = MAX_PACKET_SIZE - HEADER_SIZE

MSG_WORKER_JOIN = 0
MSG_JOIN_ACK = 1
MSG_HEARTBEAT = 2
MSG_TASK_DISPATCH = 3
MSG_TASK_RESULT = 4
MSG_ACK_RESULT = 5
MSG_SHUTDOWN = 6

MSG_NAMES = {
    0: "WORKER_JOIN",
    1: "JOIN_ACK",
    2: "HEARTBEAT",
    3: "TASK_DISPATCH",
    4: "TASK_RESULT",
    5: "ACK_RESULT",
    6: "SHUTDOWN",
}

FLAG_MF = 0x01
FLAG_FRAG = 0x02
FLAG_READY = 0x04

ACK_ACCEPTED = 1
ACK_DUPLICATE = 2


def now_ms(t0: float = 0.0) -> int:
    return int((time.monotonic() - t0) * 1000) & 0xFFFFFFFF


def create_udp_socket(bind_addr=None, timeout: float = 0.05) -> socket.socket:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    if os.name != "nt":
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    if bind_addr is not None:
        sock.bind(bind_addr)
    sock.settimeout(timeout)
    return sock
