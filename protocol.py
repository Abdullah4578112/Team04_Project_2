import csv
import os
import socket
import struct
import time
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


def pack_msg(msg_type, worker_id=0, task_id=0, attempt=0, ts_ms=0, payload=b""):
    ver_type = (PROTOCOL_VERSION << 4) | (msg_type & 0x0F)
    crc = zlib.crc32(payload) & 0xFFFFFFFF
    header = struct.pack(HEADER_FMT, ver_type, attempt, worker_id, task_id, ts_ms, crc)
    pkt = header + payload
    assert len(pkt) <= 512, "Packet exceeds 512-byte limit"
    return pkt


def unpack_msg(data):
    ver_type, attempt, worker_id, task_id, ts_ms, crc = struct.unpack(HEADER_FMT, data[:HEADER_SIZE])
    payload = data[HEADER_SIZE:]
    if (ver_type >> 4) != PROTOCOL_VERSION:
        raise ValueError("Bad protocol version")
    if (zlib.crc32(payload) & 0xFFFFFFFF) != crc:
        raise ValueError("Bad payload checksum")
    return ver_type & 0x0F, attempt, worker_id, task_id, ts_ms, payload


def open_log(filepath):
    if os.path.dirname(filepath):
        os.makedirs(os.path.dirname(filepath), exist_ok=True)
    f = open(filepath, "w", newline="", encoding="utf-8")
    w = csv.writer(f)
    w.writerow(["time", "dir", "addr", "msg", "worker_id", "task_id", "attempt", "bytes"])
    return f, w


def log_pkt(writer, direction, addr, msg_type, worker_id, task_id, attempt, nbytes):
    writer.writerow([f"{time.time():.6f}", direction, f"{addr[0]}:{addr[1]}",
                     MSG_NAMES[msg_type], worker_id, task_id, attempt, nbytes])
