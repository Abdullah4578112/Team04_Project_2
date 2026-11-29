import csv
import os
import socket
import struct
import threading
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


def pack_packet(
    msg_type: int,
    worker_id: int = 0,
    task_id: int = 0,
    attempt_num: int = 0,
    flags: int = 0,
    frag_idx: int = 0,
    frag_total: int = 1,
    timestamp_ms: int = 0,
    payload: bytes = b"",
) -> bytes:
    if len(payload) > MAX_PAYLOAD_SIZE:
        raise ValueError(f"Payload {len(payload)} exceeds {MAX_PAYLOAD_SIZE} bytes")
    ver_type = ((PROTOCOL_VERSION & 0x0F) << 4) | (msg_type & 0x0F)
    attempt_flags = ((attempt_num & 0x0F) << 4) | (flags & 0x0F)
    checksum = zlib.crc32(payload) & 0xFFFFFFFF
    header = struct.pack(
        HEADER_FMT,
        ver_type,
        attempt_flags,
        worker_id & 0xFFFF,
        task_id & 0xFFFFFFFF,
        frag_idx & 0xFF,
        frag_total & 0xFF,
        len(payload) & 0xFFFF,
        timestamp_ms & 0xFFFFFFFF,
        checksum,
    )
    return header + payload


def pack_fragments(
    msg_type: int,
    worker_id: int = 0,
    task_id: int = 0,
    attempt_num: int = 0,
    flags: int = 0,
    timestamp_ms: int = 0,
    payload: bytes = b"",
) -> list:
    if len(payload) <= MAX_PAYLOAD_SIZE:
        return [
            pack_packet(
                msg_type=msg_type,
                worker_id=worker_id,
                task_id=task_id,
                attempt_num=attempt_num,
                flags=flags,
                frag_idx=0,
                frag_total=1,
                timestamp_ms=timestamp_ms,
                payload=payload,
            )
        ]

    chunks = [payload[i : i + MAX_PAYLOAD_SIZE] for i in range(0, len(payload), MAX_PAYLOAD_SIZE)]
    total = len(chunks)
    packets = []
    for idx, chunk in enumerate(chunks):
        fflags = flags | FLAG_FRAG
        if idx < total - 1:
            fflags |= FLAG_MF
        packets.append(
            pack_packet(
                msg_type=msg_type,
                worker_id=worker_id,
                task_id=task_id,
                attempt_num=attempt_num,
                flags=fflags,
                frag_idx=idx,
                frag_total=total,
                timestamp_ms=timestamp_ms,
                payload=chunk,
            )
        )
    return packets


def unpack_packet(data: bytes):
    if len(data) < HEADER_SIZE:
        return None, "SHORT_PACKET"

    (
        ver_type,
        attempt_flags,
        worker_id,
        task_id,
        frag_idx,
        frag_total,
        payload_len,
        timestamp_ms,
        checksum,
    ) = struct.unpack(HEADER_FMT, data[:HEADER_SIZE])

    version = (ver_type >> 4) & 0x0F
    msg_type = ver_type & 0x0F
    attempt_num = (attempt_flags >> 4) & 0x0F
    flags = attempt_flags & 0x0F

    if version != PROTOCOL_VERSION:
        return None, "BAD_VERSION"

    payload = data[HEADER_SIZE:]
    if len(payload) != payload_len:
        return None, "LEN_MISMATCH"

    if (zlib.crc32(payload) & 0xFFFFFFFF) != checksum:
        return None, "BAD_CHECKSUM"

    return {
        "version": version,
        "msg_type": msg_type,
        "msg_name": MSG_NAMES.get(msg_type, f"UNKNOWN_{msg_type}"),
        "attempt_num": attempt_num,
        "flags": flags,
        "worker_id": worker_id,
        "task_id": task_id,
        "frag_idx": frag_idx,
        "frag_total": frag_total,
        "payload_len": payload_len,
        "timestamp_ms": timestamp_ms,
        "checksum": checksum,
        "payload": payload,
    }, None


class FragmentReassembler:
    def __init__(self, ttl_sec: float = 5.0):
        self._buffers = {}
        self._ttl_sec = ttl_sec

    def add(self, pkt: dict):
        if pkt["frag_total"] <= 1 and not (pkt["flags"] & FLAG_FRAG):
            return pkt["payload"]
        now = time.monotonic()
        key = (pkt["msg_type"], pkt["worker_id"], pkt["task_id"], pkt["attempt_num"])
        entry = self._buffers.setdefault(
            key, {"total": pkt["frag_total"], "parts": {}, "ts": now}
        )
        entry["parts"][pkt["frag_idx"]] = pkt["payload"]
        entry["ts"] = now

        if len(entry["parts"]) == entry["total"]:
            ordered = [entry["parts"][i] for i in range(entry["total"]) if i in entry["parts"]]
            if len(ordered) == entry["total"]:
                del self._buffers[key]
                return b"".join(ordered)

        stale = [k for k, v in self._buffers.items() if now - v["ts"] > self._ttl_sec]
        for k in stale:
            del self._buffers[k]
        return None


class PacketLogger:
    def __init__(self, filepath: str):
        d = os.path.dirname(filepath)
        if d:
            os.makedirs(d, exist_ok=True)
        self._lock = threading.Lock()
        self._file = open(filepath, "w", newline="", encoding="utf-8")
        self._writer = csv.writer(self._file)
        self._writer.writerow([
            "wall_time", "direction", "peer_addr", "msg_type", "worker_id",
            "task_id", "attempt_num", "frag", "payload_len", "pkt_timestamp_ms", "status",
        ])

    def log(self, direction: str, peer_addr, pkt: dict, status: str = "OK"):
        addr_str = f"{peer_addr[0]}:{peer_addr[1]}" if peer_addr else "-"
        with self._lock:
            self._writer.writerow([
                f"{time.time():.6f}",
                direction,
                addr_str,
                pkt.get("msg_name", "-"),
                pkt.get("worker_id", 0),
                pkt.get("task_id", 0),
                pkt.get("attempt_num", 0),
                f"{pkt.get('frag_idx', 0)}/{pkt.get('frag_total', 1)}",
                pkt.get("payload_len", 0),
                pkt.get("timestamp_ms", 0),
                status,
            ])

    def close(self):
        with self._lock:
            self._file.flush()
            self._file.close()
