import argparse
import hashlib
import os
import socket
import struct
import time

from protocol import (
    MSG_JOIN_ACK, MSG_SHUTDOWN, MSG_TASK_DISPATCH, MSG_TASK_RESULT,
    MSG_WORKER_JOIN, log_pkt, make_socket, open_log, pack_msg, unpack_msg,
)


def solve_task(seed, count):
    best_nonce, best_hash = 0, 0xFFFFFFFF
    for n in range(count):
        h = struct.unpack("!I", hashlib.sha256(f"{seed}:{n}".encode()).digest()[:4])[0]
        if h < best_hash:
            best_nonce, best_hash = n, h
    return best_nonce, best_hash


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--port", type=int, default=9000)
    p.add_argument("--name", default="worker1")
    p.add_argument("--log-dir", default="logs")
    args = p.parse_args()

    t0 = time.monotonic()
    now_ms = lambda: int((time.monotonic() - t0) * 1000)
    server = ("127.0.0.1", args.port)
    sock = make_socket()
