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
    log_file, log_w = open_log(os.path.join(args.log_dir, f"packets_{args.name}.csv"))

    
    worker_id = 0
    while worker_id == 0:
        join_pkt = pack_msg(MSG_WORKER_JOIN, ts_ms=now_ms())
        sock.sendto(join_pkt, server)
        log_pkt(log_w, "TX", server, MSG_WORKER_JOIN, 0, 0, 0, len(join_pkt))
        try:
            data, addr = sock.recvfrom(1024)
        except (socket.timeout, ConnectionResetError, OSError):
            continue
        mtype, att, wid, tid, ts, _ = unpack_msg(data)
        log_pkt(log_w, "RX", addr, mtype, wid, tid, att, len(data))
        if mtype == MSG_JOIN_ACK:
            worker_id = wid
            print(f"[{args.name}] Joined as Worker {worker_id}")

    
    done = 0
    while True:
        try:
            data, addr = sock.recvfrom(1024)
        except (socket.timeout, ConnectionResetError, OSError):
            continue
        mtype, att, wid, tid, ts, payload = unpack_msg(data)
        log_pkt(log_w, "RX", addr, mtype, wid, tid, att, len(data))

        if mtype == MSG_SHUTDOWN:
            print(f"[{args.name}] Shutdown. Tasks solved: {done}")
            break
        elif mtype == MSG_TASK_DISPATCH:
            seed, count = struct.unpack("!II", payload)
            nonce, hval = solve_task(seed, count)
            res = pack_msg(MSG_TASK_RESULT, worker_id, tid, att, now_ms(), struct.pack("!II", nonce, hval))
            sock.sendto(res, server)
            log_pkt(log_w, "TX", server, MSG_TASK_RESULT, worker_id, tid, att, len(res))
            done += 1

    log_file.close()
    sock.close()


if __name__ == "__main__":
    main()
