import argparse
import csv
import os
import random
import socket
import struct
import time

from protocol import (
    MSG_ACK_RESULT, MSG_JOIN_ACK, MSG_SHUTDOWN, MSG_TASK_DISPATCH,
    MSG_TASK_RESULT, MSG_WORKER_JOIN, log_pkt, make_socket, open_log, pack_msg, unpack_msg,
)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--port", type=int, default=9000)
    p.add_argument("--tasks", type=int, default=1000)
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--log-dir", default="logs")
    args = p.parse_args()

    t0 = time.monotonic()
    now_ms = lambda: int((time.monotonic() - t0) * 1000)
    rng = random.Random(args.seed)
    task_seeds = {tid: rng.randint(1, 0xFFFFFFFF) for tid in range(1, args.tasks + 1)}

    sock = make_socket(("127.0.0.1", args.port))
    log_file, log_w = open_log(os.path.join(args.log_dir, "packets_server.csv"))

    
    workers = {}
    print(f"[Server] Listening on 127.0.0.1:{args.port}, waiting for {args.workers} workers...")
    while len(workers) < args.workers:
        try:
            data, addr = sock.recvfrom(1024)
        except (socket.timeout, ConnectionResetError, OSError):
            continue
        mtype, att, wid, tid, ts, _ = unpack_msg(data)
        log_pkt(log_w, "RX", addr, mtype, wid, tid, att, len(data))
        if mtype == MSG_WORKER_JOIN:
            if addr not in workers:
                workers[addr] = len(workers) + 1
                print(f"[Server] Worker {workers[addr]} joined from {addr}")
            ack = pack_msg(MSG_JOIN_ACK, worker_id=workers[addr], ts_ms=now_ms())
            sock.sendto(ack, addr)
            log_pkt(log_w, "TX", addr, MSG_JOIN_ACK, workers[addr], 0, 0, len(ack))

    
    start = time.monotonic()
    next_tid = 1
    completed = 0

    for addr, wid in workers.items():
        if next_tid <= args.tasks:
            pkt = pack_msg(MSG_TASK_DISPATCH, wid, next_tid, 1, now_ms(), struct.pack("!II", task_seeds[next_tid], 150))
            sock.sendto(pkt, addr)
            log_pkt(log_w, "TX", addr, MSG_TASK_DISPATCH, wid, next_tid, 1, len(pkt))
            next_tid += 1

    while completed < args.tasks:
        try:
            data, addr = sock.recvfrom(1024)
        except (socket.timeout, ConnectionResetError, OSError):
            continue
        mtype, att, wid, tid, ts, _ = unpack_msg(data)
        log_pkt(log_w, "RX", addr, mtype, wid, tid, att, len(data))
        if mtype == MSG_TASK_RESULT:
            completed += 1
            ack = pack_msg(MSG_ACK_RESULT, wid, tid, att, now_ms())
            sock.sendto(ack, addr)
            log_pkt(log_w, "TX", addr, MSG_ACK_RESULT, wid, tid, att, len(ack))
            if next_tid <= args.tasks:
                pkt = pack_msg(MSG_TASK_DISPATCH, wid, next_tid, 1, now_ms(), struct.pack("!II", task_seeds[next_tid], 150))
                sock.sendto(pkt, addr)
                log_pkt(log_w, "TX", addr, MSG_TASK_DISPATCH, wid, next_tid, 1, len(pkt))
                next_tid += 1

    total_ms = (time.monotonic() - start) * 1000
    print(f"[Server] Done! {completed}/{args.tasks} tasks completed in {total_ms:.2f} ms")

    for addr, wid in workers.items():
        pkt = pack_msg(MSG_SHUTDOWN, wid, 0, 0, now_ms())
        sock.sendto(pkt, addr)
        log_pkt(log_w, "TX", addr, MSG_SHUTDOWN, wid, 0, 0, len(pkt))

    with open(os.path.join(args.log_dir, "server_metrics.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["seed", "completed_tasks", "total_completion_time_ms"])
        w.writerow([args.seed, completed, f"{total_ms:.3f}"])

    log_file.close()
    sock.close()


if __name__ == "__main__":
    main()
