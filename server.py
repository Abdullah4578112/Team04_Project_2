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


if __name__ == "__main__":
    main()
