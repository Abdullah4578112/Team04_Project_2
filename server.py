import argparse
import csv
import os
import random
import socket
import struct
import threading
import time
from collections import deque

from protocol import (
    ACK_ACCEPTED, ACK_DUPLICATE, FLAG_READY, MSG_ACK_RESULT, MSG_HEARTBEAT,
    MSG_JOIN_ACK, MSG_SHUTDOWN, MSG_TASK_DISPATCH, MSG_TASK_RESULT, MSG_WORKER_JOIN,
    FragmentReassembler, PacketLogger, create_udp_socket, now_ms, pack_fragments, unpack_packet,
)


class TaskState:
    PENDING = "PENDING"
    IN_FLIGHT = "IN_FLIGHT"
    COMPLETED = "COMPLETED"


class Task:
    def __init__(self, task_id: int, nonce_start: int, nonce_count: int, seed: int, mask: int):
        self.task_id = task_id
        self.nonce_start = nonce_start
        self.nonce_count = nonce_count
        self.seed = seed
        self.mask = mask
        self.state = TaskState.PENDING
        self.attempts = 0
        self.assigned_worker = None
        self.dispatch_time = 0.0
        self.result = None


class WorkerInfo:
    def __init__(self, worker_id: int, addr):
        self.worker_id = worker_id
        self.addr = addr
        self.status = "IDLE"
        self.current_task = None
        self.last_seen = time.monotonic()
        self.tasks_done = 0


class RJDAPServer:
    def __init__(self, args):
        self.args = args
        self.t0 = time.monotonic()
        self.t0_epoch_ms = int(time.time() * 1000)
        self.sock = create_udp_socket((args.host, args.port), timeout=0.05)
        self.logger = PacketLogger(os.path.join(args.log_dir, "packets_server.csv"))
        self.reassembler = FragmentReassembler()
        self.lock = threading.Lock()
        self.running = True

        self.min_rto_sec = args.rto_ms / 1000.0
        self.max_rto_sec = 0.60
        self.rto_sec = self.min_rto_sec
        self.srtt = 0.0
        self.rttvar = 0.0
        self.rtt_initialized = False
        self.worker_dead_sec = 0.80

        self.reassigned_task_count = 0
        self.duplicate_results_dropped = 0
        self.completed_count = 0
        self.packets_sent = 0
        self.packets_recv = 0

        rng = random.Random(args.seed)
        self.tasks = {}
        self.pending_queue = deque()
        for tid in range(1, args.tasks + 1):
            t_seed = rng.randint(1, 0xFFFFFFFF)
            self.tasks[tid] = Task(tid, 0, args.nonce_count, t_seed, 0xFFFFFFFF)
            self.pending_queue.append(tid)

        self.workers = {}
        self.addr_to_worker = {}
        self.next_worker_id = 1
        self.work_started_at = None

    def _send_packet(self, addr, msg_type, worker_id=0, task_id=0, attempt_num=0, flags=0, payload=b""):
        ts = now_ms(self.t0)
        frags = pack_fragments(
            msg_type=msg_type, worker_id=worker_id, task_id=task_id,
            attempt_num=attempt_num, flags=flags, timestamp_ms=ts, payload=payload,
        )
        for raw in frags:
            self.sock.sendto(raw, addr)
            self.packets_sent += 1
            pkt, _ = unpack_packet(raw)
            if pkt:
                self.logger.log("TX", addr, pkt, "OK")

    def _update_rto(self, sample_rtt: float):
        if sample_rtt <= 0 or sample_rtt > 5.0:
            return
        if not self.rtt_initialized:
            self.srtt = sample_rtt
            self.rttvar = sample_rtt / 2.0
            self.rtt_initialized = True
        else:
            alpha, beta = 0.125, 0.25
            self.rttvar = (1.0 - beta) * self.rttvar + beta * abs(self.srtt - sample_rtt)
            self.srtt = (1.0 - alpha) * self.srtt + alpha * sample_rtt
        rto = self.srtt + 4.0 * self.rttvar
        self.rto_sec = max(self.min_rto_sec, min(self.max_rto_sec, rto))
