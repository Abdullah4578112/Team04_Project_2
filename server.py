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

    def _handle_packet(self, data: bytes, addr):
        pkt, err = unpack_packet(data)
        if err:
            self.logger.log("RX", addr, {"msg_name": "INVALID", "payload_len": len(data)}, err)
            return

        self.packets_recv += 1
        self.logger.log("RX", addr, pkt, "OK")
        payload = self.reassembler.add(pkt)
        if payload is None:
            return

        mtype = pkt["msg_type"]
        now = time.monotonic()

        with self.lock:
            if mtype == MSG_WORKER_JOIN:
                if addr in self.addr_to_worker:
                    wid = self.addr_to_worker[addr]
                else:
                    wid = self.next_worker_id
                    self.next_worker_id += 1
                    self.addr_to_worker[addr] = wid
                    self.workers[wid] = WorkerInfo(wid, addr)
                    print(f"[Server] Worker {wid} joined from {addr}")

                self.workers[wid].last_seen = now
                ack_payload = struct.pack("!QH", self.t0_epoch_ms, int(self.rto_sec * 1000))
                self._send_packet(addr, MSG_JOIN_ACK, worker_id=wid, payload=ack_payload)

            elif mtype == MSG_HEARTBEAT:
                wid = pkt["worker_id"]
                if wid in self.workers:
                    w = self.workers[wid]
                    w.last_seen = now
                    if w.status == "COOLDOWN" or ((pkt["flags"] & FLAG_READY) and w.current_task is None and w.status != "DEAD"):
                        w.status = "IDLE"
                    if self.completed_count >= self.args.tasks:
                        self._send_packet(addr, MSG_SHUTDOWN, worker_id=wid)

            elif mtype == MSG_TASK_RESULT:
                wid = pkt["worker_id"]
                tid = pkt["task_id"]
                att = pkt["attempt_num"]

                if wid in self.workers:
                    w = self.workers[wid]
                    w.last_seen = now
                    if w.current_task == tid:
                        w.current_task = None
                        w.status = "IDLE"
                    elif w.status == "COOLDOWN":
                        w.status = "IDLE"

                task = self.tasks.get(tid)
                if task is None:
                    return

                if task.state == TaskState.COMPLETED:
                    self.duplicate_results_dropped += 1
                    self.logger.log("INFO", addr, pkt, "DUPLICATE_DROPPED")
                    self._send_packet(
                        addr, MSG_ACK_RESULT, worker_id=wid, task_id=tid,
                        attempt_num=att, payload=struct.pack("!B", ACK_DUPLICATE),
                    )
                else:
                    if len(payload) < 8:
                        return
                    best_nonce, best_hash = struct.unpack("!II", payload[:8])
                    task.state = TaskState.COMPLETED
                    task.result = (best_nonce, best_hash)
                    self.completed_count += 1
                    if wid in self.workers:
                        self.workers[wid].tasks_done += 1
                    if task.assigned_worker == wid and task.attempts == att:
                        self._update_rto(now - task.dispatch_time)

                    self._send_packet(
                        addr, MSG_ACK_RESULT, worker_id=wid, task_id=tid,
                        attempt_num=att, payload=struct.pack("!B", ACK_ACCEPTED),
                    )

    def _recv_loop(self):
        while self.running:
            try:
                data, addr = self.sock.recvfrom(2048)
                self._handle_packet(data, addr)
            except socket.timeout:
                continue
            except (ConnectionResetError, OSError):
                continue

    def _dispatch_and_monitor(self):
        print(f"[Server] Listening on {self.args.host}:{self.args.port}, waiting for {self.args.min_workers} workers...")
        while self.running:
            with self.lock:
                if len(self.workers) >= self.args.min_workers:
                    break
            time.sleep(0.02)

        with self.lock:
            self.work_started_at = time.monotonic()
        print(f"[Server] {len(self.workers)} workers ready. Dispatching {self.args.tasks} tasks...")

        while self.running:
            now = time.monotonic()
            with self.lock:
                if self.completed_count >= self.args.tasks:
                    break

                for tid, task in self.tasks.items():
                    if task.state == TaskState.IN_FLIGHT:
                        w = self.workers.get(task.assigned_worker)
                        worker_dead = w is not None and (now - w.last_seen > self.worker_dead_sec)
                        if (now - task.dispatch_time > self.rto_sec) or worker_dead:
                            self.reassigned_task_count += 1
                            if w is not None:
                                w.current_task = None
                                w.status = "DEAD" if worker_dead else "COOLDOWN"
                            task.state = TaskState.PENDING
                            task.assigned_worker = None
                            self.pending_queue.appendleft(tid)

                for w in self.workers.values():
                    if w.status == "BUSY" and w.current_task is not None:
                        ct = self.tasks.get(w.current_task)
                        if ct is None or ct.state != TaskState.IN_FLIGHT or ct.assigned_worker != w.worker_id:
                            w.current_task = None
                            w.status = "IDLE"

                for wid, w in self.workers.items():
                    if w.status == "IDLE" and self.pending_queue:
                        while self.pending_queue:
                            tid = self.pending_queue.popleft()
                            task = self.tasks[tid]
                            if task.state == TaskState.PENDING:
                                task.state = TaskState.IN_FLIGHT
                                task.attempts += 1
                                task.assigned_worker = wid
                                task.dispatch_time = now
                                w.status = "BUSY"
                                w.current_task = tid

                                payload = struct.pack(
                                    "!IIII", task.nonce_start, task.nonce_count, task.seed, task.mask
                                )
                                if self.args.frag_every > 0 and (tid % self.args.frag_every == 0):
                                    payload += b"\xAB" * 600

                                self._send_packet(
                                    w.addr, MSG_TASK_DISPATCH, worker_id=wid,
                                    task_id=tid, attempt_num=min(15, task.attempts), payload=payload,
                                )
                                break
            time.sleep(0.002)

        total_ms = (time.monotonic() - self.work_started_at) * 1000.0
        print(
            f"[Server] Complete! Tasks={self.completed_count}/{self.args.tasks}, "
            f"Time={total_ms:.2f} ms, Reassigned={self.reassigned_task_count}, "
            f"DuplicatesDropped={self.duplicate_results_dropped}"
        )

        for _ in range(5):
            with self.lock:
                for wid, w in self.workers.items():
                    if w.status != "DEAD":
                        self._send_packet(w.addr, MSG_SHUTDOWN, worker_id=wid)
            time.sleep(0.03)

        self._write_metrics(total_ms)
        self.running = False

    def _write_metrics(self, total_ms: float):
        path = os.path.join(self.args.log_dir, "server_metrics.csv")
        with open(path, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow([
                "seed", "num_tasks", "completed_tasks", "total_completion_time_ms",
                "reassigned_task_count", "duplicate_results_dropped",
                "packets_sent", "packets_recv", "final_rto_ms",
            ])
            w.writerow([
                self.args.seed, self.args.tasks, self.completed_count, f"{total_ms:.3f}",
                self.reassigned_task_count, self.duplicate_results_dropped,
                self.packets_sent, self.packets_recv, f"{self.rto_sec * 1000.0:.2f}",
            ])

    def run(self):
        rx = threading.Thread(target=self._recv_loop, daemon=True)
        rx.start()
        try:
            self._dispatch_and_monitor()
        finally:
            self.running = False
            rx.join(timeout=1.0)
            self.logger.close()
            self.sock.close()


def main():
    p = argparse.ArgumentParser(description="TEAM04-RJDAP Server")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=9000)
    p.add_argument("--tasks", type=int, default=1000)
    p.add_argument("--min-workers", type=int, default=4)
    p.add_argument("--nonce-count", type=int, default=150)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--rto-ms", type=int, default=200)
    p.add_argument("--frag-every", type=int, default=100)
    p.add_argument("--log-dir", default="logs")
    args = p.parse_args()

    RJDAPServer(args).run()


if __name__ == "__main__":
    main()
