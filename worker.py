import argparse
import csv
import hashlib
import os
import random
import socket
import struct
import time
from collections import deque

from protocol import (
    FLAG_READY, MSG_ACK_RESULT, MSG_HEARTBEAT, MSG_JOIN_ACK, MSG_SHUTDOWN,
    MSG_TASK_DISPATCH, MSG_TASK_RESULT, MSG_WORKER_JOIN, FragmentReassembler,
    PacketLogger, create_udp_socket, now_ms, pack_fragments, unpack_packet,
)


def execute_compute_task(nonce_start: int, nonce_count: int, seed: int, mask: int):
    best_nonce = nonce_start
    best_hash = 0xFFFFFFFF
    for n in range(nonce_start, nonce_start + nonce_count):
        digest = hashlib.sha256(f"{seed}:{n}".encode("ascii")).digest()
        val = struct.unpack("!I", digest[:4])[0] & mask
        if val < best_hash:
            best_hash = val
            best_nonce = n
    return best_nonce, best_hash


class RJDAPWorker:
    def __init__(self, server_host: str, server_port: int, name: str, seed: int, log_dir: str):
        self.server_addr = (server_host, server_port)
        self.name = name
        self.seed = seed
        self.log_dir = log_dir

        self.t0 = time.monotonic()
        self.sock = create_udp_socket(timeout=0.02)
        self.reassembler = FragmentReassembler()
        self.logger = PacketLogger(os.path.join(log_dir, f"packets_{name}.csv"))

        self.worker_id = 0
        self.rto_ms = 200
        self.ack_srtt = 0.0
        self.ack_rttvar = 0.0
        self.ack_rtt_init = False
        self.ack_timeout = 0.22
        self.running = True
        self.tasks_executed = 0
        self.compute_time_sec = 0.0
        self.session_start = time.monotonic()
        self.last_server_rx = time.monotonic()
        self.completed_cache = {}
        self.queued_dispatch = deque()

    def _send(self, msg_type: int, task_id: int = 0, attempt_num: int = 0, flags: int = 0, payload: bytes = b""):
        frags = pack_fragments(
            msg_type=msg_type, worker_id=self.worker_id, task_id=task_id,
            attempt_num=attempt_num, flags=flags, timestamp_ms=now_ms(self.t0), payload=payload,
        )
        for raw in frags:
            self.sock.sendto(raw, self.server_addr)
            pkt, _ = unpack_packet(raw)
            if pkt:
                self.logger.log("TX", self.server_addr, pkt, "OK")

    def _recv_one(self):
        try:
            data, addr = self.sock.recvfrom(2048)
        except (socket.timeout, ConnectionResetError, OSError):
            return None

        pkt, err = unpack_packet(data)
        if err:
            self.logger.log("RX", addr, {"msg_name": "INVALID", "payload_len": len(data)}, err)
            return None

        self.logger.log("RX", addr, pkt, "OK")
        payload = self.reassembler.add(pkt)
        if payload is None:
            return None
        pkt["full_payload"] = payload
        self.last_server_rx = time.monotonic()
        return pkt

    def _update_ack_timeout(self, sample_rtt: float):
        if sample_rtt <= 0 or sample_rtt > 5.0:
            return
        if not self.ack_rtt_init:
            self.ack_srtt = sample_rtt
            self.ack_rttvar = sample_rtt / 2.0
            self.ack_rtt_init = True
        else:
            alpha, beta = 0.125, 0.25
            self.ack_rttvar = (1.0 - beta) * self.ack_rttvar + beta * abs(self.ack_srtt - sample_rtt)
            self.ack_srtt = (1.0 - alpha) * self.ack_srtt + alpha * sample_rtt
        self.ack_timeout = max(0.10, min(0.60, self.ack_srtt + 4.0 * self.ack_rttvar))

    def join(self):
        nonce = random.Random(self.seed).randint(1, 0xFFFFFFFF)
        last_try = 0.0
        while self.running:
            now = time.monotonic()
            if now - last_try >= 0.15:
                self._send(MSG_WORKER_JOIN, payload=struct.pack("!I", nonce))
                last_try = now

            pkt = self._recv_one()
            if not pkt:
                continue
            if pkt["msg_type"] == MSG_JOIN_ACK:
                self.worker_id = pkt["worker_id"]
                if len(pkt["full_payload"]) >= 10:
                    _, self.rto_ms = struct.unpack("!QH", pkt["full_payload"][:10])
                    self.ack_timeout = max(0.22, self.rto_ms / 1000.0)
                print(f"[{self.name}] Joined as Worker {self.worker_id}")
                return
            if pkt["msg_type"] == MSG_TASK_DISPATCH and pkt["worker_id"] != 0:
                self.worker_id = pkt["worker_id"]
                self.queued_dispatch.append(pkt)
                print(f"[{self.name}] Joined via dispatch as Worker {self.worker_id}")
                return

    def _process_dispatch(self, pkt: dict):
        tid = pkt["task_id"]
        att = pkt["attempt_num"]
        payload = pkt["full_payload"]
        if len(payload) < 16:
            return
        nonce_start, nonce_count, task_seed, mask = struct.unpack("!IIII", payload[:16])

        if tid in self.completed_cache:
            best_nonce, best_hash = self.completed_cache[tid]
        else:
            t_start = time.monotonic()
            best_nonce, best_hash = execute_compute_task(nonce_start, nonce_count, task_seed, mask)
            self.compute_time_sec += time.monotonic() - t_start
            self.completed_cache[tid] = (best_nonce, best_hash)
            self.tasks_executed += 1

        res_payload = struct.pack("!II", best_nonce, best_hash)
        self._wait_for_ack(tid, att, res_payload)

    def _wait_for_ack(self, tid: int, att: int, res_payload: bytes):
        max_retries = 10
        last_hb = time.monotonic()

        for retry in range(max_retries):
            send_time = time.monotonic()
            self._send(MSG_TASK_RESULT, task_id=tid, attempt_num=att, payload=res_payload)
            deadline = send_time + self.ack_timeout
            while time.monotonic() < deadline:
                now = time.monotonic()
                if now - last_hb >= 0.10:
                    self._send(MSG_HEARTBEAT, payload=struct.pack("!I", self.tasks_executed))
                    last_hb = now

                pkt = self._recv_one()
                if not pkt:
                    continue
                if pkt["msg_type"] == MSG_ACK_RESULT and pkt["task_id"] == tid:
                    if retry == 0:
                        self._update_ack_timeout(time.monotonic() - send_time)
                    return
                if pkt["msg_type"] == MSG_TASK_DISPATCH:
                    self.queued_dispatch.append(pkt)
                elif pkt["msg_type"] == MSG_SHUTDOWN:
                    self.running = False
                    return

    def run(self):
        try:
            self.join()
            self.session_start = time.monotonic()
            self.last_server_rx = time.monotonic()
            last_hb = 0.0

            while self.running:
                now = time.monotonic()
                if now - last_hb >= 0.10:
                    self._send(MSG_HEARTBEAT, flags=FLAG_READY, payload=struct.pack("!I", self.tasks_executed))
                    last_hb = now

                if self.queued_dispatch:
                    pkt = self.queued_dispatch.popleft()
                else:
                    pkt = self._recv_one()

                if not pkt:
                    if now - self.last_server_rx > 6.0 and self.tasks_executed > 0:
                        print(f"[{self.name}] Server silent timeout; exiting cleanly.")
                        break
                    continue

                if pkt["msg_type"] == MSG_SHUTDOWN:
                    print(f"[{self.name}] Shutdown. Tasks={self.tasks_executed}")
                    break
                elif pkt["msg_type"] == MSG_TASK_DISPATCH:
                    self._process_dispatch(pkt)

            self._write_metrics()
        finally:
            self.logger.close()
            self.sock.close()

    def _write_metrics(self):
        total_session = max(0.0, time.monotonic() - self.session_start)
        idle_sec = max(0.0, total_session - self.compute_time_sec)
        path = os.path.join(self.log_dir, f"worker_{self.name}_metrics.csv")
        with open(path, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["worker_name", "worker_id", "tasks_executed", "worker_idle_time_ms", "worker_compute_time_ms"])
            w.writerow([
                self.name, self.worker_id, self.tasks_executed,
                f"{idle_sec * 1000.0:.3f}", f"{self.compute_time_sec * 1000.0:.3f}",
            ])


def main():
    p = argparse.ArgumentParser(description="TEAM04-RJDAP Compute Worker")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=9000)
    p.add_argument("--name", default="worker1")
    p.add_argument("--seed", type=int, default=101)
    p.add_argument("--log-dir", default="logs")
    args = p.parse_args()

    RJDAPWorker(args.host, args.port, args.name, args.seed, args.log_dir).run()


if __name__ == "__main__":
    main()
