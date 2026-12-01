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
